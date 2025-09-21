package com.baeldung.hotpartitioning;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;

@Component
public class PartitionMonitor {
    
    private static final Logger logger = LoggerFactory.getLogger(PartitionMonitor.class);
    
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;
    
    @Value("${hotpartition.orders.topic.name:hot-partition-orders}")
    private String topicName;
    
    @Value("${hotpartition.consumer.group.id:hot-partition-consumer-group}")
    private String consumerGroupId;
    
    private final Map<Integer, Long> partitionMessageCounts = new ConcurrentHashMap<>();
    private AdminClient adminClient;
    private KafkaConsumer<String, String> monitoringConsumer;
    
    @PostConstruct
    public void init() {
        // Initialize AdminClient for consumer group monitoring
        Map<String, Object> adminProps = new HashMap<>();
        adminProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        this.adminClient = AdminClient.create(adminProps);
        
        // Initialize consumer for offset monitoring
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "monitoring-group");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, 
            "org.apache.kafka.common.serialization.StringDeserializer");
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, 
            "org.apache.kafka.common.serialization.StringDeserializer");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        this.monitoringConsumer = new KafkaConsumer<>(consumerProps);
    }
    
    public void recordMessageSent(int partition) {
        partitionMessageCounts.merge(partition, 1L, Long::sum);
    }
    
    @Scheduled(fixedRate = 30000) // Run every 30 seconds
    public void monitorPartitionDistribution() {
        if (partitionMessageCounts.isEmpty()) {
            return;
        }
        
        logger.info("=== Partition Distribution Report ===");
        
        long totalMessages = partitionMessageCounts.values().stream()
            .mapToLong(Long::longValue)
            .sum();
        
        double[] partitionPercentages = new double[partitionMessageCounts.size()];
        int index = 0;
        
        for (Map.Entry<Integer, Long> entry : partitionMessageCounts.entrySet()) {
            int partition = entry.getKey();
            long count = entry.getValue();
            double percentage = (count * 100.0) / totalMessages;
            partitionPercentages[index++] = percentage;
            
            logger.info("Partition {}: {} messages ({}%)", partition, count, String.format("%.2f", percentage));
        }
        
        // Calculate coefficient of variation to detect skew
        double mean = 100.0 / partitionMessageCounts.size(); // Perfect distribution would be equal
        double variance = 0;
        
        for (double percentage : partitionPercentages) {
            variance += Math.pow(percentage - mean, 2);
        }
        variance /= partitionPercentages.length;
        double stdDev = Math.sqrt(variance);
        double coefficientOfVariation = stdDev / mean;
        
        logger.info("Distribution Coefficient of Variation: {}", String.format("%.3f", coefficientOfVariation));
        
        if (coefficientOfVariation > 0.5) {
            logger.warn("HIGH PARTITION SKEW DETECTED! CV > 0.5 indicates hot partition problem");
        } else if (coefficientOfVariation > 0.3) {
            logger.warn("Moderate partition skew detected. CV > 0.3");
        } else {
            logger.info("Partition distribution looks healthy. CV <= 0.3");
        }
        
        // Reset counters for next period
        partitionMessageCounts.clear();
    }
    
    @Scheduled(fixedRate = 60000) // Run every minute
    public void monitorConsumerLag() {
        try {
            DescribeConsumerGroupsResult result = adminClient.describeConsumerGroups(
                Collections.singletonList(consumerGroupId));
            
            ConsumerGroupDescription description = result.describedGroups()
                .get(consumerGroupId).get();
            
            if (description != null) {
                logger.info("=== Consumer Group Lag Report ===");
                logger.info("Consumer Group: {}", consumerGroupId);
                logger.info("State: {}", description.state());
                logger.info("Members: {}", description.members().size());
                
                // Get partition assignments and lag
                description.members().forEach(member -> {
                    member.assignment().topicPartitions().forEach(tp -> {
                        try {
                            Map<TopicPartition, OffsetAndMetadata> offsets = 
                                adminClient.listConsumerGroupOffsets(consumerGroupId)
                                    .partitionsToOffsetAndMetadata().get();
                            
                            OffsetAndMetadata offsetMeta = offsets.get(tp);
                            if (offsetMeta != null) {
                                long currentOffset = offsetMeta.offset();
                                
                                // Get end offset
                                Map<TopicPartition, Long> endOffsets = 
                                    monitoringConsumer.endOffsets(Collections.singletonList(tp));
                                long endOffset = endOffsets.get(tp);
                                
                                long lag = endOffset - currentOffset;
                                logger.info("Partition {}: Current Offset={}, End Offset={}, Lag={}", 
                                    tp.partition(), currentOffset, endOffset, lag);
                                
                                if (lag > 1000) {
                                    logger.warn("HIGH LAG detected on partition {}: {} messages behind", 
                                        tp.partition(), lag);
                                }
                            }
                        } catch (Exception e) {
                            logger.error("Error getting lag for partition {}", tp.partition(), e);
                        }
                    });
                });
            }
            
        } catch (InterruptedException | ExecutionException e) {
            logger.error("Error monitoring consumer group lag", e);
        }
    }
    
    public void logPartitionAssignment(String key, int partition) {
        logger.debug("Key [{}] assigned to partition [{}]", key, partition);
        recordMessageSent(partition);
    }
    
    @PreDestroy
    public void cleanup() {
        if (adminClient != null) {
            adminClient.close();
        }
        if (monitoringConsumer != null) {
            monitoringConsumer.close();
        }
    }
}