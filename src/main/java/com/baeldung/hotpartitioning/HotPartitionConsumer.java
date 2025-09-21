package com.baeldung.hotpartitioning;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class HotPartitionConsumer {
    
    private static final Logger logger = LoggerFactory.getLogger(HotPartitionConsumer.class);
    
    @KafkaListener(
        topics = "${hotpartition.orders.topic.name:hot-partition-orders}",
        groupId = "${hotpartition.consumer.group.id:hot-partition-consumer-group}",
        containerFactory = "orderProcessingKafkaListenerContainerFactory"
    )
    public void processOrder(
            ConsumerRecord<String, Order> record,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        
        Order order = record.value();
        String key = record.key();
        
        logger.info("Processing order [{}] from partition [{}] with key [{}]", 
            order.getOrderId(), partition, key);
        
        // Simulate processing time
        try {
            Thread.sleep(100); // 100ms processing time
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("Processing interrupted", e);
        }
        
        // Log successful processing
        logger.info("Successfully processed order [{}] for customer [{}]", 
            order.getOrderId(), order.getCustomerId());
    }
    
    @KafkaListener(
        topics = "${hotpartition.orders.topic.name:hot-partition-orders}",
        groupId = "analytics-consumer-group",
        containerFactory = "analyticsKafkaListenerContainerFactory"
    )
    public void processOrderForAnalytics(
            ConsumerRecord<String, Order> record,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
        
        Order order = record.value();
        
        logger.info("Analytics processing order [{}] from partition [{}]", 
            order.getOrderId(), partition);
        
        // Analytics processing - typically faster
        // Update metrics, create events, etc.
    }
}