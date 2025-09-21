package com.baeldung.hotpartitioning;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
public class HotPartitionProducerService {
    
    private static final Logger logger = LoggerFactory.getLogger(HotPartitionProducerService.class);
    
    @Autowired
    @Qualifier("hotPartitionKafkaTemplate")
    private KafkaTemplate<String, Order> orderKafkaTemplate;

    @Autowired
    private SmartKeyStrategy smartKeyStrategy;

    @Autowired
    private PartitionMonitor partitionMonitor;
    
    @Value("${hotpartition.orders.topic.name:hot-partition-orders}")
    private String ordersTopic;
    
    public void publishOrderWithCompositeKey(Order order) {
        String key = smartKeyStrategy.generateOrderKey(order.getCustomerId(), order.getTimestamp());
        
        ProducerRecord<String, Order> record = new ProducerRecord<>(ordersTopic, key, order);
        
        orderKafkaTemplate.send(record)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    int partition = result.getRecordMetadata().partition();
                    logger.info("Order sent successfully with composite key [{}] to partition [{}]",
                        key, partition);
                    partitionMonitor.logPartitionAssignment(key, partition);
                } else {
                    logger.error("Failed to send order with key [{}]", key, ex);
                }
            });
    }
    
    public void publishOrderWithBasicKey(Order order) {
        // Basic key strategy - can cause hot partitions
        String key = order.getCustomerId();
        
        ProducerRecord<String, Order> record = new ProducerRecord<>(ordersTopic, key, order);
        
        orderKafkaTemplate.send(record)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    int partition = result.getRecordMetadata().partition();
                    logger.info("Order sent with basic key [{}] to partition [{}]",
                        key, partition);
                    partitionMonitor.logPartitionAssignment(key, partition);
                } else {
                    logger.error("Failed to send order with basic key [{}]", key, ex);
                }
            });
    }
    
    public void publishOrderWithNullKey(Order order) {
        // No key - round robin distribution, no ordering guarantees
        ProducerRecord<String, Order> record = new ProducerRecord<>(ordersTopic, null, order);
        
        orderKafkaTemplate.send(record)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    int partition = result.getRecordMetadata().partition();
                    logger.info("Order sent with null key to partition [{}]", partition);
                    partitionMonitor.logPartitionAssignment("null", partition);
                } else {
                    logger.error("Failed to send order with null key", ex);
                }
            });
    }
    
    public void publishOrderWithSmartStrategy(Order order) {
        String key;
        
        if (order.isIndependent()) {
            // Analytics events - no ordering needed
            key = smartKeyStrategy.generateAnalyticsKey();
        } else {
            // Business events - use smart key strategy
            key = smartKeyStrategy.generateOrderKey(order.getCustomerId(), order.getTimestamp());
        }
        
        ProducerRecord<String, Order> record = new ProducerRecord<>(ordersTopic, key, order);
        
        orderKafkaTemplate.send(record)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    String keyInfo = key != null ? key : "null";
                    int partition = result.getRecordMetadata().partition();
                    logger.info("Order sent with smart strategy key [{}] to partition [{}]",
                        keyInfo, partition);
                    partitionMonitor.logPartitionAssignment(keyInfo, partition);
                } else {
                    logger.error("Failed to send order with smart strategy", ex);
                }
            });
    }
    
    public void demonstrateHotPartitionProblem() {
        logger.info("=== Demonstrating Hot Partition Problem ===");
        
        // Simulate high volume customer (Amazon) causing hot partition
        String hotCustomerId = "customer-amazon";
        LocalDateTime now = LocalDateTime.now();
        
        for (int i = 0; i < 100; i++) {
            Order hotOrder = new Order(
                "order-" + i,
                hotCustomerId,
                "product-" + i,
                1,
                java.math.BigDecimal.valueOf(99.99),
                now.plusMinutes(i),
                "CONFIRMED"
            );
            
            // This will cause hot partition
            publishOrderWithBasicKey(hotOrder);
        }
        
        // Now with composite key solution
        logger.info("=== Applying Composite Key Solution ===");
        
        for (int i = 100; i < 200; i++) {
            Order order = new Order(
                "order-" + i,
                hotCustomerId,
                "product-" + i,
                1,
                java.math.BigDecimal.valueOf(99.99),
                now.plusMinutes(i),
                "CONFIRMED"
            );
            
            // This will distribute load better
            publishOrderWithCompositeKey(order);
        }
    }
}