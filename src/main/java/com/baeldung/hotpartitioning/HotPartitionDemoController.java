package com.baeldung.hotpartitioning;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

@RestController
@RequestMapping("/hot-partition-demo")
public class HotPartitionDemoController {
    
    @Autowired
    private HotPartitionProducerService producerService;

    @Autowired
    private PartitionMonitor partitionMonitor;
    
    @PostMapping("/demonstrate-problem")
    public String demonstrateHotPartitionProblem() {
        producerService.demonstrateHotPartitionProblem();
        return "Hot partition demonstration completed. Check logs for partition distribution.";
    }
    
    @PostMapping("/simulate-high-volume/{strategy}")
    public String simulateHighVolumeTraffic(@PathVariable String strategy) {
        List<Order> orders = createTestOrders();
        
        switch (strategy.toLowerCase()) {
            case "basic":
                orders.forEach(producerService::publishOrderWithBasicKey);
                return "Sent " + orders.size() + " orders with basic key strategy";
                
            case "composite":
                orders.forEach(producerService::publishOrderWithCompositeKey);
                return "Sent " + orders.size() + " orders with composite key strategy";
                
            case "smart":
                orders.forEach(producerService::publishOrderWithSmartStrategy);
                return "Sent " + orders.size() + " orders with smart key strategy";
                
            case "null":
                orders.forEach(producerService::publishOrderWithNullKey);
                return "Sent " + orders.size() + " orders with null key strategy";
                
            default:
                return "Invalid strategy. Use: basic, composite, smart, or null";
        }
    }
    
    private List<Order> createTestOrders() {
        List<Order> orders = new ArrayList<>();
        LocalDateTime now = LocalDateTime.now();
        
        // High volume customers (will cause hot partitions with basic strategy)
        String[] highVolumeCustomers = {"customer-amazon", "customer-walmart", "customer-target"};
        
        // Regular customers
        String[] regularCustomers = {"customer-smallbiz-1", "customer-smallbiz-2", "customer-medium-1"};
        
        // Create 80% of orders from high volume customers
        for (int i = 0; i < 80; i++) {
            String customerId = highVolumeCustomers[i % highVolumeCustomers.length];
            orders.add(new Order(
                "order-hv-" + i,
                customerId,
                "product-" + (i % 100),
                (i % 5) + 1,
                BigDecimal.valueOf(99.99 + (i % 100)),
                now.plusSeconds(i),
                "CONFIRMED"
            ));
        }
        
        // Create 20% of orders from regular customers
        for (int i = 0; i < 20; i++) {
            String customerId = regularCustomers[i % regularCustomers.length];
            orders.add(new Order(
                "order-reg-" + i,
                customerId,
                "product-" + (i % 20),
                1,
                BigDecimal.valueOf(19.99 + (i % 20)),
                now.plusSeconds(80 + i),
                "CONFIRMED"
            ));
        }
        
        return orders;
    }

    @PostMapping("/demonstrate-monitoring")
    public String demonstratePartitionMonitoring() {
        // Create a scenario that will clearly show partition distribution
        LocalDateTime now = LocalDateTime.now();

        // First, demonstrate hot partition problem with basic key strategy
        String hotCustomer = "customer-mega-corp";
        for (int i = 0; i < 50; i++) {
            Order hotOrder = new Order(
                "hot-order-" + i,
                hotCustomer,
                "product-" + i,
                1,
                BigDecimal.valueOf(199.99),
                now.plusSeconds(i),
                "CONFIRMED"
            );
            producerService.publishOrderWithBasicKey(hotOrder);
        }

        // Wait a moment and then demonstrate better distribution with composite key
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        for (int i = 50; i < 100; i++) {
            Order balancedOrder = new Order(
                "balanced-order-" + i,
                hotCustomer,
                "product-" + i,
                1,
                BigDecimal.valueOf(199.99),
                now.plusSeconds(i),
                "CONFIRMED"
            );
            producerService.publishOrderWithCompositeKey(balancedOrder);
        }

        return "Partition monitoring demonstration completed. " +
               "Check logs in 30 seconds for partition distribution report. " +
               "The first 50 orders (basic key) should show hot partition, " +
               "while the next 50 orders (composite key) should show better distribution.";
    }

    @PostMapping("/analytics-demo")
    public String demonstrateAnalyticsProcessing() {
        LocalDateTime now = LocalDateTime.now();

        // Create analytics events that should be distributed more evenly
        for (int i = 0; i < 30; i++) {
            Order analyticsOrder = new Order(
                "analytics-" + i,
                "customer-analytics-" + (i % 5),
                "product-" + i,
                1,
                BigDecimal.valueOf(99.99),
                now.plusSeconds(i),
                "ANALYTICS" // This will trigger the smart strategy
            );
            producerService.publishOrderWithSmartStrategy(analyticsOrder);
        }

        return "Analytics processing demonstration completed. " +
               "These orders should be distributed more evenly across partitions " +
               "since they use the smart strategy for analytics events.";
    }
}