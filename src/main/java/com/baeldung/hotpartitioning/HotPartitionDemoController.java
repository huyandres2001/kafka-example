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
}