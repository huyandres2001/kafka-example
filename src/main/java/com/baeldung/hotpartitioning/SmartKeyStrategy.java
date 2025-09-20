package com.baeldung.hotpartitioning;

import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Random;
import java.util.Set;

@Service
public class SmartKeyStrategy {
    
    private final Random random = new Random();
    private final Set<String> highVolumeCustomers = Set.of(
        "customer-amazon", 
        "customer-walmart", 
        "customer-target"
    );
    
    private final Set<String> enterpriseCustomers = Set.of(
        "customer-microsoft",
        "customer-google", 
        "customer-apple"
    );
    
    public String generateOrderKey(String customerId, LocalDateTime timestamp) {
        if (isEnterpriseCustomer(customerId)) {
            // Split by hour for enterprise customers (highest volume)
            return CompositeKey.createHourlyKey(customerId, timestamp).toString();
        } else if (isHighVolumeCustomer(customerId)) {
            // Use random sub-keys for high volume customers
            int subIndex = random.nextInt(10); // Split across 10 sub-keys
            return CompositeKey.createSubKey(customerId, subIndex).toString();
        } else {
            // Daily grouping for standard customers
            return CompositeKey.createDailyKey(customerId, timestamp).toString();
        }
    }
    
    public String generateUserSessionKey(String userId, String sessionId) {
        // Maintain order within user sessions
        return userId + ":" + sessionId;
    }
    
    public String generatePaymentKey(String transactionId) {
        // Natural unique key for payments - no hot partition risk
        return transactionId;
    }
    
    public String generateAnalyticsKey() {
        // No ordering needed for analytics - return null for even distribution
        return null;
    }
    
    public String generateStateChangeKey(String entityId) {
        // Strict ordering required for state changes
        return entityId;
    }
    
    public String generateIoTKey(String deviceId, LocalDateTime timestamp) {
        // Maintain order within device and time windows (hourly)
        long hourWindow = timestamp.getHour();
        return deviceId + ":" + hourWindow;
    }
    
    private boolean isEnterpriseCustomer(String customerId) {
        return enterpriseCustomers.contains(customerId);
    }
    
    private boolean isHighVolumeCustomer(String customerId) {
        return highVolumeCustomers.contains(customerId);
    }
    
    public KeyStrategy getKeyStrategy(String customerId) {
        if (isEnterpriseCustomer(customerId)) {
            return KeyStrategy.HOURLY_COMPOSITE;
        } else if (isHighVolumeCustomer(customerId)) {
            return KeyStrategy.RANDOM_SUB_KEY;
        } else {
            return KeyStrategy.DAILY_COMPOSITE;
        }
    }
    
    public enum KeyStrategy {
        HOURLY_COMPOSITE,
        DAILY_COMPOSITE,
        RANDOM_SUB_KEY,
        NATURAL_UNIQUE,
        NULL_KEY,
        STRICT_ORDERING
    }
}