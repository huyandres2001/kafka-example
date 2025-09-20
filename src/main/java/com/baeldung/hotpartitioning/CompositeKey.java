package com.baeldung.hotpartitioning;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class CompositeKey {
    
    private String businessKey;
    private String distributionKey;
    
    public static CompositeKey createDailyKey(String businessKey, LocalDateTime timestamp) {
        String dailyKey = timestamp.format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        return new CompositeKey(businessKey, dailyKey);
    }
    
    public static CompositeKey createHourlyKey(String businessKey, LocalDateTime timestamp) {
        String hourlyKey = timestamp.format(DateTimeFormatter.ofPattern("yyyyMMddHH"));
        return new CompositeKey(businessKey, hourlyKey);
    }
    
    public static CompositeKey createSubKey(String businessKey, int subIndex) {
        return new CompositeKey(businessKey, "sub-" + subIndex);
    }
    
    @Override
    public String toString() {
        return businessKey + ":" + distributionKey;
    }
    
    public static CompositeKey fromString(String compositeKeyStr) {
        String[] parts = compositeKeyStr.split(":", 2);
        if (parts.length != 2) {
            throw new IllegalArgumentException("Invalid composite key format: " + compositeKeyStr);
        }
        return new CompositeKey(parts[0], parts[1]);
    }
}