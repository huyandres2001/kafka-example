package com.baeldung.hotpartitioning;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class Order {
    
    private String orderId;
    private String customerId;
    private String productId;
    private Integer quantity;
    private BigDecimal amount;
    private LocalDateTime timestamp;
    private String status;
    
    public boolean isIndependent() {
        // Analytics events don't need ordering
        return "ANALYTICS".equals(status);
    }
}