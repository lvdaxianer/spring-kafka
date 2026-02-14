package com.ecommerce.kafka.model;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 库存消息模型
 * 用于库存扣减场景
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
public class InventoryMessage {

    private String messageId;
    private String orderId;
    private String productId;
    private Integer quantity;
    private Integer operationType;
    private BigDecimal price;
    private LocalDateTime timestamp;
    private Long version;

    public static final int OP_DEDUCT = 1;
    public static final int OP_RESTORE = 2;
    public static final int OP_LOCK = 3;
    public static final int OP_UNLOCK = 4;

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getProductId() {
        return productId;
    }

    public void setProductId(String productId) {
        this.productId = productId;
    }

    public Integer getQuantity() {
        return quantity;
    }

    public void setQuantity(Integer quantity) {
        this.quantity = quantity;
    }

    public Integer getOperationType() {
        return operationType;
    }

    public void setOperationType(Integer operationType) {
        this.operationType = operationType;
    }

    public BigDecimal getPrice() {
        return price;
    }

    public void setPrice(BigDecimal price) {
        this.price = price;
    }

    public LocalDateTime getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(LocalDateTime timestamp) {
        this.timestamp = timestamp;
    }

    public Long getVersion() {
        return version;
    }

    public void setVersion(Long version) {
        this.version = version;
    }
}
