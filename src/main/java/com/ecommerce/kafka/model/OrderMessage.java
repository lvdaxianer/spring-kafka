package com.ecommerce.kafka.model;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.Objects;

/**
 * 订单消息模型
 * <p>
 * 用于Kafka消息传递的订单数据结构，包含订单基本信息和状态信息。
 * 设计要点：
 * 1. 实现Serializable以支持序列化
 * 2. 包含版本号用于乐观锁控制
 * 3. 包含消息ID用于幂等性判断
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
public class OrderMessage implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 消息唯一标识，用于幂等性判断
     * 格式：{orderId}_{version}_{timestamp}
     */
    private String messageId;

    /**
     * 订单ID，作为Kafka消息的Key，保证同一订单的消息发送到同一分区
     */
    private String orderId;

    /**
     * 用户ID
     */
    private String userId;

    /**
     * 商品ID
     */
    private String productId;

    /**
     * 商品名称
     */
    private String productName;

    /**
     * 商品数量
     */
    private Integer quantity;

    /**
     * 订单金额（单位：分）
     */
    private Long amount;

    /**
     * 订单状态
     */
    private OrderStatus status;

    /**
     * 版本号，用于乐观锁控制，保证消息顺序性
     * 每次状态变更版本号+1
     */
    private Integer version;

    /**
     * 消息创建时间
     */
    private LocalDateTime createTime;

    /**
     * 消息更新时间
     */
    private LocalDateTime updateTime;

    public OrderMessage() {
        this.createTime = LocalDateTime.now();
        this.updateTime = LocalDateTime.now();
        this.version = 1;
    }

    /**
     * 生成消息ID
     * <p>
     * 消息ID格式：{orderId}_{version}_{timestamp}
     * 用于幂等性判断，相同订单号和版本号的消息视为重复消息
     * </p>
     */
    public void generateMessageId() {
        this.messageId = orderId + "_" + version + "_" + System.currentTimeMillis();
    }

    /**
     * 递增版本号
     * <p>
     * 每次订单状态变更时调用，版本号+1
     * 版本号用于乐观锁控制，保证消息处理的顺序性
     * </p>
     */
    public void incrementVersion() {
        this.version = this.version + 1;
        this.updateTime = LocalDateTime.now();
    }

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

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getProductId() {
        return productId;
    }

    public void setProductId(String productId) {
        this.productId = productId;
    }

    public String getProductName() {
        return productName;
    }

    public void setProductName(String productName) {
        this.productName = productName;
    }

    public Integer getQuantity() {
        return quantity;
    }

    public void setQuantity(Integer quantity) {
        this.quantity = quantity;
    }

    public Long getAmount() {
        return amount;
    }

    public void setAmount(Long amount) {
        this.amount = amount;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public void setStatus(OrderStatus status) {
        this.status = status;
    }

    public Integer getVersion() {
        return version;
    }

    public void setVersion(Integer version) {
        this.version = version;
    }

    public LocalDateTime getCreateTime() {
        return createTime;
    }

    public void setCreateTime(LocalDateTime createTime) {
        this.createTime = createTime;
    }

    public LocalDateTime getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(LocalDateTime updateTime) {
        this.updateTime = updateTime;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        OrderMessage that = (OrderMessage) o;
        return Objects.equals(messageId, that.messageId) && Objects.equals(orderId, that.orderId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(messageId, orderId);
    }

    @Override
    public String toString() {
        return "OrderMessage{" + "messageId='" + messageId + '\'' + ", orderId='" + orderId + '\'' + ", userId='" + userId + '\'' + ", productId='" + productId + '\'' + ", productName='" + productName + '\'' + ", quantity=" + quantity + ", amount=" + amount + ", status=" + status + ", version=" + version + ", createTime=" + createTime + ", updateTime=" + updateTime + '}';
    }
}
