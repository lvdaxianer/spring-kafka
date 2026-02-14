package com.ecommerce.kafka.model;

import java.math.BigDecimal;

/**
 * 积分消息模型
 * 用于会员积分场景
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
public class PointsMessage {

    private String messageId;
    private String userId;
    private String orderId;
    private Integer points;
    private String pointsType;
    private String status;
    private BigDecimal amount;
    private Long version;

    public static final String TYPE_EARN = "EARN";
    public static final String TYPE_DEDUCT = "DEDUCT";
    public static final String TYPE_EXPIRE = "EXPIRE";
    public static final String TYPE_ADJUST = "ADJUST";

    public static final String STATUS_PENDING = "PENDING";
    public static final String STATUS_COMPLETED = "COMPLETED";
    public static final String STATUS_FAILED = "FAILED";

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public Integer getPoints() {
        return points;
    }

    public void setPoints(Integer points) {
        this.points = points;
    }

    public String getPointsType() {
        return pointsType;
    }

    public void setPointsType(String pointsType) {
        this.pointsType = pointsType;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public void setAmount(BigDecimal amount) {
        this.amount = amount;
    }

    public Long getVersion() {
        return version;
    }

    public void setVersion(Long version) {
        this.version = version;
    }
}
