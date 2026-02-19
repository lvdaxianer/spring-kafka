package com.ecommerce.kafka.model;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.Objects;

/**
 * 幂等性记录模型
 * <p>
 * 用于记录已处理消息的幂等性信息，防止消息重复处理。
 * 主要字段：
 * 1. messageId: 消息唯一标识
 * 2. orderId: 订单ID
 * 3. version: 消息版本号
 * 4. status: 处理状态
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
public class IdempotentRecord implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 消息唯一标识
     */
    private String messageId;

    /**
     * 订单ID
     */
    private String orderId;

    /**
     * 消息版本号
     */
    private Integer version;

    /**
     * 处理状态：SUCCESS-成功，FAILED-失败
     */
    private ProcessStatus processStatus;

    /**
     * 处理时间
     */
    private LocalDateTime processTime;

    /**
     * 过期时间，超过此时间的记录可被清理
     */
    private LocalDateTime expireTime;

    /**
     * 重试次数
     */
    private Integer retryCount;

    /**
     * 处理状态枚举
     */
    public enum ProcessStatus {
        /**
         * 处理成功
         */
        SUCCESS,
        /**
         * 处理失败
         */
        FAILED,
        /**
         * 处理中
         */
        PROCESSING
    }

    public IdempotentRecord() {
        this.processTime = LocalDateTime.now();
    }

    /**
     * 创建幂等性记录
     *
     * @param messageId 消息ID，不能为空
     * @param orderId   订单ID，不能为空
     * @param version   版本号，不能为空
     * @return 幂等性记录对象
     */
    public static IdempotentRecord of(String messageId, String orderId, Integer version) {
        IdempotentRecord record = new IdempotentRecord();
        record.setMessageId(messageId);
        record.setOrderId(orderId);
        record.setVersion(version);
        record.setProcessStatus(ProcessStatus.SUCCESS);
        record.setProcessTime(LocalDateTime.now());
        record.setRetryCount(0);
        return record;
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

    public Integer getVersion() {
        return version;
    }

    public void setVersion(Integer version) {
        this.version = version;
    }

    public ProcessStatus getProcessStatus() {
        return processStatus;
    }

    public void setProcessStatus(ProcessStatus processStatus) {
        this.processStatus = processStatus;
    }

    public LocalDateTime getProcessTime() {
        return processTime;
    }

    public void setProcessTime(LocalDateTime processTime) {
        this.processTime = processTime;
    }

    public LocalDateTime getExpireTime() {
        return expireTime;
    }

    public void setExpireTime(LocalDateTime expireTime) {
        this.expireTime = expireTime;
    }

    public Integer getRetryCount() {
        return retryCount;
    }

    public void setRetryCount(Integer retryCount) {
        this.retryCount = retryCount;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        IdempotentRecord that = (IdempotentRecord) o;
        return Objects.equals(messageId, that.messageId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(messageId);
    }

    @Override
    public String toString() {
        return "IdempotentRecord{" + "messageId='" + messageId + '\'' + ", orderId='" + orderId + '\'' + ", version=" + version + ", processStatus=" + processStatus + ", processTime=" + processTime + ", expireTime=" + expireTime + ", retryCount=" + retryCount + '}';
    }
}
