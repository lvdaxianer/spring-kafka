package com.ecommerce.kafka.dlq;

/**
 * 死信队列记录状态
 * <p>
 * 定义死信队列记录的处理状态
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
public enum DlqRecordStatus {

    /**
     * 待处理 - 初始状态
     */
    PENDING("待处理"),

    /**
     * 处理成功
     */
    SUCCESS("处理成功"),

    /**
     * 处理失败，可继续重试
     */
    FAILED("处理失败"),

    /**
     * 已耗尽 - 超过最大重试次数，转移到终极失败文件
     */
    EXHAUSTED("已耗尽");

    private final String desc;

    DlqRecordStatus(String desc) {
        this.desc = desc;
    }

    public String getDesc() {
        return desc;
    }

    /**
     * 判断是否可以继续重试
     *
     * @return true表示可以继续重试，false表示不能
     */
    public boolean canRetry() {
        return this == PENDING || this == FAILED;
    }

    /**
     * 判断是否已完成（成功或耗尽）
     *
     * @return true表示已完成，false表示未完成
     */
    public boolean isCompleted() {
        return this == SUCCESS || this == EXHAUSTED;
    }
}
