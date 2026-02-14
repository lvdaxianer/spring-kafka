package com.ecommerce.kafka.dlq;

/**
 * 死信队列重试配置
 * <p>
 * 配置死信队列重试消费的相关参数
 * </p>
 *
 * @param enabled              是否启用重试，true启用，false禁用
 * @param maxRetryCount        最大重试次数，超过此次数转移到终极失败文件
 * @param retryIntervalSeconds 重试间隔（秒）
 * @param dlqDirectory         死信队列文件目录
 * @param progressDirectory    进度文件目录
 * @param exhaustedDirectory   终极失败文件目录
 * @param batchSize            每次重试处理的批量大小
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
public record DlqRetryConfig(
        boolean enabled,
        int maxRetryCount,
        long retryIntervalSeconds,
        String dlqDirectory,
        String progressDirectory,
        String exhaustedDirectory,
        int batchSize
) {

    /**
     * 默认配置
     */
    public static final DlqRetryConfig DEFAULT = new DlqRetryConfig(
            true,
            3,
            300,
            "./logs/dlq",
            "./logs/dlq/progress",
            "./logs/dlq/exhausted",
            100
    );

    /**
     * 创建默认配置
     *
     * @return 默认配置实例
     */
    public static DlqRetryConfig create() {
        return DEFAULT;
    }

    /**
     * 校验配置是否有效
     *
     * @return true表示有效，false表示无效
     */
    public boolean isValid() {
        return maxRetryCount > 0 
                && retryIntervalSeconds > 0 
                && batchSize > 0
                && dlqDirectory != null 
                && !dlqDirectory.isBlank();
    }
}
