package com.ecommerce.kafka.dlq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 死信队列重试定时任务
 * <p>
 * 定时触发死信队列的重试消费，配置说明：
 * - enabled: 是否启用重试
 * - cron: 定时任务cron表达式
 * - maxRetryCount: 最大重试次数
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@Component
public class DlqRetryScheduler {

    private static final Logger log = LoggerFactory.getLogger(DlqRetryScheduler.class);

    /**
     * 死信队列重试服务
     */
    private final DlqRetryService dlqRetryService;

    /**
     * 是否启用重试，true启用，false禁用
     */
    @Value("${app.kafka.dlq.retry.enabled:true}")
    private boolean retryEnabled;

    /**
     * 构造函数
     *
     * @param dlqRetryService 死信队列重试服务，不能为null
     */
    public DlqRetryScheduler(DlqRetryService dlqRetryService) {
        this.dlqRetryService = dlqRetryService;
    }

    /**
     * 定时执行死信队列重试
     * <p>
     * 默认每5分钟执行一次
     * cron表达式可通过配置修改: app.kafka.dlq.retry.cron
     * </p>
     */
    @Scheduled(cron = "${app.kafka.dlq.retry.cron:0 0/5 * * * ?}")
    public void scheduledRetry() {
        if (!retryEnabled) {
            log.debug("死信队列重试定时任务已禁用");
            return;
        }

        log.info("死信队列重试定时任务开始执行, 配置: {}", dlqRetryService.getConfigInfo());

        try {
            DlqRetryService.RetryResult result = dlqRetryService.executeRetry();

            if (result.getTotalFiles() > 0) {
                log.info("死信队列重试定时任务完成: {}", result.getSummary());

                // 记录各文件的处理结果
                result.getFileResults().forEach((fileName, fileResult) -> {
                    if (fileResult.getTotalProcessed() > 0 || fileResult.getExhaustedCount() > 0) {
                        log.info("  - {}", fileResult);
                    }
                });

                // 记录错误
                result.getErrors().forEach((fileName, error) -> {
                    log.warn("  - 文件处理错误: fileName={}, error={}", fileName, error);
                });
            } else {
                log.debug("没有待处理的死信队列文件");
            }
        } catch (Exception e) {
            log.error("死信队列重试定时任务执行异常: error={}", e.getMessage(), e);
        }
    }

    /**
     * 手动触发重试（供外部调用）
     *
     * @return 处理结果
     */
    public DlqRetryService.RetryResult manualRetry() {
        log.info("手动触发死信队列重试");
        return dlqRetryService.executeRetry();
    }

    /**
     * 获取当前配置信息
     *
     * @return 配置信息字符串
     */
    public String getConfigInfo() {
        return String.format("enabled=%b, %s", retryEnabled, dlqRetryService.getConfigInfo());
    }
}
