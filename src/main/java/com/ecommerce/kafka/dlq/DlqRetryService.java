package com.ecommerce.kafka.dlq;

import com.ecommerce.kafka.consumer.OrderMessageConsumer;
import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.service.OrderService;
import com.ecommerce.kafka.util.JsonUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 死信队列重试服务
 * <p>
 * 负责定时重新消费死信队列中的消息，包括：
 * 1. 读取死信队列文件
 * 2. 根据进度记录重试消费
 * 3. 更新消费状态
 * 4. 转移已耗尽的记录
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@Service
public class DlqRetryService {

    private static final Logger log = LoggerFactory.getLogger(DlqRetryService.class);

    private final DlqProgressManager progressManager;
    private final DeadLetterQueueService deadLetterQueueService;
    private final OrderService orderService;

    @Value("${app.kafka.dlq.retry.enabled:true}")
    private boolean retryEnabled;

    @Value("${app.kafka.dlq.retry.max-count:3}")
    private int maxRetryCount;

    @Value("${app.kafka.dlq.retry.batch-size:100}")
    private int batchSize;

    public DlqRetryService(DlqProgressManager progressManager,
            DeadLetterQueueService deadLetterQueueService,
            OrderService orderService) {
        this.progressManager = progressManager;
        this.deadLetterQueueService = deadLetterQueueService;
        this.orderService = orderService;
    }

    /**
     * 执行死信队列重试
     * <p>
     * 处理流程：
     * 1. 获取所有待处理的死信队列文件
     * 2. 对每个文件加载进度记录
     * 3. 重试待处理的记录
     * 4. 保存进度
     * 5. 转移已耗尽的记录
     * </p>
     *
     * @return 处理结果统计
     */
    public RetryResult executeRetry() {
        RetryResult result = new RetryResult();
        
        if (!retryEnabled) {
            log.debug("死信队列重试功能已禁用");
            return result;
        }
        
        log.info("开始执行死信队列重试...");
        
        // 获取所有待处理的死信队列文件
        List<Path> dlqFiles = progressManager.getPendingDlqFiles();
        
        for (Path dlqFile : dlqFiles) {
            try {
                FileRetryResult fileResult = processDlqFile(dlqFile);
                result.addFileResult(dlqFile.getFileName().toString(), fileResult);
            } catch (Exception e) {
                log.error("处理死信队列文件失败: file={}, error={}", 
                        dlqFile.getFileName(), e.getMessage(), e);
                result.addError(dlqFile.getFileName().toString(), e.getMessage());
            }
        }
        
        log.info("死信队列重试完成: {}", result.getSummary());
        return result;
    }

    /**
     * 处理单个死信队列文件
     *
     * @param dlqFile 死信队列文件路径
     * @return 处理结果
     */
    private FileRetryResult processDlqFile(Path dlqFile) throws IOException {
        FileRetryResult result = new FileRetryResult(dlqFile.getFileName().toString());
        
        // 加载进度记录
        DlqProgressRecord progress = progressManager.loadProgress(dlqFile.getFileName().toString());
        
        // 读取文件内容
        List<String> lines = Files.readAllLines(dlqFile);
        
        // 初始化总行数和新行进度
        initProgress(progress, lines.size());
        
        // 获取待重试的行号
        int[] linesToRetry = progress.getLinesToRetry(maxRetryCount);
        
        if (linesToRetry.length == 0) {
            log.debug("没有需要重试的记录: file={}", dlqFile.getFileName());
            return result;
        }
        
        log.info("开始重试死信队列: file={}, recordsToRetry={}", 
                dlqFile.getFileName(), linesToRetry.length);
        
        // 逐条重试
        int processedCount = 0;
        for (int lineNumber : linesToRetry) {
            if (processedCount >= batchSize) {
                log.debug("达到批量处理上限，暂停处理: processedCount={}", processedCount);
                break;
            }
            
            String line = lines.get(lineNumber);
            if (StringUtils.isBlank(line)) {
                continue;
            }
            
            // 处理单条记录
            boolean success = processLine(line, lineNumber, progress, result);
            
            processedCount++;
            progress.updateLastProcessedLine(lineNumber);
        }
        
        // 保存进度
        progressManager.saveProgress(progress);
        
        // 转移已耗尽的记录
        int[] exhaustedLines = progress.getExhaustedLines();
        if (exhaustedLines.length > 0) {
            progressManager.transferExhaustedRecords(dlqFile, exhaustedLines, progress);
            progressManager.saveProgress(progress);
        }
        
        return result;
    }

    /**
     * 初始化进度记录
     * <p>
     * 初始化总行数和所有新行的进度
     * </p>
     *
     * @param progress   进度记录
     * @param totalLines 总行数
     */
    private void initProgress(DlqProgressRecord progress, int totalLines) {
        // 检查是否有新增的行
        if (totalLines > progress.getTotalLines()) {
            // 初始化新行的进度
            for (int i = progress.getTotalLines(); i < totalLines; i++) {
                progress.getOrCreateRecordProgress(i);
            }
            progress.setTotalLines(totalLines);
        }
    }

    /**
     * 处理单条记录
     *
     * @param line       JSON行内容
     * @param lineNumber 行号
     * @param progress   进度记录
     * @param result     处理结果
     * @return true表示处理成功
     */
    private boolean processLine(String line, int lineNumber, 
            DlqProgressRecord progress, FileRetryResult result) {
        
        // 解析死信记录
        DeadLetterQueueService.DeadLetterRecord dlqRecord = 
                JsonUtils.fromJson(line, DeadLetterQueueService.DeadLetterRecord.class);
        
        if (dlqRecord == null) {
            log.warn("解析死信记录失败: lineNumber={}", lineNumber);
            return false;
        }
        
        // 获取或创建该行的进度
        DlqProgressRecord.RecordProgress recordProgress = 
                progress.getOrCreateRecordProgress(lineNumber);
        
        // 检查是否可以重试
        if (!recordProgress.canRetry(maxRetryCount)) {
            return false;
        }
        
        // 解析订单消息
        OrderMessage orderMessage = JsonUtils.fromJson(
                dlqRecord.getOrderMessageJson(), OrderMessage.class);
        
        if (orderMessage == null) {
            String error = "解析订单消息失败";
            recordProgress.markFailed(error);
            result.incrementFailed();
            log.warn("{}: lineNumber={}, messageId={}", error, lineNumber, dlqRecord.getMessageId());
            return false;
        }
        
        // 尝试重新消费
        try {
            boolean success = retryConsume(orderMessage);
            
            if (success) {
                recordProgress.markSuccess();
                result.incrementSuccess();
                log.info("重试消费成功: lineNumber={}, orderId={}", lineNumber, orderMessage.getOrderId());
                return true;
            } else {
                String error = "业务处理返回失败";
                recordProgress.markFailed(error);
                result.incrementFailed();
                log.warn("{}: lineNumber={}, orderId={}", error, lineNumber, orderMessage.getOrderId());
                
                // 检查是否已耗尽
                if (recordProgress.getRetryCount() >= maxRetryCount) {
                    recordProgress.markExhausted();
                    result.incrementExhausted();
                    log.warn("记录重试次数已耗尽: lineNumber={}, orderId={}, retryCount={}", 
                            lineNumber, orderMessage.getOrderId(), recordProgress.getRetryCount());
                }
                return false;
            }
        } catch (Exception e) {
            String error = e.getMessage();
            recordProgress.markFailed(error);
            result.incrementFailed();
            log.error("重试消费异常: lineNumber={}, orderId={}, error={}", 
                    lineNumber, orderMessage.getOrderId(), error);
            
            // 检查是否已耗尽
            if (recordProgress.getRetryCount() >= maxRetryCount) {
                recordProgress.markExhausted();
                result.incrementExhausted();
                log.warn("记录重试次数已耗尽: lineNumber={}, orderId={}, retryCount={}", 
                        lineNumber, orderMessage.getOrderId(), recordProgress.getRetryCount());
            }
            return false;
        }
    }

    /**
     * 重新消费订单消息
     *
     * @param orderMessage 订单消息
     * @return true表示消费成功
     */
    private boolean retryConsume(OrderMessage orderMessage) {
        try {
            // 根据订单状态调用相应的处理方法
            switch (orderMessage.getStatus()) {
                case PENDING -> {
                    return orderService.createOrder(orderMessage);
                }
                case PAID, SHIPPED, DELIVERED, COMPLETED -> {
                    return orderService.updateOrderStatus(
                            orderMessage.getOrderId(), 
                            orderMessage.getStatus(), 
                            orderMessage.getVersion());
                }
                case CANCELLED -> {
                    return orderService.cancelOrder(
                            orderMessage.getOrderId(), 
                            orderMessage.getVersion());
                }
                default -> {
                    log.warn("未知的订单状态: orderId={}, status={}", 
                            orderMessage.getOrderId(), orderMessage.getStatus());
                    return false;
                }
            }
        } catch (Exception e) {
            log.error("重试消费业务处理失败: orderId={}, error={}", 
                    orderMessage.getOrderId(), e.getMessage());
            throw e;
        }
    }

    /**
     * 获取当前配置
     *
     * @return 配置信息
     */
    public String getConfigInfo() {
        return String.format("enabled=%b, maxRetryCount=%d, batchSize=%d", 
                retryEnabled, maxRetryCount, batchSize);
    }

    /**
     * 文件处理结果
     */
    public static class FileRetryResult {
        private final String fileName;
        private int successCount;
        private int failedCount;
        private int exhaustedCount;

        public FileRetryResult(String fileName) {
            this.fileName = fileName;
        }

        public void incrementSuccess() {
            successCount++;
        }

        public void incrementFailed() {
            failedCount++;
        }

        public void incrementExhausted() {
            exhaustedCount++;
        }

        public String getFileName() {
            return fileName;
        }

        public int getSuccessCount() {
            return successCount;
        }

        public int getFailedCount() {
            return failedCount;
        }

        public int getExhaustedCount() {
            return exhaustedCount;
        }

        public int getTotalProcessed() {
            return successCount + failedCount;
        }

        @Override
        public String toString() {
            return String.format("%s: success=%d, failed=%d, exhausted=%d", 
                    fileName, successCount, failedCount, exhaustedCount);
        }
    }

    /**
     * 总处理结果
     */
    public static class RetryResult {
        private final Map<String, FileRetryResult> fileResults = new java.util.HashMap<>();
        private final Map<String, String> errors = new java.util.HashMap<>();

        public void addFileResult(String fileName, FileRetryResult result) {
            fileResults.put(fileName, result);
        }

        public void addError(String fileName, String error) {
            errors.put(fileName, error);
        }

        public int getTotalSuccess() {
            return fileResults.values().stream()
                    .mapToInt(FileRetryResult::getSuccessCount)
                    .sum();
        }

        public int getTotalFailed() {
            return fileResults.values().stream()
                    .mapToInt(FileRetryResult::getFailedCount)
                    .sum();
        }

        public int getTotalExhausted() {
            return fileResults.values().stream()
                    .mapToInt(FileRetryResult::getExhaustedCount)
                    .sum();
        }

        public int getTotalFiles() {
            return fileResults.size();
        }

        public int getTotalErrors() {
            return errors.size();
        }

        public String getSummary() {
            return String.format("files=%d, success=%d, failed=%d, exhausted=%d, errors=%d",
                    getTotalFiles(), getTotalSuccess(), getTotalFailed(), getTotalExhausted(), getTotalErrors());
        }

        public Map<String, FileRetryResult> getFileResults() {
            return fileResults;
        }

        public Map<String, String> getErrors() {
            return errors;
        }
    }
}
