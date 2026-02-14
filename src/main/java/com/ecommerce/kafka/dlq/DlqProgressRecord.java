package com.ecommerce.kafka.dlq;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 死信队列进度记录
 * <p>
 * 记录死信队列文件的处理进度，包括：
 * 1. 当前处理到哪一行
 * 2. 每条记录的状态和重试次数
 * 3. 处理时间戳
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
public class DlqProgressRecord {

    /**
     * 对应的死信队列文件名
     */
    private String fileName;

    /**
     * 最后处理的行号（0-based）
     */
    private int lastProcessedLine;

    /**
     * 总行数
     */
    private int totalLines;

    /**
     * 每行的记录状态 Map<lineNumber, RecordProgress>
     */
    private Map<Integer, RecordProgress> records;

    /**
     * 进度创建时间
     */
    private LocalDateTime createTime;

    /**
     * 进度更新时间
     */
    private LocalDateTime updateTime;

    public DlqProgressRecord() {
        this.records = new ConcurrentHashMap<>();
        this.createTime = LocalDateTime.now();
        this.updateTime = LocalDateTime.now();
    }

    public DlqProgressRecord(String fileName) {
        this();
        this.fileName = fileName;
    }

    /**
     * 单条记录的进度信息
     * <p>
     * 用于追踪每条死信队列记录的处理状态
     * </p>
     */
    public static class RecordProgress {
        
        /**
         * 记录状态：PENDING-待处理, SUCCESS-成功, FAILED-失败, EXHAUSTED-已耗尽
         */
        private DlqRecordStatus status;
        
        /**
         * 已重试次数
         */
        private int retryCount;
        
        /**
         * 最后一次重试时间
         */
        private LocalDateTime lastRetryTime;
        
        /**
         * 最后一次失败的错误信息
         */
        private String lastErrorMessage;

        /**
         * 构造函数，初始化为待处理状态
         */
        public RecordProgress() {
            this.status = DlqRecordStatus.PENDING;
            this.retryCount = 0;
        }

        /**
         * 获取记录状态
         *
         * @return 记录状态，不为null
         */
        public DlqRecordStatus getStatus() {
            return status;
        }

        /**
         * 设置记录状态
         *
         * @param status 记录状态，不能为null
         */
        public void setStatus(DlqRecordStatus status) {
            this.status = status;
        }

        /**
         * 获取已重试次数
         *
         * @return 已重试次数，大于等于0
         */
        public int getRetryCount() {
            return retryCount;
        }

        /**
         * 设置已重试次数
         *
         * @param retryCount 重试次数，必须大于等于0
         */
        public void setRetryCount(int retryCount) {
            this.retryCount = retryCount;
        }

        /**
         * 递增重试次数，同时更新最后重试时间
         */
        public void incrementRetryCount() {
            this.retryCount++;
            this.lastRetryTime = LocalDateTime.now();
        }

        /**
         * 获取最后重试时间
         *
         * @return 最后重试时间，可能为null
         */
        public LocalDateTime getLastRetryTime() {
            return lastRetryTime;
        }

        /**
         * 设置最后重试时间
         *
         * @param lastRetryTime 最后重试时间
         */
        public void setLastRetryTime(LocalDateTime lastRetryTime) {
            this.lastRetryTime = lastRetryTime;
        }

        /**
         * 获取最后错误信息
         *
         * @return 错误信息，可能为null
         */
        public String getLastErrorMessage() {
            return lastErrorMessage;
        }

        /**
         * 设置最后错误信息
         *
         * @param lastErrorMessage 错误信息
         */
        public void setLastErrorMessage(String lastErrorMessage) {
            this.lastErrorMessage = lastErrorMessage;
        }

        /**
         * 标记为成功
         * <p>
         * 将状态设置为SUCCESS，并更新最后重试时间
         * </p>
         */
        public void markSuccess() {
            this.status = DlqRecordStatus.SUCCESS;
            this.lastRetryTime = LocalDateTime.now();
        }

        /**
         * 标记为失败
         * <p>
         * 将状态设置为FAILED，记录错误信息，并递增重试次数
         * </p>
         *
         * @param errorMessage 错误信息，不能为空
         */
        public void markFailed(String errorMessage) {
            this.status = DlqRecordStatus.FAILED;
            this.lastErrorMessage = errorMessage;
            incrementRetryCount();
        }

        /**
         * 标记为已耗尽
         * <p>
         * 将状态设置为EXHAUSTED，表示已超过最大重试次数
         * </p>
         */
        public void markExhausted() {
            this.status = DlqRecordStatus.EXHAUSTED;
            this.lastRetryTime = LocalDateTime.now();
        }

        /**
         * 判断是否可以重试
         * <p>
         * 条件：状态为PENDING或FAILED，且重试次数小于最大重试次数
         * </p>
         *
         * @param maxRetryCount 最大重试次数，必须大于0
         * @return true表示可以继续重试，false表示不能重试
         */
        public boolean canRetry(int maxRetryCount) {
            return status.canRetry() && retryCount < maxRetryCount;
        }
    }

    /**
     * 获取或创建指定行的进度记录
     *
     * @param lineNumber 行号
     * @return 进度记录
     */
    public RecordProgress getOrCreateRecordProgress(int lineNumber) {
        return records.computeIfAbsent(lineNumber, k -> new RecordProgress());
    }

    /**
     * 获取指定行的进度记录
     *
     * @param lineNumber 行号
     * @return 进度记录，不存在返回null
     */
    public RecordProgress getRecordProgress(int lineNumber) {
        return records.get(lineNumber);
    }

    /**
     * 更新最后处理行号
     *
     * @param lineNumber 行号
     */
    public void updateLastProcessedLine(int lineNumber) {
        this.lastProcessedLine = Math.max(this.lastProcessedLine, lineNumber);
        this.updateTime = LocalDateTime.now();
    }

    /**
     * 获取待重试的行号列表
     *
     * @param maxRetryCount 最大重试次数
     * @return 待重试的行号数组
     */
    public int[] getLinesToRetry(int maxRetryCount) {
        return records.entrySet().stream()
                .filter(e -> e.getValue().canRetry(maxRetryCount))
                .mapToInt(Map.Entry::getKey)
                .sorted()
                .toArray();
    }

    /**
     * 获取已耗尽的行号列表
     *
     * @return 已耗尽的行号数组
     */
    public int[] getExhaustedLines() {
        return records.entrySet().stream()
                .filter(e -> e.getValue().getStatus() == DlqRecordStatus.EXHAUSTED)
                .mapToInt(Map.Entry::getKey)
                .sorted()
                .toArray();
    }

    /**
     * 统计各状态的记录数
     *
     * @return 统计信息字符串
     */
    public String getStatistics() {
        long pending = records.values().stream()
                .filter(r -> r.getStatus() == DlqRecordStatus.PENDING).count();
        long success = records.values().stream()
                .filter(r -> r.getStatus() == DlqRecordStatus.SUCCESS).count();
        long failed = records.values().stream()
                .filter(r -> r.getStatus() == DlqRecordStatus.FAILED).count();
        long exhausted = records.values().stream()
                .filter(r -> r.getStatus() == DlqRecordStatus.EXHAUSTED).count();
        
        return String.format("总计: %d, 待处理: %d, 成功: %d, 失败: %d, 已耗尽: %d",
                records.size(), pending, success, failed, exhausted);
    }

    public String getFileName() {
        return fileName;
    }

    public void setFileName(String fileName) {
        this.fileName = fileName;
    }

    public int getLastProcessedLine() {
        return lastProcessedLine;
    }

    public void setLastProcessedLine(int lastProcessedLine) {
        this.lastProcessedLine = lastProcessedLine;
    }

    public int getTotalLines() {
        return totalLines;
    }

    public void setTotalLines(int totalLines) {
        this.totalLines = totalLines;
    }

    public Map<Integer, RecordProgress> getRecords() {
        return records;
    }

    public void setRecords(Map<Integer, RecordProgress> records) {
        this.records = records;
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
}
