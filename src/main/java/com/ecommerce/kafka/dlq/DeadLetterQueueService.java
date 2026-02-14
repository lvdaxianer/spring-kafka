package com.ecommerce.kafka.dlq;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.util.JsonUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Objects;

/**
 * 死信队列服务
 * <p>
 * 将消费失败的消息追加写入到文件中，特点：
 * 1. 顺序写入：消息按顺序追加到文件末尾
 * 2. 只添加不删除：文件只追加，不删除和编辑历史记录
 * 3. 文件锁保护：使用FileLock保证多线程/多进程安全
 * 4. 按天滚动：每天一个文件，便于管理和清理
 * </p>
 * <p>
 * 文件格式：
 * - 文件名：dlq-yyyy-MM-dd.log
 * - 每行一条记录，JSON格式
 * - 包含：时间戳、订单信息、异常信息、重试次数等
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@Component
public class DeadLetterQueueService {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterQueueService.class);

    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter DATETIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    /**
     * 死信队列文件存储目录
     */
    @Value("${app.kafka.dlq.directory:./logs/dlq}")
    private String dlqDirectory;

    /**
     * 死信队列文件前缀
     */
    @Value("${app.kafka.dlq.file-prefix:dlq-}")
    private String filePrefix;

    /**
     * 死信队列文件后缀
     */
    @Value("${app.kafka.dlq.file-suffix:.log}")
    private String fileSuffix;

    /**
     * 最大重试次数，超过此次数的消息写入死信队列
     */
    @Value("${app.kafka.dlq.max-retry:3}")
    private int maxRetry;

    /**
     * 死信队列记录
     * <p>
     * 包含失败消息的所有信息，用于后续人工处理或重试
     * </p>
     */
    public static class DeadLetterRecord {
        /**
         * 记录时间
         */
        private String timestamp;

        /**
         * 消息ID
         */
        private String messageId;

        /**
         * 订单ID
         */
        private String orderId;

        /**
         * 订单消息JSON
         */
        private String orderMessageJson;

        /**
         * 异常类型
         */
        private String exceptionClass;

        /**
         * 异常消息
         */
        private String exceptionMessage;

        /**
         * 异常堆栈（前500字符）
         */
        private String exceptionStack;

        /**
         * 重试次数
         */
        private int retryCount;

        /**
         * Kafka分区
         */
        private int partition;

        /**
         * Kafka offset
         */
        private long offset;

        /**
         * 处理状态：PENDING-待处理, RETRY-重试中, RESOLVED-已解决
         */
        private String status;

        public String getTimestamp() {
            return timestamp;
        }

        public void setTimestamp(String timestamp) {
            this.timestamp = timestamp;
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

        public String getOrderMessageJson() {
            return orderMessageJson;
        }

        public void setOrderMessageJson(String orderMessageJson) {
            this.orderMessageJson = orderMessageJson;
        }

        public String getExceptionClass() {
            return exceptionClass;
        }

        public void setExceptionClass(String exceptionClass) {
            this.exceptionClass = exceptionClass;
        }

        public String getExceptionMessage() {
            return exceptionMessage;
        }

        public void setExceptionMessage(String exceptionMessage) {
            this.exceptionMessage = exceptionMessage;
        }

        public String getExceptionStack() {
            return exceptionStack;
        }

        public void setExceptionStack(String exceptionStack) {
            this.exceptionStack = exceptionStack;
        }

        public int getRetryCount() {
            return retryCount;
        }

        public void setRetryCount(int retryCount) {
            this.retryCount = retryCount;
        }

        public int getPartition() {
            return partition;
        }

        public void setPartition(int partition) {
            this.partition = partition;
        }

        public long getOffset() {
            return offset;
        }

        public void setOffset(long offset) {
            this.offset = offset;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(String status) {
            this.status = status;
        }
    }

    /**
     * 将失败消息写入死信队列
     *
     * @param orderMessage 订单消息，不能为null
     * @param exception    异常信息，不能为null
     * @param partition    Kafka分区号
     * @param offset       Kafka offset
     * @param retryCount   重试次数
     */
    public void writeToDeadLetterQueue(OrderMessage orderMessage, Throwable exception,
            int partition, long offset, int retryCount) {
        Objects.requireNonNull(orderMessage, "orderMessage不能为空");
        Objects.requireNonNull(exception, "exception不能为空");

        DeadLetterRecord record = createRecord(orderMessage, exception, partition, offset, retryCount);
        writeRecord(record);
    }

    /**
     * 将失败消息写入死信队列（使用默认重试次数）
     *
     * @param orderMessage 订单消息，不能为null
     * @param exception    异常信息，不能为null
     * @param partition    Kafka分区号
     * @param offset       Kafka offset
     */
    public void writeToDeadLetterQueue(OrderMessage orderMessage, Throwable exception,
            int partition, long offset) {
        writeToDeadLetterQueue(orderMessage, exception, partition, offset, 0);
    }

    /**
     * 判断是否应该写入死信队列
     *
     * @param retryCount 当前重试次数
     * @return true表示应该写入死信队列，false表示可以继续重试
     */
    public boolean shouldWriteToDeadLetterQueue(int retryCount) {
        return retryCount >= maxRetry;
    }

    /**
     * 创建死信记录
     */
    private DeadLetterRecord createRecord(OrderMessage orderMessage, Throwable exception,
            int partition, long offset, int retryCount) {
        DeadLetterRecord record = new DeadLetterRecord();
        
        record.setTimestamp(LocalDateTime.now().format(DATETIME_FORMATTER));
        record.setMessageId(orderMessage.getMessageId());
        record.setOrderId(orderMessage.getOrderId());
        record.setOrderMessageJson(JsonUtils.toJson(orderMessage));
        record.setExceptionClass(exception.getClass().getName());
        record.setExceptionMessage(truncate(exception.getMessage(), 500));
        record.setExceptionStack(truncate(getStackTrace(exception), 500));
        record.setRetryCount(retryCount);
        record.setPartition(partition);
        record.setOffset(offset);
        record.setStatus("PENDING");
        
        return record;
    }

    /**
     * 写入记录到文件
     * <p>
     * 使用FileLock保证多线程/多进程安全，追加写入文件
     * </p>
     */
    private void writeRecord(DeadLetterRecord record) {
        Path filePath = getFilePath();
        
        try {
            // 确保目录存在
            Files.createDirectories(filePath.getParent());
            
            // 转换为JSON行
            String jsonLine = JsonUtils.toJson(record);
            if (StringUtils.isBlank(jsonLine)) {
                log.error("死信记录序列化失败: orderId={}", record.getOrderId());
                return;
            }
            
            // 追加写入文件（带文件锁）
            writeWithLock(filePath, jsonLine + "\n");
            
            log.info("死信消息已写入: orderId={}, messageId={}, file={}", 
                    record.getOrderId(), record.getMessageId(), filePath);
            
        } catch (Exception e) {
            log.error("写入死信队列失败: orderId={}, error={}", 
                    record.getOrderId(), e.getMessage(), e);
        }
    }

    /**
     * 使用文件锁写入文件
     * <p>
     * 使用FileLock保证多线程/多进程写入安全
     * </p>
     *
     * @param filePath 文件路径
     * @param content  写入内容
     * @throws IOException 写入异常
     */
    private void writeWithLock(Path filePath, String content) throws IOException {
        // 使用RandomAccessFile和FileChannel实现文件锁
        try (RandomAccessFile raf = new RandomAccessFile(filePath.toFile(), "rw");
             FileChannel channel = raf.getChannel()) {
            
            // 获取独占锁
            FileLock lock = channel.lock();
            
            try {
                // 移动到文件末尾
                raf.seek(raf.length());
                
                // 写入内容
                raf.write(content.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                
            } finally {
                // 释放锁
                lock.release();
            }
        }
    }

    /**
     * 获取当天的死信队列文件路径
     *
     * @return 文件路径
     */
    private Path getFilePath() {
        // 如果目录未配置，使用默认目录
        String directory = StringUtils.isNotBlank(dlqDirectory) ? dlqDirectory : "./logs/dlq";
        String date = LocalDateTime.now().format(DATE_FORMATTER);
        String fileName = filePrefix + date + fileSuffix;
        return Paths.get(directory, fileName);
    }

    /**
     * 获取异常堆栈信息
     *
     * @param throwable 异常对象
     * @return 堆栈信息字符串
     */
    private String getStackTrace(Throwable throwable) {
        if (throwable == null) {
            return "";
        }
        
        java.io.StringWriter sw = new java.io.StringWriter();
        java.io.PrintWriter pw = new java.io.PrintWriter(sw);
        throwable.printStackTrace(pw);
        return sw.toString();
    }

    /**
     * 截断字符串
     *
     * @param str       原字符串
     * @param maxLength 最大长度
     * @return 截断后的字符串
     */
    private String truncate(String str, int maxLength) {
        if (str == null) {
            return "";
        }
        if (str.length() <= maxLength) {
            return str;
        }
        return str.substring(0, maxLength) + "...";
    }

    /**
     * 获取死信队列目录
     *
     * @return 目录路径
     */
    public String getDlqDirectory() {
        return dlqDirectory;
    }

    /**
     * 获取最大重试次数
     *
     * @return 最大重试次数
     */
    public int getMaxRetry() {
        return maxRetry;
    }
}
