package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka事务回滚服务
 * 面试题补充：事务回滚机制详解
 *
 * 事务回滚原理：
 * ┌─────────────────────────────────────────────────────────────────┐
 * │                    Kafka事务回滚机制                             │
 │                                                                 │
 │   事务执行                                                      │
 │   ┌─────────────┐                                               │
 │   │ send msg1  │                                               │
 │   ├─────────────┤                                               │
 │   │ send msg2  │ ─── 失败 ───► 事务回滚                        │
 │   ├─────────────┤           │     ┌──────────────┐           │
 │   │ send msg3  │           └────►│ abortTransaction│          │
 │   └─────────────┘                 └──────────────┘           │
 │                                              │                │
 │                                              ▼                │
 │                                    ┌──────────────┐          │
 │                                    │ 消息不会投递  │          │
 │                                    │ 到消费者      │          │
 │                                    └──────────────┘          │
 └─────────────────────────────────────────────────────────────────┘
 *
 * 回滚场景：
 * 1. 业务异常导致回滚
 * 2. 消息发送失败导致回滚
 * 3. 事务超时自动回滚
 * 4. 消费者处理失败触发补偿
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class TransactionRollbackService {

    private static final Logger log = LoggerFactory.getLogger(TransactionRollbackService.class);

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topic.order:ecommerce-order}")
    private String orderTopic;

    @Value("${app.kafka.topic.payment:ecommerce-payment}")
    private String paymentTopic;

    @Value("${app.kafka.topic.inventory:ecommerce-inventory}")
    private String inventoryTopic;

    @Value("${app.kafka.topic.compensation:ecommerce-compensation}")
    private String compensationTopic;

    /**
     * 事务记录（实际应存储到数据库）
     */
    private final ConcurrentHashMap<String, TransactionRecord> transactionRecords = new ConcurrentHashMap<>();

    /**
     * 补偿任务表
     */
    private final ConcurrentHashMap<String, CompensationTask> compensationTasks = new ConcurrentHashMap<>();

    /**
     * 事务状态
     */
    public enum TransactionStatus {
        PENDING,    // 待处理
        IN_PROGRESS,// 执行中
        COMMITTED,  // 已提交
        ROLLED_BACK,// 已回滚
        COMPENSATING, // 补偿中
        COMPENSATED  // 已补偿
    }

    /**
     * 事务记录
     */
    public static class TransactionRecord {
        private final String transactionId;
        private final String orderId;
        private final LocalDateTime startTime;
        private TransactionStatus status;
        private final List<String> messages;
        private String errorMessage;
        private int retryCount;

        public TransactionRecord(String transactionId, String orderId) {
            this.transactionId = transactionId;
            this.orderId = orderId;
            this.startTime = LocalDateTime.now();
            this.status = TransactionStatus.PENDING;
            this.messages = new ArrayList<>();
            this.retryCount = 0;
        }

        public String getTransactionId() { return transactionId; }
        public String getOrderId() { return orderId; }
        public LocalDateTime getStartTime() { return startTime; }
        public TransactionStatus getStatus() { return status; }
        public List<String> getMessages() { return messages; }
        public String getErrorMessage() { return errorMessage; }
        public int getRetryCount() { return retryCount; }

        public void setStatus(TransactionStatus status) { this.status = status; }
        public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
        public void incrementRetryCount() { this.retryCount++; }
        public void addMessage(String message) { this.messages.add(message); }
    }

    /**
     * 补偿任务
     */
    public static class CompensationTask {
        private final String taskId;
        private final String originalTransactionId;
        private final String compensationType;
        private final Map<String, Object> compensationData;
        private TransactionStatus status;
        private int retryCount;
        private final LocalDateTime createTime;

        public CompensationTask(String taskId, String originalTransactionId,
                               String compensationType, Map<String, Object> compensationData) {
            this.taskId = taskId;
            this.originalTransactionId = originalTransactionId;
            this.compensationType = compensationType;
            this.compensationData = compensationData;
            this.status = TransactionStatus.PENDING;
            this.retryCount = 0;
            this.createTime = LocalDateTime.now();
        }

        public String getTaskId() { return taskId; }
        public String getOriginalTransactionId() { return originalTransactionId; }
        public String getCompensationType() { return compensationType; }
        public Map<String, Object> getCompensationData() { return compensationData; }
        public TransactionStatus getStatus() { return status; }
        public int getRetryCount() { return retryCount; }
        public LocalDateTime getCreateTime() { return createTime; }

        public void setStatus(TransactionStatus status) { this.status = status; }
        public void incrementRetryCount() { this.retryCount++; }
    }

    /**
     * 执行带回滚机制的分布式事务
     *
     * @param orderMessage     订单消息
     * @param inventoryMessage 库存消息
     * @param paymentMessage   支付消息
     * @return 事务ID
     */
    public String executeTransactionWithRollback(OrderMessage orderMessage,
            com.ecommerce.kafka.model.InventoryMessage inventoryMessage,
            com.ecommerce.kafka.model.PaymentMessage paymentMessage) {

        String transactionId = "TX-" + orderMessage.getOrderId() + "-" + System.currentTimeMillis();
        TransactionRecord record = new TransactionRecord(transactionId, orderMessage.getOrderId());
        transactionRecords.put(transactionId, record);

        log.info("开始执行带回滚机制的事务: transactionId={}, orderId={}", 
                transactionId, orderMessage.getOrderId());

        try {
            record.setStatus(TransactionStatus.IN_PROGRESS);

            // 执行事务操作
            kafkaTemplate.executeInTransaction(operations -> {
                try {
                    // 1. 发送订单消息
                    operations.send(orderTopic, orderMessage.getOrderId(), orderMessage).get();
                    record.addMessage("ORDER:" + orderTopic);

                    // 2. 发送库存扣减消息
                    operations.send(inventoryTopic, inventoryMessage.getProductId(), inventoryMessage).get();
                    record.addMessage("INVENTORY:" + inventoryTopic);

                    // 3. 发送支付消息
                    operations.send(paymentTopic, paymentMessage.getOrderId(), paymentMessage).get();
                    record.addMessage("PAYMENT:" + paymentTopic);

                    return true;
                } catch (Exception e) {
                    throw new RuntimeException("事务消息发送失败: " + e.getMessage(), e);
                }
            });

            // 事务提交成功
            record.setStatus(TransactionStatus.COMMITTED);
            log.info("事务提交成功: transactionId={}, orderId={}", 
                    transactionId, orderMessage.getOrderId());

            return transactionId;

        } catch (Exception e) {
            // 事务执行失败
            log.error("事务执行失败，准备回滚: transactionId={}, error={}", 
                    transactionId, e.getMessage());

            handleTransactionFailure(record, e);
            return null;
        }
    }

    /**
     * 处理事务失败
     */
    private void handleTransactionFailure(TransactionRecord record, Exception e) {
        record.setStatus(TransactionStatus.ROLLED_BACK);
        record.setErrorMessage(e.getMessage());

        log.warn("事务已回滚: transactionId={}, orderId={}, error={}", 
                record.getTransactionId(), record.getOrderId(), e.getMessage());

        // 创建补偿任务
        createCompensationTask(record);
    }

    /**
     * 创建补偿任务
     */
    private void createCompensationTask(TransactionRecord record) {
        String taskId = "COMP-" + record.getTransactionId() + "-" + System.currentTimeMillis();

        Map<String, Object> compensationData = new HashMap<>();
        compensationData.put("orderId", record.getOrderId());
        compensationData.put("originalTransactionId", record.getTransactionId());
        compensationData.put("messages", record.getMessages());

        CompensationTask task = new CompensationTask(
                taskId,
                record.getTransactionId(),
                "TRANSACTION_ROLLBACK",
                compensationData
        );

        compensationTasks.put(taskId, task);
        log.info("补偿任务已创建: taskId={}, transactionId={}", 
                taskId, record.getTransactionId());
    }

    /**
     * 执行补偿操作
     */
    public boolean executeCompensation(String taskId) {
        CompensationTask task = compensationTasks.get(taskId);
        if (task == null) {
            log.warn("补偿任务不存在: taskId={}", taskId);
            return false;
        }

        try {
            task.setStatus(TransactionStatus.COMPENSATING);

            // 发送补偿消息到补偿Topic
            Map<String, Object> compensationMessage = new HashMap<>();
            compensationMessage.put("taskId", taskId);
            compensationMessage.put("originalTransactionId", task.getOriginalTransactionId());
            compensationMessage.put("compensationType", task.getCompensationType());
            compensationMessage.put("compensationData", task.getCompensationData());
            compensationMessage.put("timestamp", System.currentTimeMillis());

            kafkaTemplate.send(compensationTopic, task.getOriginalTransactionId(), compensationMessage).get();

            task.setStatus(TransactionStatus.COMPENSATED);
            log.info("补偿执行成功: taskId={}", taskId);

            return true;

        } catch (Exception e) {
            task.incrementRetryCount();
            log.error("补偿执行失败: taskId={}, retryCount={}, error={}", 
                    taskId, task.getRetryCount(), e.getMessage());

            if (task.getRetryCount() >= 3) {
                log.error("补偿任务重试次数过多，标记为失败: taskId={}", taskId);
            }

            return false;
        }
    }

    /**
     * 定时扫描并重试补偿任务
     */
    public void scanAndRetryCompensationTasks() {
        log.info("开始扫描补偿任务...");

        for (Map.Entry<String, CompensationTask> entry : compensationTasks.entrySet()) {
            CompensationTask task = entry.getValue();

            if ((task.getStatus() == TransactionStatus.PENDING || task.getStatus() == TransactionStatus.ROLLED_BACK)
                    && task.getRetryCount() < 3) {
                executeCompensation(task.getTaskId());
            }
        }
    }

    /**
     * 获取事务状态
     */
    public TransactionStatus getTransactionStatus(String transactionId) {
        TransactionRecord record = transactionRecords.get(transactionId);
        return record != null ? record.getStatus() : null;
    }

    /**
     * 获取补偿任务状态
     */
    public TransactionStatus getCompensationStatus(String taskId) {
        CompensationTask task = compensationTasks.get(taskId);
        return task != null ? task.getStatus() : null;
    }

    /**
     * 回滚指定事务
     */
    public boolean rollbackTransaction(String transactionId) {
        TransactionRecord record = transactionRecords.get(transactionId);
        if (record == null) {
            log.warn("事务记录不存在: transactionId={}", transactionId);
            return false;
        }

        if (record.getStatus() == TransactionStatus.COMMITTED) {
            log.warn("事务已提交，无法回滚: transactionId={}", transactionId);
            return false;
        }

        record.setStatus(TransactionStatus.ROLLED_BACK);
        createCompensationTask(record);

        log.info("事务已标记为回滚: transactionId={}", transactionId);
        return true;
    }

    /**
     * 取消事务（仅未开始的事务可取消）
     */
    public boolean cancelTransaction(String transactionId) {
        TransactionRecord record = transactionRecords.get(transactionId);
        if (record == null) {
            return false;
        }

        if (record.getStatus() == TransactionStatus.PENDING) {
            record.setStatus(TransactionStatus.ROLLED_BACK);
            log.info("事务已取消: transactionId={}", transactionId);
            return true;
        }

        return false;
    }

    /**
     * 获取待处理补偿任务数量
     */
    public long getPendingCompensationCount() {
        return compensationTasks.values().stream()
                .filter(t -> t.getStatus() == TransactionStatus.PENDING 
                          || t.getStatus() == TransactionStatus.ROLLED_BACK)
                .count();
    }
}
