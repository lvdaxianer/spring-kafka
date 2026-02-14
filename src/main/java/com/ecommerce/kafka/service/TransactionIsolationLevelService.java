package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.OrderMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka事务隔离级别服务
 * 面试题补充：事务隔离级别详解
 *
 * Kafka事务隔离级别：
 * ┌─────────────────────────────────────────────────────────────────┐
 * │                    Kafka事务隔离级别                              │
 │                                                                 │
 │  ┌─────────────────────┐    ┌─────────────────────┐             │
 │  │  read_uncommitted   │    │   read_committed   │             │
 │  │  (读未提交)          │    │   (读已提交)        │             │
 │  ├─────────────────────┤    ├─────────────────────┤             │
 │  │ 可读取:              │    │ 可读取:             │             │
 │  │ ✓ 已提交的消息       │    │ ✓ 已提交的消息      │             │
 │  │ ✓ 未提交的消息       │    │ ✗ 未提交的消息      │             │
 │  │ (可能产生幻读)       │    │ (避免幻读)          │             │
 │  └─────────────────────┘    └─────────────────────┘             │
 │                                                                 │
 │  使用场景：                                                     │
 │  - read_uncommitted: 实时监控、日志收集（追求实时性）            │
 │  - read_committed:  订单处理、支付（追求准确性）                │
 │                                                                 │
 └─────────────────────────────────────────────────────────────────┘
 *
 * 隔离级别详解：
 * 1. read_uncommitted：
 *    - 消费者可以读取未提交的事务消息
 *    - 可能读到中间状态的数据
 *    - 延迟最低，但可能读到脏数据
 *
 * 2. read_committed（默认）：
 *    - 消费者只能读取已提交的事务消息
 *    - 不会读到中间状态
 *    - 延迟稍高，但数据准确
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class TransactionIsolationLevelService {

    private static final Logger log = LoggerFactory.getLogger(TransactionIsolationLevelService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    /**
     * 已提交消息缓存（模拟read_committed）
     */
    private final ConcurrentHashMap<String, CommittedMessage> committedMessages = new ConcurrentHashMap<>();

    /**
     * 所有消息缓存（模拟read_uncommitted）
     */
    private final ConcurrentHashMap<String, Object> allMessages = new ConcurrentHashMap<>();

    private final AtomicLong committedCount = new AtomicLong(0);
    private final AtomicLong uncommittedCount = new AtomicLong(0);

    @Value("${app.kafka.topic.order:ecommerce-order}")
    private String orderTopic;

    @Value("${app.kafka.topic.payment:ecommerce-payment}")
    private String paymentTopic;

    public TransactionIsolationLevelService(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * 已提交消息记录
     */
    public static class CommittedMessage {
        private final String messageId;
        private final String key;
        private final Object value;
        private final String topic;
        private final long timestamp;

        public CommittedMessage(String messageId, String key, Object value, String topic, long timestamp) {
            this.messageId = messageId;
            this.key = key;
            this.value = value;
            this.topic = topic;
            this.timestamp = timestamp;
        }

        public String getMessageId() { return messageId; }
        public String getKey() { return key; }
        public Object getValue() { return value; }
        public String getTopic() { return topic; }
        public long getTimestamp() { return timestamp; }
    }

    /**
     * 发送事务消息（已提交模式）
     *
     * @param topic  目标Topic
     * @param key    消息Key
     * @param value  消息内容
     * @return 是否发送成功
     */
    public boolean sendCommittedMessage(String topic, String key, Object value) {
        try {
            kafkaTemplate.executeInTransaction(operations -> {
                try {
                    operations.send(topic, key, value).get();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("发送被中断", e);
                } catch (java.util.concurrent.ExecutionException e) {
                    throw new RuntimeException("发送执行失败", e);
                }
                return true;
            });

            String messageId = topic + "-" + key + "-" + System.currentTimeMillis();
            committedMessages.put(messageId, new CommittedMessage(
                    messageId, key, value, topic, System.currentTimeMillis()));

            committedCount.incrementAndGet();
            log.info("已提交消息发送成功: topic={}, key={}, messageId={}", topic, key, messageId);

            return true;
        } catch (Exception e) {
            log.error("已提交消息发送失败: topic={}, key={}, error={}", topic, key, e.getMessage());
            return false;
        }
    }

    /**
     * 发送消息（未提交模式 - 用于演示）
     * 注意：实际生产中不应发送未提交消息
     *
     * @param topic  目标Topic
     * @param key    消息Key
     * @param value  消息内容
     * @return 是否发送成功
     */
    @Deprecated
    public boolean sendUncommittedMessage(String topic, String key, Object value) {
        try {
            kafkaTemplate.send(topic, key, value).get();

            String messageId = topic + "-" + key + "-" + System.currentTimeMillis();
            allMessages.put(messageId, value);

            uncommittedCount.incrementAndGet();
            log.info("未提交消息发送成功: topic={}, key={}", topic, key);

            return true;
        } catch (Exception e) {
            log.error("未提交消息发送失败: error={}", e.getMessage());
            return false;
        }
    }

    /**
     * 消费者：read_committed 模式
     * 只读取已提交的事务消息
     *
     * @param record 消息记录
     * @param ack   确认机制
     */
    @KafkaListener(topics = {"${app.kafka.topic.order}", "${app.kafka.topic.payment}"},
                   groupId = "committed-consumer-group",
                   properties = {"isolation.level=read_committed"})
    public void consumeCommittedMessage(ConsumerRecord<String, Object> record, Acknowledgment ack) {
        try {
            String messageId = record.topic() + "-" + record.key() + "-" + record.offset();

            // 检查消息是否已提交
            if (committedMessages.containsKey(messageId)) {
                log.info("[read_committed] 消费已提交消息: topic={}, key={}, value={}, offset={}",
                        record.topic(), record.key(), record.value(), record.offset());

                // 执行业务逻辑
                processMessage(record.value());

                if (ack != null) {
                    ack.acknowledge();
                }
            } else {
                log.warn("[read_committed] 消息未提交，跳过: topic={}, key={}, offset={}",
                        record.topic(), record.key(), record.offset());
            }
        } catch (Exception e) {
            log.error("消费消息失败: error={}", e.getMessage());
        }
    }

    /**
     * 消费者：read_uncommitted 模式
     * 读取所有消息，包括未提交的
     *
     * @param record 消息记录
     * @param ack   确认机制
     */
    @KafkaListener(topics = {"${app.kafka.topic.order}", "${app.kafka.topic.payment}"},
                   groupId = "uncommitted-consumer-group",
                   properties = {"isolation.level=read_uncommitted"})
    public void consumeUncommittedMessage(ConsumerRecord<String, Object> record, Acknowledgment ack) {
        try {
            String messageId = record.topic() + "-" + record.key() + "-" + record.offset();

            // 读取所有消息（包括未提交的）
            log.info("[read_uncommitted] 消费消息: topic={}, key={}, value={}, offset={}",
                    record.topic(), record.key(), record.value(), record.offset());

            // 存储到缓存（模拟）
            allMessages.put(messageId, record.value());

            // 执行业务逻辑
            processMessage(record.value());

            if (ack != null) {
                ack.acknowledge();
            }
        } catch (Exception e) {
            log.error("消费消息失败: error={}", e.getMessage());
        }
    }

    /**
     * 处理消息
     */
    private void processMessage(Object message) {
        // 模拟业务处理
        if (message instanceof OrderMessage) {
            OrderMessage order = (OrderMessage) message;
            log.info("处理订单消息: orderId={}, status={}", order.getOrderId(), order.getStatus());
        }
    }

    /**
     * 获取已提交消息数量
     */
    public long getCommittedMessageCount() {
        return committedCount.get();
    }

    /**
     * 获取未提交消息数量
     */
    public long getUncommittedMessageCount() {
        return uncommittedCount.get();
    }

    /**
     * 获取缓存的已提交消息数量
     */
    public int getCachedCommittedCount() {
        return committedMessages.size();
    }

    /**
     * 获取缓存的所有消息数量
     */
    public int getCachedAllCount() {
        return allMessages.size();
    }

    /**
     * 演示：发送事务消息并对比两种隔离级别
     */
    public void demonstrateIsolationLevels(OrderMessage order) {
        log.info("========== 隔离级别演示开始 ==========");

        // 1. 使用read_committed模式发送
        sendCommittedMessage(orderTopic, order.getOrderId(), order);
        log.info("已提交消息数: {}", committedCount.get());

        // 2. 使用read_uncommitted模式发送（模拟）
        sendUncommittedMessage(paymentTopic, order.getOrderId(), order);
        log.info("所有消息数: {}", uncommittedCount.get());

        log.info("========== 隔离级别演示结束 ==========");
    }

    /**
     * 清理过期缓存
     */
    public void cleanupExpiredCache() {
        long now = System.currentTimeMillis();
        long expireTime = 3600000; // 1小时

        committedMessages.entrySet().removeIf(entry ->
                now - entry.getValue().getTimestamp() > expireTime);

        log.info("缓存清理完成，已提交消息缓存大小: {}", committedMessages.size());
    }
}
