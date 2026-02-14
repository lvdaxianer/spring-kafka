package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import com.ecommerce.kafka.util.JsonUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 分布式延时主题+定时扫描延迟队列服务
 * 面试题11：延迟消息 - 方案2：单独延时主题 + 定时扫描（分布式版）
 *
 * 分布式实现原理：
 * - 消息存储在Kafka延时Topic中（天然分布式存储）
 * - 使用Kafka消费者组实现分布式消费
 * - 多个消费者实例自动负载均衡
 * - 每个消费者只处理分配到的分区
 *
 * 架构：
 * ┌─────────────────────────────────────────────────────────┐
 * │              分布式延时主题架构                          │
 │                                                         │
 │   生产者                                                  │
 │      │                                                    │
 │      │  send(delay=30min)                               │
 │      ▼                                                    │
 │   ┌─────────────────────────────────────────────────┐   │
 │   │           延时Topic (Kafka)                      │   │
 │   │  partition0  partition1  partition2             │   │
 │   │  [msg1]      [msg2]      [msg3]                 │   │
 │   └─────────────────────────────────────────────────┘   │
 │      │              │              │                      │
 │      ▼              ▼              ▼                      │
 │   ┌──────┐      ┌──────┐      ┌──────┐                 │
 │   │消费组│      │消费组│      │消费组│  ← 多实例部署     │
 │   │实例1 │      │实例2 │      │实例3 │                  │
 │   └──────┘      └──────┘      └──────┘                 │
 │      │              │              │                      │
 │      │    检查执行时间，转发到目标Topic                   │
 │      └──────────────┼──────────────┘                      │
 │                     ▼                                     │
 │            ┌─────────────┐                               │
 │            │  目标Topic  │  → 最终消费者                   │
 │            └─────────────┘                               │
 └─────────────────────────────────────────────────────────┘
 *
 * 优点：
 * - 天然分布式支持，消息存储在Kafka中
 * - 利用Kafka分区和消费者组实现负载均衡
 * - 高可用，Kafka副本机制保证消息不丢失
 * - 无需额外组件
 *
 * 缺点：
 * - 有一定的延迟精度问题（取决于扫描频率）
 * - 消息需要在Kafka中长时间存储
 * - 需要管理多个Topic
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class ScheduledTopicDelayQueueService {

    private static final Logger log = LoggerFactory.getLogger(ScheduledTopicDelayQueueService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    private static final String DELAY_TOPIC_PREFIX = "delay-";
    private static final String TARGET_TOPIC_PREFIX = "target-";

    private final ConcurrentHashMap<String, DelayMessageMetadata> messageMetadata;
    private final ConcurrentHashMap<String, WaitingMessage> waitingMessages;

    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong totalProcessedCount = new AtomicLong(0);

    public ScheduledTopicDelayQueueService(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.messageMetadata = new ConcurrentHashMap<>();
        this.waitingMessages = new ConcurrentHashMap<>();
        log.info("分布式延时主题延迟队列服务已启动");
    }

    /**
     * 延迟消息元数据
     */
    static class DelayMessageMetadata {
        private final String messageId;
        private final String targetTopic;
        private final String key;
        private final String messageJson;
        private final long executeTime;
        private final long createTime;
        private final String partition;
        private int retryCount;

        public DelayMessageMetadata(String messageId, String targetTopic, String key,
                                     String messageJson, long executeTime, String partition) {
            this.messageId = messageId;
            this.targetTopic = targetTopic;
            this.key = key;
            this.messageJson = messageJson;
            this.executeTime = executeTime;
            this.createTime = System.currentTimeMillis();
            this.partition = partition;
            this.retryCount = 0;
        }

        public String getMessageId() { return messageId; }
        public String getTargetTopic() { return targetTopic; }
        public String getKey() { return key; }
        public String getMessageJson() { return messageJson; }
        public long getExecuteTime() { return executeTime; }
        public long getCreateTime() { return createTime; }
        public String getPartition() { return partition; }
        public int getRetryCount() { return retryCount; }
        public void incrementRetryCount() { this.retryCount++; }
    }

    /**
     * 待处理消息
     */
    static class WaitingMessage {
        private final String messageId;
        private final String targetTopic;
        private final String key;
        private final String messageJson;
        private final long executeTime;
        private final String partition;

        public WaitingMessage(String messageId, String targetTopic, String key,
                              String messageJson, long executeTime, String partition) {
            this.messageId = messageId;
            this.targetTopic = targetTopic;
            this.key = key;
            this.messageJson = messageJson;
            this.executeTime = executeTime;
            this.partition = partition;
        }

        public String getMessageId() { return messageId; }
        public String getTargetTopic() { return targetTopic; }
        public String getKey() { return key; }
        public String getMessageJson() { return messageJson; }
        public long getExecuteTime() { return executeTime; }
        public String getPartition() { return partition; }
    }

    /**
     * 发送延迟消息到延时Topic（分布式版）
     * 消息发送到Kafka，由Kafka分区机制实现分布式存储
     *
     * @param topic      目标Topic
     * @param key        消息Key（用于分区）
     * @param message    消息内容
     * @param delayMs    延迟毫秒数
     */
    public void sendToDelayTopic(String topic, String key, Object message, long delayMs) {
        String messageId = key + "-" + System.currentTimeMillis();
        long executeTime = System.currentTimeMillis() + delayMs;
        String messageJson = JsonUtils.toJson(message);

        Map<String, Object> delayMessage = new HashMap<>();
        delayMessage.put("messageId", messageId);
        delayMessage.put("targetTopic", topic);
        delayMessage.put("key", key);
        delayMessage.put("message", messageJson);
        delayMessage.put("executeTime", executeTime);
        delayMessage.put("delayMs", delayMs);
        delayMessage.put("timestamp", System.currentTimeMillis());

        String delayTopic = calculateDelayTopic(delayMs);

        var sendFuture = kafkaTemplate.send(delayTopic, key, delayMessage);
        if (sendFuture != null) {
            sendFuture.whenComplete((result, ex) -> {
                if (ex == null) {
                    int partition = result.getRecordMetadata().partition();
                    log.info("分布式延时消息已发送: messageId={}, delayTopic={}, partition={}, delay={}ms",
                            messageId, delayTopic, partition, delayMs);

                    DelayMessageMetadata metadata = new DelayMessageMetadata(
                            messageId, topic, key, messageJson, executeTime, String.valueOf(partition));
                    messageMetadata.put(messageId, metadata);

                    WaitingMessage waitingMessage = new WaitingMessage(
                            messageId, topic, key, messageJson, executeTime, String.valueOf(partition));
                    waitingMessages.put(messageId, waitingMessage);
                } else {
                    log.error("发送分布式延时消息失败: messageId={}, error={}", messageId, ex.getMessage());
                }
            });
        } else {
            log.warn("KafkaTemplate.send返回null，跳过元数据存储");
        }
    }

    /**
     * 根据延迟时间计算延时Topic
     */
    private String calculateDelayTopic(long delayMs) {
        if (delayMs <= 60 * 1000) {
            return DELAY_TOPIC_PREFIX + "1min";
        } else if (delayMs <= 5 * 60 * 1000) {
            return DELAY_TOPIC_PREFIX + "5min";
        } else if (delayMs <= 30 * 60 * 1000) {
            return DELAY_TOPIC_PREFIX + "30min";
        } else if (delayMs <= 60 * 60 * 1000) {
            return DELAY_TOPIC_PREFIX + "1hour";
        } else {
            return DELAY_TOPIC_PREFIX + "1day";
        }
    }

    /**
     * 分布式消费延时Topic消息（Kafka Listener方式）
     * 多个消费者实例组成消费者组，自动负载均衡
     *
     * @param message 延时消息
     * @param ack    确认机制
     */
    @KafkaListener(topics = "delay-1min,delay-5min,delay-30min,delay-1hour,delay-1day",
                   groupId = "delay-queue-consumer-group",
                   properties = {"max.poll.records=50"})
    public void consumeDelayMessage(Map<String, Object> message, Acknowledgment ack) {
        try {
            String messageId = (String) message.get("messageId");
            String targetTopic = (String) message.get("targetTopic");
            String key = (String) message.get("key");
            String messageJson = (String) message.get("message");
            Long executeTime = (Long) message.get("executeTime");

            long now = System.currentTimeMillis();
            if (executeTime != null && executeTime > now) {
                long waitMs = executeTime - now;
                if (waitMs <= 60000) {
                    Thread.sleep(waitMs);
                }
            }

            kafkaTemplate.send(targetTopic, key, messageJson).get();

            processedCount.incrementAndGet();
            totalProcessedCount.incrementAndGet();

            if (ack != null) {
                ack.acknowledge();
            }

            waitingMessages.remove(messageId);
            messageMetadata.remove(messageId);

            log.info("分布式消费延时消息成功: messageId={}, targetTopic={}, key={}", messageId, targetTopic, key);
        } catch (Exception e) {
            log.error("分布式消费延时消息失败: error={}", e.getMessage());
        }
    }

    /**
     * 定时扫描并处理到期的延迟消息（内存辅助扫描）
     * 作为Kafka Listener的备份方案
     */
    @Scheduled(fixedDelay = 5000)
    public void scanAndProcessExpiredMessages() {
        long now = System.currentTimeMillis();

        List<String> expiredKeys = new ArrayList<>();
        for (Map.Entry<String, WaitingMessage> entry : waitingMessages.entrySet()) {
            WaitingMessage msg = entry.getValue();
            if (msg.getExecuteTime() <= now) {
                expiredKeys.add(entry.getKey());
            }
        }

        for (String key : expiredKeys) {
            WaitingMessage waitingMessage = waitingMessages.get(key);
            if (waitingMessage != null) {
                try {
                    kafkaTemplate.send(waitingMessage.getTargetTopic(),
                            waitingMessage.getKey(),
                            waitingMessage.getMessageJson()).get();

                    waitingMessages.remove(key);
                    messageMetadata.remove(key);

                    log.info("扫描处理分布式延时消息: messageId={}", waitingMessage.getMessageId());
                } catch (Exception e) {
                    log.error("扫描处理延时消息失败: messageId={}, error={}",
                            waitingMessage.getMessageId(), e.getMessage());
                }
            }
        }
    }

    /**
     * 订单延迟取消
     */
    public void scheduleOrderCancel(String orderId, long delayMinutes) {
        OrderMessage cancelMessage = new OrderMessage();
        cancelMessage.setOrderId(orderId);
        cancelMessage.setStatus(OrderStatus.CANCELLED);
        cancelMessage.setMessageId("CANCEL-" + orderId);

        sendToDelayTopic("order-topic", orderId, cancelMessage, delayMinutes * 60 * 1000);
        log.info("订单延迟取消已安排(分布式延时主题): orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 支付延迟提醒
     */
    public void schedulePaymentReminder(String orderId, long delayMinutes) {
        OrderMessage reminderMessage = new OrderMessage();
        reminderMessage.setOrderId(orderId);
        reminderMessage.setStatus(OrderStatus.PENDING);
        reminderMessage.setMessageId("REMINDER-" + orderId);

        sendToDelayTopic("payment-topic", orderId, reminderMessage, delayMinutes * 60 * 1000);
        log.info("支付提醒已安排(分布式延时主题): orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 物流延迟通知
     */
    public void scheduleShippingNotification(String orderId, long delayMinutes) {
        OrderMessage shippingMessage = new OrderMessage();
        shippingMessage.setOrderId(orderId);
        shippingMessage.setStatus(OrderStatus.SHIPPED);
        shippingMessage.setMessageId("SHIPPING-" + orderId);

        sendToDelayTopic("shipping-topic", orderId, shippingMessage, delayMinutes * 60 * 1000);
        log.info("物流通知已安排(分布式延时主题): orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 获取待处理消息数量
     */
    public int getPendingCount() {
        return waitingMessages.size();
    }

    /**
     * 获取已处理消息数量
     */
    public long getProcessedCount() {
        return totalProcessedCount.get();
    }

    /**
     * 获取本实例处理数量
     */
    public long getInstanceProcessedCount() {
        return processedCount.get();
    }

    /**
     * 取消延迟消息
     */
    public boolean cancelDelayMessage(String messageId) {
        WaitingMessage removed = waitingMessages.remove(messageId);
        if (removed != null) {
            messageMetadata.remove(messageId);
            log.info("取消分布式延时消息成功: messageId={}", messageId);
            return true;
        }
        return false;
    }
}
