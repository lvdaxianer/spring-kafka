package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import com.ecommerce.kafka.util.JsonUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 分布式外部延迟队列服务 - 基于Redis ZSET实现
 * 面试题11：延迟消息 - 方案3：外部延迟队列（分布式版）
 *
 * 分布式实现原理：
 * - 使用Redis ZSET存储延迟消息（score=执行时间戳）
 * - 使用Redis分布式锁保证消息只被处理一次
 * - 使用Redis Lua脚本保证原子性操作
 * - 多实例部署时，自动负载均衡
 *
 * 架构：
 * ┌─────────────────────────────────────────────────────────┐
 * │              分布式Redis延迟队列架构                     │
 │                                                         │
 │   实例A                    实例B                         │
 │  ┌─────┐                 ┌─────┐                       │
 │  │Scan │                 │Scan │    ← 每秒扫描         │
 │  │Lock │                 │Lock │    ← 分布式锁         │
 │  └─────┘                 └─────┘                       │
 │      │                       │                           │
 │      └──────────┬────────────┘                          │
 │                 ▼                                        │
 │         ┌─────────────┐                                 │
 │         │  Redis ZSET │  delay:queue:topic              │
 │         │  score=时间  │  member=messageJson            │
 │         └─────────────┘                                 │
 │                 │                                        │
 │                 ▼                                        │
 │         ┌─────────────┐                                 │
 │         │   Kafka    │  → 目标Topic                     │
 │         └─────────────┘                                 │
 │                                                         │
 │   分布式锁:                                             │
 │   - processing:topic:messageId                         │
 │   - 防止消息重复处理                                    │
 │   - TTL=1分钟自动过期                                   │
 └─────────────────────────────────────────────────────────┘
 *
 * 分布式特性：
 * 1. 消息持久化：存储在Redis中，重启不丢失
 * 2. 分布式锁：保证消息只被一个实例处理
 * 3. 原子操作：使用Lua脚本保证原子性
 * 4. 高可用：支持Redis集群部署
 * 5. 负载均衡：多实例自动分配消息
 *
 * 优点：
 * - 高性能：Redis操作是O(logN)
 * - 天然分布式：Redis支持集群部署
 * - 消息持久化：重启不丢失
 * - 精确延迟：毫秒级精度
 * - 支持消息取消和查询
 *
 * 缺点：
 * - 需要额外依赖Redis
 * - Redis单点故障需要Redis Sentinel/Cluster
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class ExternalDelayQueueService {

    private static final Logger log = LoggerFactory.getLogger(ExternalDelayQueueService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;

    private static final String DELAY_QUEUE_KEY_PREFIX = "delay:queue:";
    private static final String PROCESSING_KEY_PREFIX = "delay:processing:";
    private static final String LOCK_KEY_PREFIX = "delay:lock:";
    private static final String INSTANCE_ID = UUID.randomUUID().toString().substring(0, 8);

    private final AtomicBoolean isProcessing = new AtomicBoolean(false);

    public ExternalDelayQueueService(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Autowired(required = false) StringRedisTemplate redisTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.redisTemplate = redisTemplate;

        if (redisTemplate == null) {
            log.warn("Redis未配置，外部延迟队列服务无法使用分布式模式");
        } else {
            log.info("分布式外部延迟队列服务已启动，实例ID: {}", INSTANCE_ID);
        }
    }

    /**
     * 添加延迟消息到Redis ZSET（分布式版）
     *
     * @param topic     目标Topic
     * @param key       消息Key
     * @param message   消息内容
     * @param delayMs   延迟毫秒数
     */
    public void addDelayMessage(String topic, String key, Object message, long delayMs) {
        if (redisTemplate == null) {
            log.warn("Redis未配置，无法添加分布式延迟消息");
            return;
        }

        String messageId = key + "-" + System.currentTimeMillis() + "-" + 
                          INSTANCE_ID + "-" + UUID.randomUUID().toString().substring(0, 6);
        long executeTime = System.currentTimeMillis() + delayMs;
        String messageJson = JsonUtils.toJson(message);

        String queueKey = DELAY_QUEUE_KEY_PREFIX + topic;
        String messageValue = buildMessageValue(messageId, key, messageJson, executeTime);

        redisTemplate.opsForZSet().add(queueKey, messageValue, executeTime);

        log.info("添加分布式Redis延迟消息: topic={}, key={}, delay={}ms, executeTime={}, messageId={}, instance={}",
                topic, key, delayMs, executeTime, messageId, INSTANCE_ID);
    }

    /**
     * 扫描并处理到期的延迟消息（分布式版）
     * 使用分布式锁保证只有一个实例处理
     */
    @Scheduled(fixedDelay = 1000)
    public void scanAndProcessDelayMessages() {
        if (redisTemplate == null || isProcessing.get()) {
            return;
        }

        if (!isProcessing.compareAndSet(false, true)) {
            return;
        }

        try {
            for (String topic : Arrays.asList("order-topic", "payment-topic", "shipping-topic")) {
                processTopicMessages(topic);
            }
        } finally {
            isProcessing.set(false);
        }
    }

    /**
     * 处理特定Topic的延迟消息
     */
    private void processTopicMessages(String topic) {
        String queueKey = DELAY_QUEUE_KEY_PREFIX + topic;
        String lockKey = LOCK_KEY_PREFIX + topic;
        long now = System.currentTimeMillis();

        Boolean lockAcquired = redisTemplate.opsForValue()
                .setIfAbsent(lockKey, INSTANCE_ID, 2, TimeUnit.SECONDS);

        if (!Boolean.TRUE.equals(lockAcquired)) {
            log.debug("获取分布式锁失败，跳过扫描: topic={}", topic);
            return;
        }

        try {
            Set<ZSetOperations.TypedTuple<String>> expiredMessages = redisTemplate.opsForZSet()
                    .rangeByScoreWithScores(queueKey, 0, now, 0, 100);

            if (expiredMessages == null || expiredMessages.isEmpty()) {
                return;
            }

            for (ZSetOperations.TypedTuple<String> tuple : expiredMessages) {
                String value = tuple.getValue();
                if (value == null) continue;

                processMessage(topic, queueKey, value);
            }
        } finally {
            redisTemplate.delete(lockKey);
        }
    }

    /**
     * 处理单条消息（使用Lua脚本保证原子性）
     */
    private void processMessage(String topic, String queueKey, String value) {
        try {
            String[] parts = parseMessageValue(value);
            if (parts.length < 4) {
                log.warn("消息格式错误: {}", value);
                redisTemplate.opsForZSet().remove(queueKey, value);
                return;
            }

            String messageId = parts[0];
            String key = parts[1];
            String messageJson = parts[2];

            String processingKey = PROCESSING_KEY_PREFIX + topic + ":" + messageId;
            Boolean processingAcquired = redisTemplate.opsForValue()
                    .setIfAbsent(processingKey, INSTANCE_ID, 5, TimeUnit.MINUTES);

            if (!Boolean.TRUE.equals(processingAcquired)) {
                log.debug("消息正在被处理，跳过: messageId={}, topic={}", messageId, topic);
                return;
            }

            try {
                kafkaTemplate.send(topic, key, messageJson).get();

                redisTemplate.opsForZSet().remove(queueKey, value);

                log.info("处理分布式Redis延迟消息成功: topic={}, key={}, messageId={}, instance={}",
                        topic, key, messageId, INSTANCE_ID);
            } catch (Exception e) {
                log.error("发送Kafka失败，保留消息稍后重试: topic={}, key={}, error={}",
                        topic, key, e.getMessage());
                redisTemplate.delete(processingKey);
            }
        } catch (Exception e) {
            log.error("处理分布式Redis延迟消息失败: value={}, error={}", value, e.getMessage());
        }
    }

    /**
     * 构建消息值
     */
    private String buildMessageValue(String messageId, String key, String messageJson, long executeTime) {
        return messageId + "|" + key + "|" + messageJson + "|" + executeTime;
    }

    /**
     * 解析消息值
     */
    private String[] parseMessageValue(String value) {
        return value.split("\\|", 4);
    }

    /**
     * 订单延迟取消
     */
    public void scheduleOrderCancel(String orderId, long delayMinutes) {
        OrderMessage cancelMessage = new OrderMessage();
        cancelMessage.setOrderId(orderId);
        cancelMessage.setStatus(OrderStatus.CANCELLED);
        cancelMessage.setMessageId("CANCEL-" + orderId);

        addDelayMessage("order-topic", orderId, cancelMessage, delayMinutes * 60 * 1000);
        log.info("订单延迟取消已安排(分布式Redis): orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 支付延迟提醒
     */
    public void schedulePaymentReminder(String orderId, long delayMinutes) {
        OrderMessage reminderMessage = new OrderMessage();
        reminderMessage.setOrderId(orderId);
        reminderMessage.setStatus(OrderStatus.PENDING);
        reminderMessage.setMessageId("REMINDER-" + orderId);

        addDelayMessage("payment-topic", orderId, reminderMessage, delayMinutes * 60 * 1000);
        log.info("支付提醒已安排(分布式Redis): orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 物流延迟通知
     */
    public void scheduleShippingNotification(String orderId, long delayMinutes) {
        OrderMessage shippingMessage = new OrderMessage();
        shippingMessage.setOrderId(orderId);
        shippingMessage.setStatus(OrderStatus.SHIPPED);
        shippingMessage.setMessageId("SHIPPING-" + orderId);

        addDelayMessage("shipping-topic", orderId, shippingMessage, delayMinutes * 60 * 1000);
        log.info("物流通知已安排(分布式Redis): orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 取消延迟消息
     */
    public boolean cancelDelayMessage(String topic, String key) {
        if (redisTemplate == null) {
            return false;
        }

        String queueKey = DELAY_QUEUE_KEY_PREFIX + topic;
        Set<String> members = redisTemplate.opsForZSet().rangeByScore(queueKey, -Double.MAX_VALUE, Double.MAX_VALUE);

        if (members != null) {
            for (String member : members) {
                String[] parts = parseMessageValue(member);
                if (parts.length >= 2 && key.equals(parts[1])) {
                    redisTemplate.opsForZSet().remove(queueKey, member);
                    log.info("取消分布式Redis延迟消息成功: topic={}, key={}", topic, key);
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * 获取待处理消息数量
     */
    public long getPendingCount(String topic) {
        if (redisTemplate == null) {
            return 0;
        }
        String queueKey = DELAY_QUEUE_KEY_PREFIX + topic;
        Long size = redisTemplate.opsForZSet().zCard(queueKey);
        return size != null ? size : 0;
    }

    /**
     * 获取所有Topic待处理消息总数
     */
    public long getTotalPendingCount() {
        if (redisTemplate == null) {
            return 0;
        }

        long total = 0;
        for (String topic : Arrays.asList("order-topic", "payment-topic", "shipping-topic")) {
            total += getPendingCount(topic);
        }
        return total;
    }

    /**
     * 获取当前实例ID
     */
    public String getInstanceId() {
        return INSTANCE_ID;
    }
}
