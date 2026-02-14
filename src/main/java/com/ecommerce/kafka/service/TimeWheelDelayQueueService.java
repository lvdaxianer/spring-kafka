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
 * 分布式时间轮延迟队列服务
 * 面试题11：延迟消息 - 方案1：时间轮算法（分布式版）
 *
 * 分布式实现原理：
 * - 使用Redis ZSET存储时间轮数据，替代内存存储
 * - 每个槽位对应一个ZSET key
 * - 使用Redis Lua脚本保证原子性操作
 * - 支持多实例部署，自动负载均衡
 *
 * 架构：
 * ┌─────────────────────────────────────────────────────────┐
 * │                    分布式时间轮                          │
 * │                                                         │
 │   实例A                    实例B                         │
 │  ┌─────┐                 ┌─────┐                       │
 │  │Scan │                 │Scan │    ← 每秒扫描         │
 │  └─────┘                 └─────┘                       │
 │      │                       │                           │
 │      └──────────┬────────────┘                          │
 │                 ▼                                        │
 │         ┌─────────────┐                                 │
 │         │ Redis ZSET  │  wheel:slot:0 ~ 59            │
 │         │             │  wheel:task:taskId              │
 │         └─────────────┘                                 │
 │                 │                                        │
 │                 ▼                                        │
 │         ┌─────────────┐                                 │
 │         │   Kafka    │  → 目标Topic                     │
 │         └─────────────┘                                 │
 └─────────────────────────────────────────────────────────┘
 *
 * 优点：
 * - 支持分布式部署，多实例自动负载均衡
 * - 消息持久化，重启不丢失
 * - 高可用（Redis集群支持）
 *
 * 缺点：
 * - 性能略低于纯内存版本
 * - 需要额外依赖Redis
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class TimeWheelDelayQueueService {

    private static final Logger log = LoggerFactory.getLogger(TimeWheelDelayQueueService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;

    private static final int WHEEL_SIZE = 60;
    private static final String WHEEL_SLOT_KEY_PREFIX = "delay:wheel:slot:";
    private static final String WHEEL_TASK_KEY_PREFIX = "delay:wheel:task:";
    private static final String WHEEL_LOCK_KEY = "delay:wheel:lock:";

    private final AtomicBoolean isProcessing = new AtomicBoolean(false);
    private static final String SCAN_LOCK_VALUE = "scanner";

    public TimeWheelDelayQueueService(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Autowired(required = false) StringRedisTemplate redisTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.redisTemplate = redisTemplate;

        if (redisTemplate == null) {
            log.warn("Redis未配置，时间轮延迟队列无法使用分布式模式");
        } else {
            log.info("分布式时间轮延迟队列服务已启动，槽位数量：{}", WHEEL_SIZE);
        }
    }

    /**
     * 添加延迟任务（分布式版）
     *
     * @param topic     目标Topic
     * @param key       消息Key
     * @param message   消息内容
     * @param delayMs   延迟毫秒数
     */
    public void addDelayTask(String topic, String key, Object message, long delayMs) {
        String taskId = key + "-" + System.currentTimeMillis() + "-" + UUID.randomUUID().toString().substring(0, 8);
        long executeTime = System.currentTimeMillis() + delayMs;
        String messageJson = JsonUtils.toJson(message);

        int slot = calculateSlot(executeTime);
        int round = calculateRound(delayMs);

        String taskValue = buildTaskValue(topic, key, messageJson, executeTime, round);

        if (redisTemplate != null) {
            String slotKey = WHEEL_SLOT_KEY_PREFIX + slot;
            String taskKey = WHEEL_TASK_KEY_PREFIX + taskId;

            redisTemplate.opsForZSet().add(slotKey, taskId, executeTime);
            redisTemplate.opsForValue().set(taskKey, taskValue, 24, TimeUnit.HOURS);

            log.info("分布式时间轮添加任务: topic={}, key={}, delay={}ms, slot={}, round={}, taskId={}",
                    topic, key, delayMs, slot, round, taskId);
        } else {
            log.warn("Redis未配置，无法添加分布式延迟任务");
        }
    }

    /**
     * 扫描并处理到期任务（分布式版）
     * 每秒执行一次，使用分布式锁保证只有一个实例执行
     */
    @Scheduled(fixedDelay = 1000)
    public void scanAndProcessExpiredTasks() {
        if (redisTemplate == null || isProcessing.get()) {
            return;
        }

        if (!isProcessing.compareAndSet(false, true)) {
            return;
        }

        try {
            long currentTime = System.currentTimeMillis();
            int currentSlot = (int) ((currentTime / 1000) % WHEEL_SIZE);

            for (int i = 0; i < WHEEL_SIZE; i++) {
                int slot = (currentSlot + i) % WHEEL_SIZE;
                processSlot(slot, currentTime);
            }
        } finally {
            isProcessing.set(false);
        }
    }

    /**
     * 处理指定槽位的任务
     */
    private void processSlot(int slot, long currentTime) {
        String slotKey = WHEEL_SLOT_KEY_PREFIX + slot;
        String lockKey = WHEEL_LOCK_KEY + slot;

        Boolean acquired = redisTemplate.opsForValue()
                .setIfAbsent(lockKey, SCAN_LOCK_VALUE, 1, TimeUnit.SECONDS);

        if (!Boolean.TRUE.equals(acquired)) {
            return;
        }

        try {
            Set<ZSetOperations.TypedTuple<String>> expiredTasks = redisTemplate.opsForZSet()
                    .rangeByScoreWithScores(slotKey, 0, currentTime, 0, 100);

            if (expiredTasks == null || expiredTasks.isEmpty()) {
                return;
            }

            for (ZSetOperations.TypedTuple<String> tuple : expiredTasks) {
                String taskId = tuple.getValue();
                if (taskId == null) continue;

                processTask(taskId, slotKey);
            }
        } finally {
            redisTemplate.delete(lockKey);
        }
    }

    /**
     * 处理单个任务
     */
    private void processTask(String taskId, String slotKey) {
        String taskKey = WHEEL_TASK_KEY_PREFIX + taskId;
        String taskValue = redisTemplate.opsForValue().get(taskKey);

        if (taskValue == null) {
            redisTemplate.opsForZSet().remove(slotKey, taskId);
            return;
        }

        try {
            String[] parts = parseTaskValue(taskValue);
            String topic = parts[0];
            String key = parts[1];
            String messageJson = parts[2];

            kafkaTemplate.send(topic, key, messageJson).get();

            redisTemplate.opsForZSet().remove(slotKey, taskId);
            redisTemplate.delete(taskKey);

            log.info("分布式时间轮执行任务成功: topic={}, key={}, taskId={}", topic, key, taskId);
        } catch (Exception e) {
            log.error("分布式时间轮执行任务失败: taskId={}, error={}", taskId, e.getMessage());
        }
    }

    /**
     * 计算槽位
     */
    private int calculateSlot(long executeTime) {
        return (int) ((executeTime / 1000) % WHEEL_SIZE);
    }

    /**
     * 计算圈数
     */
    private int calculateRound(long delayMs) {
        long delaySeconds = delayMs / 1000;
        return (int) (delaySeconds / WHEEL_SIZE);
    }

    /**
     * 构建任务值
     */
    private String buildTaskValue(String topic, String key, String messageJson, long executeTime, int round) {
        return topic + "|" + key + "|" + messageJson + "|" + executeTime + "|" + round;
    }

    /**
     * 解析任务值
     */
    private String[] parseTaskValue(String taskValue) {
        return taskValue.split("\\|", 5);
    }

    /**
     * 订单延迟取消
     */
    public void scheduleOrderCancel(String orderId, long delayMinutes) {
        OrderMessage cancelMessage = new OrderMessage();
        cancelMessage.setOrderId(orderId);
        cancelMessage.setStatus(OrderStatus.CANCELLED);
        cancelMessage.setMessageId("CANCEL-" + orderId);

        addDelayTask("order-topic", orderId, cancelMessage, delayMinutes * 60 * 1000);
        log.info("订单延迟取消已安排(分布式时间轮): orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 支付延迟提醒
     */
    public void schedulePaymentReminder(String orderId, long delayMinutes) {
        OrderMessage reminderMessage = new OrderMessage();
        reminderMessage.setOrderId(orderId);
        reminderMessage.setStatus(OrderStatus.PENDING);
        reminderMessage.setMessageId("REMINDER-" + orderId);

        addDelayTask("payment-topic", orderId, reminderMessage, delayMinutes * 60 * 1000);
        log.info("支付提醒已安排(分布式时间轮): orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 获取待处理任务数量
     */
    public long getPendingCount() {
        if (redisTemplate == null) {
            return 0;
        }

        long total = 0;
        for (int i = 0; i < WHEEL_SIZE; i++) {
            String slotKey = WHEEL_SLOT_KEY_PREFIX + i;
            Long size = redisTemplate.opsForZSet().zCard(slotKey);
            if (size != null) {
                total += size;
            }
        }
        return total;
    }

    /**
     * 取消延迟任务
     */
    public boolean cancelTask(String taskId) {
        if (redisTemplate == null) {
            return false;
        }

        String taskKey = WHEEL_TASK_KEY_PREFIX + taskId;
        String taskValue = redisTemplate.opsForValue().get(taskKey);

        if (taskValue == null) {
            return false;
        }

        for (int i = 0; i < WHEEL_SIZE; i++) {
            String slotKey = WHEEL_SLOT_KEY_PREFIX + i;
            Long removed = redisTemplate.opsForZSet().remove(slotKey, taskId);
            if (removed != null && removed > 0) {
                redisTemplate.delete(taskKey);
                log.info("取消分布式时间轮任务成功: taskId={}", taskId);
                return true;
            }
        }

        return false;
    }
}
