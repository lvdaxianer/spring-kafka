package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.OrderMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 消息重试服务
 * 实现面试题20：消息重试机制场景
 * 实现定时重试、指数退避等策略
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class MessageRetryService {

    private static final Logger log = LoggerFactory.getLogger(MessageRetryService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topic.order:ecommerce-order}")
    private String orderTopic;

    private final Map<String, RetryRecord> retryRecords = new ConcurrentHashMap<>();
    private final DelayQueue<RetryTask> retryQueue = new DelayQueue<>();
    private final ExecutorService executor = Executors.newFixedThreadPool(2);

    /**
     * 重试记录
     */
    static class RetryRecord {
        private String messageId;
        private String topic;
        private String key;
        private Object message;
        private int retryCount;
        private long nextRetryTime;
        private String errorMessage;

        public RetryRecord(String messageId, String topic, String key, 
                Object message, int retryCount, long nextRetryTime, String errorMessage) {
            this.messageId = messageId;
            this.topic = topic;
            this.key = key;
            this.message = message;
            this.retryCount = retryCount;
            this.nextRetryTime = nextRetryTime;
            this.errorMessage = errorMessage;
        }

        public String getMessageId() {
            return messageId;
        }

        public String getTopic() {
            return topic;
        }

        public String getKey() {
            return key;
        }

        public Object getMessage() {
            return message;
        }

        public int getRetryCount() {
            return retryCount;
        }

        public void setRetryCount(int retryCount) {
            this.retryCount = retryCount;
        }

        public long getNextRetryTime() {
            return nextRetryTime;
        }

        public void setNextRetryTime(long nextRetryTime) {
            this.nextRetryTime = nextRetryTime;
        }

        public String getErrorMessage() {
            return errorMessage;
        }

        public void setErrorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
        }
    }

    /**
     * 重试任务
     */
    static class RetryTask implements Delayed {
        private final RetryRecord record;
        private final long delay;

        public RetryTask(RetryRecord record, long delay) {
            this.record = record;
            this.delay = System.currentTimeMillis() + delay;
        }

        public RetryRecord getRecord() {
            return record;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(delay - System.currentTimeMillis(), TimeUnit.MILLISECONDS);
        }

        @Override
        public int compareTo(Delayed o) {
            return Long.compare(delay, ((RetryTask) o).delay);
        }
    }

    public MessageRetryService(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        
        // 启动重试消费线程
        startRetryConsumer();
    }

    /**
     * 添加重试任务
     *
     * @param topic     主题
     * @param key       消息key
     * @param message   消息内容
     * @param errorMsg  错误信息
     */
    public void addRetryTask(String topic, String key, Object message, String errorMsg) {
        
        String messageId = UUID.randomUUID().toString();
        
        // 计算重试间隔（指数退避）
        long delay = calculateBackoff(0);
        
        RetryRecord record = new RetryRecord(
                messageId, topic, key, message, 0, 
                System.currentTimeMillis() + delay, errorMsg
        );
        
        retryRecords.put(messageId, record);
        retryQueue.offer(new RetryTask(record, delay));
        
        log.info("添加重试任务: messageId={}, topic={}, delay={}ms", 
                messageId, topic, delay);
    }

    /**
     * 计算退避时间
     * 使用指数退避策略
     */
    private long calculateBackoff(int retryCount) {
        
        // 基础延迟：1秒
        long baseDelay = 1000;
        
        // 最大延迟：5分钟
        long maxDelay = 5 * 60 * 1000;
        
        // 指数退避：2^retryCount
        long delay = (long) (baseDelay * Math.pow(2, retryCount));
        
        // 添加随机抖动
        delay += (long) (Math.random() * baseDelay);
        
        // 限制最大延迟
        return Math.min(delay, maxDelay);
    }

    /**
     * 启动重试消费线程
     */
    private void startRetryConsumer() {
        
        executor.submit(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    // 只要队列非空，则取出任务进行处理，在线程没有打断的情况下 相当于一个死循环
                    RetryTask task = retryQueue.poll(1, TimeUnit.SECONDS);
                    
                    if (task != null) {
                        // 处理重试逻辑
                        processRetry(task.getRecord());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    log.error("重试处理异常", e);
                }
            }
        });
        
        log.info("消息重试服务已启动");
    }

    /**
     * 处理重试
     */
    private void processRetry(RetryRecord record) {
        
        log.info("执行重试: messageId={}, retryCount={}", 
                record.getMessageId(), record.getRetryCount());
        
        try {
            // 发送消息
            kafkaTemplate.send(record.getTopic(), record.getKey(), record.getMessage())
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            handleRetryFailure(record, ex);
                        } else {
                            handleRetrySuccess(record);
                        }
                    });
            
        } catch (Exception e) {
            handleRetryFailure(record, e);
        }
    }

    /**
     * 处理重试成功
     */
    private void handleRetrySuccess(RetryRecord record) {
        
        log.info("重试成功: messageId={}, retryCount={}", 
                record.getMessageId(), record.getRetryCount());
        
        // 移除重试记录
        retryRecords.remove(record.getMessageId());
    }

    /**
     * 处理重试失败
     */
    private void handleRetryFailure(RetryRecord record, Throwable ex) {
        
        int newRetryCount = record.getRetryCount() + 1;
        
        // 最大重试次数
        int maxRetryCount = 5;
        
        if (newRetryCount >= maxRetryCount) {
            log.error("重试次数超限，放弃重试: messageId={}, retryCount={}", 
                    record.getMessageId(), newRetryCount);
            
            // 可以发送到死信队列
            sendToDeadLetterQueue(record);
            
            // 移除重试记录
            retryRecords.remove(record.getMessageId());
            return;
        }
        
        // 计算下一次重试延迟
        long delay = calculateBackoff(newRetryCount);
        
        // 更新重试记录
        record.setRetryCount(newRetryCount);
        record.setNextRetryTime(System.currentTimeMillis() + delay);
        record.setErrorMessage(ex.getMessage());
        
        // 重新加入重试队列
        retryQueue.offer(new RetryTask(record, delay));
        
        log.warn("重试失败，计划下一次重试: messageId={}, retryCount={}, nextDelay={}ms", 
                record.getMessageId(), newRetryCount, delay);
    }

    /**
     * 发送到死信队列
     */
    private void sendToDeadLetterQueue(RetryRecord record) {
        
        log.error("发送到死信队列: messageId={}, topic={}", 
                record.getMessageId(), record.getTopic());
        
        // 实际实现应该发送到专门的死信队列主题
    }

    /**
     * 定时清理过期重试记录
     */
    @Scheduled(cron = "0 0 * * * ?")
    public void cleanupExpiredRecords() {
        
        long now = System.currentTimeMillis();
        
        retryRecords.entrySet().removeIf(entry -> 
                entry.getValue().getNextRetryTime() < now - 24 * 60 * 60 * 1000);
        
        log.info("清理过期重试记录完成，当前重试记录数: {}", retryRecords.size());
    }

    /**
     * 获取重试状态
     */
    public Map<String, Object> getRetryStatus() {
        
        Map<String, Object> status = new HashMap<>();
        
        status.put("totalRetryRecords", retryRecords.size());
        status.put("queueSize", retryQueue.size());
        
        return status;
    }

    /**
     * 手动重试
     */
    public void manualRetry(String messageId) {
        
        RetryRecord record = retryRecords.get(messageId);
        
        if (record != null) {
            retryQueue.offer(new RetryTask(record, 0));
            log.info("手动触发重试: messageId={}", messageId);
        } else {
            log.warn("重试记录不存在: messageId={}", messageId);
        }
    }
}
