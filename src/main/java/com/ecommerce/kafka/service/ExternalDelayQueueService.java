package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import com.ecommerce.kafka.util.JsonUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.*;

/**
 * 外部延迟队列服务
 * 基于内存实现（可轻松替换为Redis）
 * 面试题11：延迟消息
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class ExternalDelayQueueService {

    private static final Logger log = LoggerFactory.getLogger(ExternalDelayQueueService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    
    private final ConcurrentHashMap<String, DelayMessage> delayMessageMap = new ConcurrentHashMap<>();
    private final DelayQueue<DelayMessage> delayQueue = new DelayQueue<>();

    /**
     * 延迟消息封装
     */
    static class DelayMessage implements Delayed {
        private final String messageId;
        private final String topic;
        private final String key;
        private final String messageJson;
        private final long executeTime;

        public DelayMessage(String messageId, String topic, String key, String messageJson, long executeTime) {
            this.messageId = messageId;
            this.topic = topic;
            this.key = key;
            this.messageJson = messageJson;
            this.executeTime = executeTime;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(executeTime - System.currentTimeMillis(), TimeUnit.MILLISECONDS);
        }

        @Override
        public int compareTo(Delayed o) {
            return Long.compare(this.executeTime, ((DelayMessage) o).executeTime);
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

        public String getMessageJson() {
            return messageJson;
        }

        public long getExecuteTime() {
            return executeTime;
        }
    }

    public ExternalDelayQueueService(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        
        // 启动消息处理线程
        startMessageProcessor();
    }

    /**
     * 添加延迟消息
     * 将消息存入延迟队列
     *
     * @param topic     目标Topic
     * @param key       消息Key
     * @param message   消息内容
     * @param delayMs   延迟毫秒数
     */
    public void addDelayMessage(String topic, String key, Object message, long delayMs) {
        
        String messageId = key + "-" + System.currentTimeMillis();
        long executeTime = System.currentTimeMillis() + delayMs;
        
        String messageJson = JsonUtils.toJson(message);
        
        DelayMessage delayMessage = new DelayMessage(messageId, topic, key, messageJson, executeTime);
        
        delayMessageMap.put(messageId, delayMessage);
        delayQueue.offer(delayMessage);
        
        log.info("添加延迟消息: topic={}, key={}, delay={}ms, executeTime={}, messageId={}", 
                topic, key, delayMs, executeTime, messageId);
    }

    /**
     * 订单延迟取消
     * 订单创建后delayMinutes分钟未支付，自动取消
     *
     * @param orderId      订单ID
     * @param delayMinutes 延迟分钟数
     */
    public void scheduleOrderCancel(String orderId, long delayMinutes) {
        
        OrderMessage cancelMessage = new OrderMessage();
        cancelMessage.setOrderId(orderId);
        cancelMessage.setStatus(OrderStatus.CANCELLED);
        cancelMessage.setMessageId("CANCEL-" + orderId);
        
        addDelayMessage("order-topic", orderId, cancelMessage, delayMinutes * 60 * 1000);
        
        log.info("订单延迟取消已安排: orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 订单延迟支付提醒
     *
     * @param orderId      订单ID
     * @param delayMinutes 延迟分钟数
     */
    public void schedulePaymentReminder(String orderId, long delayMinutes) {
        
        OrderMessage reminderMessage = new OrderMessage();
        reminderMessage.setOrderId(orderId);
        reminderMessage.setStatus(OrderStatus.PENDING);
        reminderMessage.setMessageId("REMINDER-" + orderId);
        
        addDelayMessage("payment-topic", orderId, reminderMessage, delayMinutes * 60 * 1000);
        
        log.info("支付提醒已安排: orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 物流延迟通知
     *
     * @param orderId      订单ID
     * @param delayMinutes 延迟分钟数
     */
    public void scheduleShippingNotification(String orderId, long delayMinutes) {
        
        OrderMessage shippingMessage = new OrderMessage();
        shippingMessage.setOrderId(orderId);
        shippingMessage.setStatus(OrderStatus.SHIPPED);
        shippingMessage.setMessageId("SHIPPING-" + orderId);
        
        addDelayMessage("shipping-topic", orderId, shippingMessage, delayMinutes * 60 * 1000);
        
        log.info("物流通知已安排: orderId={}, delayMinutes={}", orderId, delayMinutes);
    }

    /**
     * 启动消息处理线程
     */
    private void startMessageProcessor() {
        
        Thread processorThread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    DelayMessage message = delayQueue.poll(1, TimeUnit.SECONDS);
                    
                    if (message != null) {
                        processDelayMessage(message);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    log.error("处理延迟消息异常", e);
                }
            }
        });
        
        processorThread.setName("delay-message-processor");
        processorThread.setDaemon(true);
        processorThread.start();
        
        log.info("延迟消息处理器已启动");
    }

    /**
     * 处理到期的延迟消息
     */
    private void processDelayMessage(DelayMessage message) {
        
        try {
            kafkaTemplate.send(message.getTopic(), message.getKey(), message.getMessageJson()).get();
            
            delayMessageMap.remove(message.getMessageId());
            
            log.info("处理延迟消息成功: topic={}, key={}, messageId={}", 
                    message.getTopic(), message.getKey(), message.getMessageId());
            
        } catch (Exception e) {
            log.error("处理延迟消息失败: topic={}, key={}, error={}", 
                    message.getTopic(), message.getKey(), e.getMessage(), e);
            
            // 重新加入队列，稍后重试
            delayQueue.offer(message);
        }
    }

    /**
     * 定时扫描并处理到期的延迟消息
     * 作为poll的备份方案
     */
    @Scheduled(fixedDelay = 1000)
    public void scanAndProcessExpiredMessages() {
        long now = System.currentTimeMillis();
        
        for (Map.Entry<String, DelayMessage> entry : delayMessageMap.entrySet()) {
            DelayMessage message = entry.getValue();
            
            if (message.getExecuteTime() <= now) {
                processDelayMessage(message);
            }
        }
    }

    /**
     * 获取待处理消息数量
     */
    public int getPendingCount() {
        return delayMessageMap.size();
    }

    /**
     * 取消延迟消息
     *
     * @param messageId 消息ID
     * @return 是否取消成功
     */
    public boolean cancelDelayMessage(String messageId) {
        
        DelayMessage removed = delayMessageMap.remove(messageId);
        
        if (removed != null) {
            log.info("取消延迟消息成功: messageId={}", messageId);
            return true;
        }
        
        return false;
    }
}
