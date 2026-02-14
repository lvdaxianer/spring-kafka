package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 本地消息表事务服务
 * 面试题补充：本地消息表方案实现分布式事务
 *
 * 本地消息表原理：
 * ┌─────────────────────────────────────────────────────────────────┐
 * │                    本地消息表方案                                  │
 │                                                                 │
 │   业务操作                                                      │
 │   ┌─────────────┐    ┌──────────────────┐    ┌─────────────┐   │
 │   │ 本地事务    │───>│ 写入本地消息表    │───>│ 发送MQ消息  │   │
 │   │ (业务操作)  │    │ (记录消息)        │    │ (可重试)    │   │
 │   └─────────────┘    └──────────────────┘    └─────────────┘   │
 │         │                     │                     │           │
 │         │                     │                     │           │
 │         ▼                     ▼                     ▼           │
 │   ┌─────────────┐    ┌──────────────────┐    ┌─────────────┐   │
 │   │ 提交/回滚   │    │ 状态:PENDING     │    │ 确认/重试   │   │
 │   └─────────────┘    └──────────────────┘    └─────────────┘   │
 │                                                                 │
 │   消息消费者                                                    │
 │   ┌─────────────┐    ┌──────────────────┐    ┌─────────────┐   │
 │   │ 消费消息   │───>│ 执行业务逻辑      │───>│ 更新消息状态 │   │
 │   └─────────────┘    └──────────────────┘    └─────────────┘   │
 └─────────────────────────────────────────────────────────────────┘
 *
 * 优点：
 * - 不依赖外部事务协调服务
 * - 实现简单，可靠性高
 * - 业务和消息都在本地数据库
 *
 * 缺点：
 * - 需要创建消息表
 * - 消息发送和业务耦合
 * - 有延迟（需要轮询发送）
 *
 * 适用场景：
 * - Kafka不支持事务消息（相比RocketMQ）
 * - 对消息可靠性要求高的场景
 * - 需要跨系统事务一致性
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class LocalMessageTableService {

    private static final Logger log = LoggerFactory.getLogger(LocalMessageTableService.class);

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topic.order:ecommerce-order}")
    private String orderTopic;

    @Value("${app.kafka.topic.payment:ecommerce-payment}")
    private String paymentTopic;

    @Value("${app.kafka.topic.inventory:ecommerce-inventory}")
    private String inventoryTopic;

    /**
     * 本地消息表（实际应存储在数据库）
     * 状态：PENDING-待发送, SENT-已发送, CONFIRMED-已确认, FAILED-失败
     */
    private final ConcurrentHashMap<String, LocalMessage> messageTable = new ConcurrentHashMap<>();

    /**
     * 消息状态枚举
     */
    public enum MessageStatus {
        PENDING,    // 待发送
        SENT,       // 已发送
        CONFIRMED,  // 已确认（消费者确认）
        FAILED,     // 发送失败
        CANCELLED   // 已取消
    }

    /**
     * 本地消息实体
     */
    public static class LocalMessage {
        private final String messageId;
        private final String topic;
        private final String key;
        private final String payload;
        private final String bizType;
        private MessageStatus status;
        private final LocalDateTime createTime;
        private LocalDateTime updateTime;
        private int retryCount;

        public LocalMessage(String messageId, String topic, String key, 
                          String payload, String bizType) {
            this.messageId = messageId;
            this.topic = topic;
            this.key = key;
            this.payload = payload;
            this.bizType = bizType;
            this.status = MessageStatus.PENDING;
            this.createTime = LocalDateTime.now();
            this.updateTime = LocalDateTime.now();
            this.retryCount = 0;
        }

        public String getMessageId() { return messageId; }
        public String getTopic() { return topic; }
        public String getKey() { return key; }
        public String getPayload() { return payload; }
        public MessageStatus getStatus() { return status; }
        public LocalDateTime getCreateTime() { return createTime; }
        public LocalDateTime getUpdateTime() { return updateTime; }
        public int getRetryCount() { return retryCount; }
        public String getBizType() { return bizType; }

        public void setStatus(MessageStatus status) {
            this.status = status;
        }

        public void setUpdateTime(LocalDateTime updateTime) {
            this.updateTime = updateTime;
        }

        public void incrementRetryCount() {
            this.retryCount++;
        }
    }

    /**
     * 发送带本地消息表的事务消息
     * 1. 执行业务操作
     * 2. 写入本地消息表
     * 3. 在同一事务中完成
     *
     * @param orderMessage 订单消息
     * @param bizType     业务类型
     * @return 消息ID
     */
    @Transactional(rollbackFor = Exception.class)
    public String sendMessageWithLocalTable(OrderMessage orderMessage, String bizType) {
        String messageId = generateMessageId(bizType, orderMessage.getOrderId());

        log.info("开始本地消息表事务: messageId={}, bizType={}, orderId={}", 
                messageId, bizType, orderMessage.getOrderId());

        try {
            // 1. 执行业务逻辑（订单创建）
            processBusiness(orderMessage);

            // 2. 写入本地消息表
            String payload = convertToJson(orderMessage);
            LocalMessage message = new LocalMessage(messageId, orderTopic, 
                    orderMessage.getOrderId(), payload, bizType);
            messageTable.put(messageId, message);

            // 3. 发送消息到Kafka（在事务外发送，但消息表记录为PENDING）
            sendToKafka(message);

            log.info("本地消息表事务完成: messageId={}, orderId={}", 
                    messageId, orderMessage.getOrderId());

            return messageId;

        } catch (Exception e) {
            log.error("本地消息表事务失败: messageId={}, error={}", messageId, e.getMessage());
            throw new RuntimeException("本地消息表事务失败", e);
        }
    }

    /**
     * 处理业务逻辑
     */
    private void processBusiness(OrderMessage orderMessage) {
        // 模拟业务处理
        log.info("执行业务逻辑: orderId={}", orderMessage.getOrderId());
    }

    /**
     * 发送消息到Kafka
     */
    private void sendToKafka(LocalMessage message) {
        try {
            kafkaTemplate.send(message.getTopic(), message.getKey(), message.getPayload()).get();
            message.setStatus(MessageStatus.SENT);
            log.info("消息已发送到Kafka: messageId={}, topic={}", 
                    message.getMessageId(), message.getTopic());
        } catch (Exception e) {
            message.setStatus(MessageStatus.FAILED);
            log.error("消息发送到Kafka失败: messageId={}, error={}", 
                    message.getMessageId(), e.getMessage());
        }
    }

    /**
     * 定时扫描并重发失败的消息
     * 每分钟执行一次
     */
    public void scanAndResendFailedMessages() {
        log.info("开始扫描失败消息...");

        for (Map.Entry<String, LocalMessage> entry : messageTable.entrySet()) {
            LocalMessage message = entry.getValue();

            if (message.getStatus() == MessageStatus.FAILED 
                    && message.getRetryCount() < 3) {
                try {
                    kafkaTemplate.send(message.getTopic(), message.getKey(), message.getPayload()).get();
                    message.setStatus(MessageStatus.SENT);
                    message.incrementRetryCount();
                    log.info("消息重发成功: messageId={}, retryCount={}", 
                            message.getMessageId(), message.getRetryCount());
                } catch (Exception e) {
                    message.incrementRetryCount();
                    log.error("消息重发失败: messageId={}, retryCount={}, error={}", 
                            message.getMessageId(), message.getRetryCount(), e.getMessage());
                }
            }
        }
    }

    /**
     * 确认消息（消费者调用）
     */
    public boolean confirmMessage(String messageId) {
        LocalMessage message = messageTable.get(messageId);
        if (message != null) {
            message.setStatus(MessageStatus.CONFIRMED);
            message.setUpdateTime(LocalDateTime.now());
            log.info("消息已确认: messageId={}", messageId);
            return true;
        }
        return false;
    }

    /**
     * 取消消息
     */
    public boolean cancelMessage(String messageId) {
        LocalMessage message = messageTable.get(messageId);
        if (message != null && message.getStatus() == MessageStatus.PENDING) {
            message.setStatus(MessageStatus.CANCELLED);
            message.setUpdateTime(LocalDateTime.now());
            log.info("消息已取消: messageId={}", messageId);
            return true;
        }
        return false;
    }

    /**
     * 获取消息状态
     */
    public MessageStatus getMessageStatus(String messageId) {
        LocalMessage message = messageTable.get(messageId);
        return message != null ? message.getStatus() : null;
    }

    /**
     * 获取待处理消息数量
     */
    public long getPendingCount() {
        return messageTable.values().stream()
                .filter(m -> m.getStatus() == MessageStatus.PENDING)
                .count();
    }

    /**
     * 生成消息ID
     */
    private String generateMessageId(String bizType, String bizId) {
        return bizType + "-" + bizId + "-" + System.currentTimeMillis();
    }

    /**
     * 转换为JSON（实际应使用Jackson等工具）
     */
    private String convertToJson(OrderMessage message) {
        return "{\"orderId\":\"" + message.getOrderId() + "\",\"status\":\"" 
                + message.getStatus() + "\",\"messageId\":\"" + message.getMessageId() + "\"}";
    }

    /**
     * 订单创建+库存扣减+支付处理（本地消息表方案）
     *
     * @param orderMessage     订单消息
     * @param inventoryMessage 库存消息
     * @param paymentMessage   支付消息
     * @return 消息组ID
     */
    @Transactional(rollbackFor = Exception.class)
    public String sendMultiMessageWithLocalTable(OrderMessage orderMessage,
            com.ecommerce.kafka.model.InventoryMessage inventoryMessage,
            com.ecommerce.kafka.model.PaymentMessage paymentMessage) {

        String groupId = "GROUP-" + orderMessage.getOrderId();

        try {
            // 1. 订单消息
            String orderMsgId = generateMessageId("ORDER", orderMessage.getOrderId());
            LocalMessage orderMsg = new LocalMessage(orderMsgId, orderTopic, 
                    orderMessage.getOrderId(), convertToJson(orderMessage), "ORDER");
            messageTable.put(orderMsgId, orderMsg);
            sendToKafka(orderMsg);

            // 2. 库存消息
            String inventoryMsgId = generateMessageId("INVENTORY", inventoryMessage.getProductId());
            LocalMessage inventoryMsg = new LocalMessage(inventoryMsgId, inventoryTopic,
                    inventoryMessage.getProductId(), "{\"productId\":\"" + inventoryMessage.getProductId() + "\"}", "INVENTORY");
            messageTable.put(inventoryMsgId, inventoryMsg);
            sendToKafka(inventoryMsg);

            // 3. 支付消息
            String paymentMsgId = generateMessageId("PAYMENT", paymentMessage.getOrderId());
            LocalMessage paymentMsg = new LocalMessage(paymentMsgId, paymentTopic,
                    paymentMessage.getOrderId(), "{\"orderId\":\"" + paymentMessage.getOrderId() + "\"}", "PAYMENT");
            messageTable.put(paymentMsgId, paymentMsg);
            sendToKafka(paymentMsg);

            log.info("多消息本地表事务完成: groupId={}, orderId={}", groupId, orderMessage.getOrderId());

            return groupId;

        } catch (Exception e) {
            log.error("多消息本地表事务失败: orderId={}, error={}", orderMessage.getOrderId(), e.getMessage());
            throw new RuntimeException("多消息本地表事务失败", e);
        }
    }
}
