package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.NotificationMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 通知服务
 * 实现面试题7：消息通知场景
 * 处理短信、邮件、推送等通知
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private static final int MAX_RETRY_COUNT = 3;

    private final Map<String, NotificationRecord> notificationStore = new ConcurrentHashMap<>();

    /**
     * 通知记录
     */
    static class NotificationRecord {
        private String messageId;
        private String userId;
        private String channel;
        private String status;
        private Integer retryCount;
        private String errorMessage;

        public NotificationRecord(String messageId, String userId, String channel) {
            this.messageId = messageId;
            this.userId = userId;
            this.channel = channel;
            this.status = NotificationMessage.STATUS_PENDING;
            this.retryCount = 0;
        }

        public String getMessageId() {
            return messageId;
        }

        public String getUserId() {
            return userId;
        }

        public String getChannel() {
            return channel;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(String status) {
            this.status = status;
        }

        public Integer getRetryCount() {
            return retryCount;
        }

        public void setRetryCount(Integer retryCount) {
            this.retryCount = retryCount;
        }

        public String getErrorMessage() {
            return errorMessage;
        }

        public void setErrorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
        }
    }

    /**
     * 发送通知
     * 支持多种渠道：短信、邮件、推送
     *
     * @param notificationMessage 通知消息
     * @return 发送结果
     */
    public boolean sendNotification(NotificationMessage notificationMessage) {
        
        String messageId = notificationMessage.getMessageId();
        String userId = notificationMessage.getUserId();
        String channel = notificationMessage.getChannel();
        
        log.info("发送通知: messageId={}, userId={}, channel={}, type={}", 
                messageId, userId, channel, notificationMessage.getNotificationType());

        // 检查是否已发送（幂等性）
        NotificationRecord existing = notificationStore.get(messageId);
        if (existing != null && NotificationMessage.STATUS_SENT.equals(existing.getStatus())) {
            log.warn("通知已发送，跳过: messageId={}", messageId);
            return true;
        }

        // 记录通知
        NotificationRecord record = new NotificationRecord(messageId, userId, channel);
        notificationStore.put(messageId, record);

        // 根据渠道发送
        boolean success;
        try {
            success = sendByChannel(notificationMessage);
            
            if (success) {
                record.setStatus(NotificationMessage.STATUS_SENT);
                log.info("通知发送成功: messageId={}, channel={}", messageId, channel);
            } else {
                record.setStatus(NotificationMessage.STATUS_FAILED);
                log.error("通知发送失败: messageId={}, channel={}", messageId, channel);
            }
            
        } catch (Exception e) {
            record.setStatus(NotificationMessage.STATUS_FAILED);
            record.setErrorMessage(e.getMessage());
            record.setRetryCount(record.getRetryCount() + 1);
            log.error("通知发送异常: messageId={}, error={}", messageId, e.getMessage(), e);
            success = false;
        }
        
        return success;
    }

    /**
     * 根据渠道发送通知
     */
    private boolean sendByChannel(NotificationMessage message) {
        
        String channel = message.getChannel();
        
        switch (channel) {
            case NotificationMessage.CHANNEL_SMS:
                return sendSms(message);
            case NotificationMessage.CHANNEL_EMAIL:
                return sendEmail(message);
            case NotificationMessage.CHANNEL_PUSH:
                return sendPush(message);
            default:
                log.error("不支持的通知渠道: {}", channel);
                return false;
        }
    }

    /**
     * 发送短信
     */
    private boolean sendSms(NotificationMessage message) {
        log.info("发送短信: userId={}, content={}", 
                message.getUserId(), message.getContent());
        // 实际调用短信网关
        return true;
    }

    /**
     * 发送邮件
     */
    private boolean sendEmail(NotificationMessage message) {
        log.info("发送邮件: userId={}, title={}", 
                message.getUserId(), message.getTitle());
        // 实际调用邮件服务
        return true;
    }

    /**
     * 发送推送
     */
    private boolean sendPush(NotificationMessage message) {
        log.info("发送推送: userId={}, title={}", 
                message.getUserId(), message.getTitle());
        // 实际调用推送服务
        return true;
    }

    /**
     * 处理失败通知的重试
     */
    public boolean retryFailedNotification(NotificationMessage message) {
        
        String messageId = message.getMessageId();
        NotificationRecord record = notificationStore.get(messageId);
        
        if (record == null) {
            log.warn("通知记录不存在: messageId={}", messageId);
            return false;
        }

        // 检查重试次数
        if (record.getRetryCount() >= MAX_RETRY_COUNT) {
            log.error("通知重试次数超限: messageId={}, retryCount={}", 
                    messageId, record.getRetryCount());
            return false;
        }

        // 重试发送
        log.info("重试发送通知: messageId={}, retryCount={}", 
                messageId, record.getRetryCount() + 1);
        
        boolean success = sendNotification(message);
        
        if (!success) {
            record.setRetryCount(record.getRetryCount() + 1);
        }
        
        return success;
    }

    /**
     * 批量发送通知
     */
    public int batchSendNotification(NotificationMessage[] messages) {
        
        log.info("批量发送通知: count={}", messages.length);
        
        int successCount = 0;
        
        for (NotificationMessage message : messages) {
            if (sendNotification(message)) {
                successCount++;
            }
        }
        
        log.info("批量发送完成: successCount={}/{}", successCount, messages.length);
        
        return successCount;
    }
}
