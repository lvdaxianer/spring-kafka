package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.NotificationMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 通知服务测试
 * 面试题7：消息通知服务
 *
 * @author lvdaxianer
 */
class NotificationServiceTest {

    private NotificationService notificationService;

    @BeforeEach
    void setUp() {
        notificationService = new NotificationService();
    }

    /**
     * 测试发送短信通知
     */
    @Test
    void testSendNotification_SMS() {
        // 准备通知消息
        NotificationMessage message = createNotificationMessage(
                "USER-001", NotificationMessage.CHANNEL_SMS);

        // 执行测试
        boolean result = notificationService.sendNotification(message);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试发送邮件通知
     */
    @Test
    void testSendNotification_Email() {
        // 准备通知消息
        NotificationMessage message = createNotificationMessage(
                "USER-001", NotificationMessage.CHANNEL_EMAIL);

        // 执行测试
        boolean result = notificationService.sendNotification(message);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试发送推送通知
     */
    @Test
    void testSendNotification_Push() {
        // 准备通知消息
        NotificationMessage message = createNotificationMessage(
                "USER-001", NotificationMessage.CHANNEL_PUSH);

        // 执行测试
        boolean result = notificationService.sendNotification(message);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试重复发送通知（幂等性）
     */
    @Test
    void testSendNotification_Duplicate() {
        // 第一次发送
        NotificationMessage message1 = createNotificationMessage("USER-001", 
                NotificationMessage.CHANNEL_SMS, "MSG-001");
        notificationService.sendNotification(message1);

        // 重复发送
        NotificationMessage message2 = createNotificationMessage("USER-001", 
                NotificationMessage.CHANNEL_SMS, "MSG-001");
        boolean result = notificationService.sendNotification(message2);

        // 验证结果 - 应该被跳过
        assertTrue(result);
    }

    /**
     * 测试不支持的通知渠道
     */
    @Test
    void testSendNotification_UnsupportedChannel() {
        // 准备不支持渠道的通知消息
        NotificationMessage message = new NotificationMessage();
        message.setMessageId("MSG-001");
        message.setUserId("USER-001");
        message.setChannel("UNKNOWN");
        message.setNotificationType(NotificationMessage.TYPE_SMS);
        message.setStatus(NotificationMessage.STATUS_PENDING);

        // 执行测试
        boolean result = notificationService.sendNotification(message);

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试批量发送通知
     */
    @Test
    void testBatchSendNotification() {
        // 准备批量通知
        NotificationMessage[] messages = new NotificationMessage[]{
                createNotificationMessage("USER-001", NotificationMessage.CHANNEL_SMS),
                createNotificationMessage("USER-002", NotificationMessage.CHANNEL_EMAIL),
                createNotificationMessage("USER-003", NotificationMessage.CHANNEL_PUSH)
        };

        // 执行测试
        int successCount = notificationService.batchSendNotification(messages);

        // 验证结果
        assertEquals(3, successCount);
    }

    /**
     * 测试重试失败通知
     */
    @Test
    void testRetryFailedNotification() {
        // 发送通知
        NotificationMessage message = createNotificationMessage("USER-001", 
                NotificationMessage.CHANNEL_SMS);
        notificationService.sendNotification(message);

        // 重试发送
        boolean result = notificationService.retryFailedNotification(message);

        // 验证结果
        assertTrue(result);
    }

    // 辅助方法：创建通知消息
    private NotificationMessage createNotificationMessage(String userId, String channel) {
        return createNotificationMessage(userId, channel, "MSG-" + System.currentTimeMillis());
    }

    private NotificationMessage createNotificationMessage(String userId, String channel, String messageId) {
        NotificationMessage message = new NotificationMessage();
        message.setMessageId(messageId);
        message.setUserId(userId);
        message.setNotificationType(NotificationMessage.TYPE_SMS);
        message.setChannel(channel);
        message.setTitle("测试通知");
        message.setContent("这是一条测试通知");
        message.setTemplateCode("TEMPLATE-001");
        message.setStatus(NotificationMessage.STATUS_PENDING);
        message.setRetryCount(0);
        message.setVersion(1L);
        return message;
    }
}
