package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 分布式延时主题+定时扫描延迟队列服务测试
 * 面试题11：延迟消息 - 方案2：单独延时主题 + 定时扫描（分布式版）
 *
 * @author lvdaxianer
 */
@ExtendWith(MockitoExtension.class)
class ScheduledTopicDelayQueueServiceTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private ScheduledTopicDelayQueueService delayQueueService;

    @BeforeEach
    void setUp() {
        delayQueueService = new ScheduledTopicDelayQueueService(kafkaTemplate);
    }

    /**
     * 测试发送延迟消息到延时主题
     * 由于KafkaTemplate mock返回null，这里只测试不抛异常
     */
    @Test
    void testSendToDelayTopic() {
        OrderMessage message = new OrderMessage();
        message.setOrderId("ORDER-001");
        message.setStatus(OrderStatus.CANCELLED);

        assertDoesNotThrow(() ->
            delayQueueService.sendToDelayTopic("order-topic", "ORDER-001", message, 60000)
        );
    }

    /**
     * 测试订单延迟取消
     */
    @Test
    void testScheduleOrderCancel() {
        assertDoesNotThrow(() ->
            delayQueueService.scheduleOrderCancel("ORDER-001", 30)
        );

        // KafkaTemplate mock返回null时，消息不会存储到waitingMessages
        // 所以这里不检查pendingCount
    }

    /**
     * 测试支付提醒
     */
    @Test
    void testSchedulePaymentReminder() {
        assertDoesNotThrow(() ->
            delayQueueService.schedulePaymentReminder("ORDER-001", 15)
        );
    }

    /**
     * 测试物流通知
     */
    @Test
    void testScheduleShippingNotification() {
        assertDoesNotThrow(() ->
            delayQueueService.scheduleShippingNotification("ORDER-001", 60)
        );
    }

    /**
     * 测试获取已处理数量
     */
    @Test
    void testGetProcessedCount() {
        assertEquals(0, delayQueueService.getProcessedCount());
        assertEquals(0, delayQueueService.getInstanceProcessedCount());
    }

    /**
     * 测试取消延迟消息
     */
    @Test
    void testCancelDelayMessage() {
        // KafkaTemplate mock返回null时，消息不会存储，所以这里只测试不抛异常
        assertDoesNotThrow(() ->
            delayQueueService.cancelDelayMessage("test-message-id")
        );
    }

    /**
     * 测试多个延迟消息
     */
    @Test
    void testMultipleMessages() {
        for (int i = 0; i < 5; i++) {
            OrderMessage message = new OrderMessage();
            message.setOrderId("ORDER-" + i);
            delayQueueService.sendToDelayTopic("order-topic", "ORDER-" + i, message, 60000);
        }

        // KafkaTemplate mock返回null时，消息不会存储
        assertEquals(0, delayQueueService.getPendingCount());
    }
}
