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
 * 外部延迟队列服务测试（Redis实现）
 * 面试题11：延迟消息 - 方案3：外部延迟队列
 *
 * @author lvdaxianer
 */
@ExtendWith(MockitoExtension.class)
class ExternalDelayQueueServiceTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private ExternalDelayQueueService delayQueueService;

    @BeforeEach
    void setUp() {
        delayQueueService = new ExternalDelayQueueService(kafkaTemplate, null);
    }

    /**
     * 测试添加延迟消息（无Redis环境）
     */
    @Test
    void testAddDelayMessage() {
        OrderMessage message = new OrderMessage();
        message.setOrderId("ORDER-001");
        message.setStatus(OrderStatus.CANCELLED);

        assertDoesNotThrow(() ->
            delayQueueService.addDelayMessage("order-topic", "ORDER-001", message, 60000)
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
     * 测试获取待处理消息数量（无Redis环境）
     */
    @Test
    void testGetPendingCount() {
        long count = delayQueueService.getPendingCount("order-topic");
        assertEquals(0, count);
    }

    /**
     * 测试取消延迟消息（无Redis环境）
     */
    @Test
    void testCancelDelayMessage() {
        boolean result = delayQueueService.cancelDelayMessage("order-topic", "ORDER-001");
        assertFalse(result);
    }
}
