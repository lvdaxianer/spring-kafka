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
 * 分布式时间轮延迟队列服务测试
 * 面试题11：延迟消息 - 方案1：时间轮算法（分布式版）
 *
 * @author lvdaxianer
 */
@ExtendWith(MockitoExtension.class)
class TimeWheelDelayQueueServiceTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private TimeWheelDelayQueueService timeWheelService;

    @BeforeEach
    void setUp() {
        timeWheelService = new TimeWheelDelayQueueService(kafkaTemplate, null);
    }

    /**
     * 测试添加延迟任务（无Redis环境）
     */
    @Test
    void testAddDelayTask() {
        OrderMessage message = new OrderMessage();
        message.setOrderId("ORDER-001");
        message.setStatus(OrderStatus.CANCELLED);

        assertDoesNotThrow(() ->
            timeWheelService.addDelayTask("order-topic", "ORDER-001", message, 60000)
        );
    }

    /**
     * 测试订单延迟取消
     */
    @Test
    void testScheduleOrderCancel() {
        assertDoesNotThrow(() ->
            timeWheelService.scheduleOrderCancel("ORDER-001", 30)
        );
    }

    /**
     * 测试支付提醒
     */
    @Test
    void testSchedulePaymentReminder() {
        assertDoesNotThrow(() ->
            timeWheelService.schedulePaymentReminder("ORDER-001", 15)
        );
    }

    /**
     * 测试获取待处理数量（无Redis环境）
     */
    @Test
    void testGetPendingCount() {
        long count = timeWheelService.getPendingCount();
        assertEquals(0, count);
    }

    /**
     * 测试取消任务（无Redis环境）
     */
    @Test
    void testCancelTask() {
        boolean result = timeWheelService.cancelTask("test-task-id");
        assertFalse(result);
    }
}
