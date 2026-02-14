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
 * 消息重试服务测试
 * 面试题20：消息重试机制
 *
 * @author lvdaxianer
 */
@ExtendWith(MockitoExtension.class)
class MessageRetryServiceTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private MessageRetryService retryService;

    @BeforeEach
    void setUp() {
        retryService = new MessageRetryService(kafkaTemplate);
    }

    /**
     * 测试添加重试任务
     */
    @Test
    void testAddRetryTask() {
        // 准备测试数据
        OrderMessage message = new OrderMessage();
        message.setOrderId("ORDER-001");
        message.setStatus(OrderStatus.PENDING);

        // 执行测试 - 不抛异常
        assertDoesNotThrow(() -> 
            retryService.addRetryTask("order-topic", "ORDER-001", message, "Test error")
        );
    }

    /**
     * 测试获取重试状态
     */
    @Test
    void testGetRetryStatus() {
        // 添加重试任务
        OrderMessage message = new OrderMessage();
        message.setOrderId("ORDER-001");
        retryService.addRetryTask("order-topic", "ORDER-001", message, "Test error");

        // 获取重试状态
        var status = retryService.getRetryStatus();

        // 验证结果
        assertNotNull(status);
        assertTrue(status.containsKey("totalRetryRecords"));
    }

    /**
     * 测试手动重试
     */
    @Test
    void testManualRetry() {
        // 添加重试任务
        OrderMessage message = new OrderMessage();
        message.setOrderId("ORDER-001");
        retryService.addRetryTask("order-topic", "ORDER-001", message, "Test error");

        // 手动触发重试 - 不抛异常
        assertDoesNotThrow(() -> 
            retryService.manualRetry("MSG-001")
        );
    }

    /**
     * 测试手动重试 - 不存在的记录
     */
    @Test
    void testManualRetry_NotFound() {
        // 尝试重试不存在的记录 - 不抛异常
        assertDoesNotThrow(() -> 
            retryService.manualRetry("NON-EXISTENT")
        );
    }
}
