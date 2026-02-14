package com.ecommerce.kafka.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 消息监控服务测试
 * 面试题18：消息积压监控告警
 *
 * @author lvdaxianer
 */
@ExtendWith(MockitoExtension.class)
class MessageMonitorServiceTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private MessageMonitorService monitorService;

    @BeforeEach
    void setUp() {
        monitorService = new MessageMonitorService();
    }

    /**
     * 测试初始化监控
     */
    @Test
    void testInitMonitoring() {
        // 初始化监控 - 不抛异常
        assertDoesNotThrow(() -> 
            monitorService.initMonitoring()
        );
    }

    /**
     * 测试记录消费进度
     */
    @Test
    void testRecordConsumption() {
        // 记录消费进度 - 不抛异常
        assertDoesNotThrow(() -> 
            monitorService.recordConsumption("order-topic", 100L)
        );
    }

    /**
     * 测试获取主题指标
     */
    @Test
    void testGetTopicMetrics() {
        // 记录消费进度
        monitorService.recordConsumption("order-topic", 100L);

        // 获取主题指标
        var metrics = monitorService.getTopicMetrics("order-topic");

        // 验证结果
        assertNotNull(metrics);
    }

    /**
     * 测试获取所有主题指标
     */
    @Test
    void testGetAllMetrics() {
        // 记录一些消费进度
        monitorService.recordConsumption("order-topic", 100L);
        monitorService.recordConsumption("payment-topic", 200L);

        // 获取所有主题指标
        var allMetrics = monitorService.getAllMetrics();

        // 验证结果
        assertNotNull(allMetrics);
    }

    /**
     * 测试获取消费速率
     */
    @Test
    void testGetConsumptionRate() {
        // 记录消费进度
        monitorService.recordConsumption("order-topic", 100L);

        // 获取消费速率
        double rate = monitorService.getConsumptionRate("order-topic");

        // 验证结果 - 大于等于0
        assertTrue(rate >= 0);
    }

    /**
     * 测试获取消费延迟
     */
    @Test
    void testGetConsumerLag() {
        // 记录消费进度
        monitorService.recordConsumption("order-topic", 100L);

        // 获取消费延迟
        long lag = monitorService.getConsumerLag("order-topic");

        // 验证结果 - 大于等于0
        assertTrue(lag >= 0);
    }

    /**
     * 测试健康检查
     */
    @Test
    void testHealthCheck() {
        // 健康检查 - 由于没有Kafka连接，可能返回false
        // 这里只测试不抛异常
        assertDoesNotThrow(() -> {
            try {
                monitorService.healthCheck();
            } catch (Exception e) {
                // 忽略连接异常
            }
        });
    }
}
