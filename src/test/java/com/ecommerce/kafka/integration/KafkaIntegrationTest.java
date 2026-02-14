package com.ecommerce.kafka.integration;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import com.ecommerce.kafka.producer.OrderMessageProducer;
import com.ecommerce.kafka.service.OrderService;
import com.ecommerce.kafka.util.IdempotentManager;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 集成测试
 * <p>
 * 使用EmbeddedKafka进行集成测试，测试完整的生产者-消费者流程
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@SpringBootTest
@EmbeddedKafka(partitions = 3, brokerProperties = {
        "listeners=PLAINTEXT://localhost:9092",
        "port=9092"
})
@DirtiesContext
@DisplayName("Kafka集成测试")
class KafkaIntegrationTest {

    @Autowired
    private OrderMessageProducer producer;

    @Autowired
    private OrderService orderService;

    @Autowired
    private IdempotentManager idempotentManager;

    @BeforeEach
    void setUp() {
        // 清空数据
        if (orderService instanceof com.ecommerce.kafka.service.OrderServiceImpl impl) {
            impl.clear();
        }
    }

    @Test
    @DisplayName("发送订单消息-同步")
    void testSendSync() {
        OrderMessage order = createTestOrder("ORDER-001");
        
        var result = producer.sendSync(order);
        
        assertNotNull(result);
        assertNotNull(result.getRecordMetadata());
        assertTrue(result.getRecordMetadata().partition() >= 0);
    }

    @Test
    @DisplayName("发送订单消息-异步")
    void testSendAsync() throws Exception {
        OrderMessage order = createTestOrder("ORDER-002");
        
        var future = producer.sendAsync(order);
        var result = future.get(10, TimeUnit.SECONDS);
        
        assertNotNull(result);
        assertNotNull(result.getRecordMetadata());
    }

    @Test
    @DisplayName("发送订单消息-带回调")
    void testSendWithCallback() throws Exception {
        OrderMessage order = createTestOrder("ORDER-003");
        
        var latch = new java.util.concurrent.CountDownLatch(1);
        final boolean[] success = {false};
        
        producer.sendWithCallback(order, new OrderMessageProducer.SendMessageCallback() {
            @Override
            public void onSuccess(OrderMessage orderMessage, 
                    org.springframework.kafka.support.SendResult<String, OrderMessage> result) {
                success[0] = true;
                latch.countDown();
            }
            
            @Override
            public void onFailure(OrderMessage orderMessage, Throwable exception) {
                latch.countDown();
            }
        });
        
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertTrue(success[0]);
    }

    @Test
    @DisplayName("发送到指定分区")
    void testSendToPartition() {
        OrderMessage order = createTestOrder("ORDER-004");
        
        var result = producer.sendToPartition(order, 0);
        
        assertNotNull(result);
        assertEquals(0, result.getRecordMetadata().partition());
    }

    @Test
    @DisplayName("发送多个消息到同一分区（保证顺序）")
    void testSendMultipleToSamePartition() {
        String orderId = "ORDER-SEQ";
        
        // 创建版本1的消息
        OrderMessage order1 = createTestOrder(orderId);
        order1.setVersion(1);
        order1.generateMessageId();
        producer.sendSync(order1);
        
        // 创建版本2的消息（使用相同的orderId，会被发送到同一分区）
        OrderMessage order2 = createTestOrder(orderId);
        order2.setVersion(2);
        order2.setStatus(OrderStatus.PAID);
        order2.generateMessageId();
        var result2 = producer.sendSync(order2);
        
        // 创建版本3的消息
        OrderMessage order3 = createTestOrder(orderId);
        order3.setVersion(3);
        order3.setStatus(OrderStatus.SHIPPED);
        order3.generateMessageId();
        var result3 = producer.sendSync(order3);
        
        // 验证相同orderId的消息被发送到同一分区
        assertEquals(result2.getRecordMetadata().partition(), result3.getRecordMetadata().partition());
    }

    @Test
    @DisplayName("消息幂等性-重复消息被过滤")
    void testIdempotency_DuplicateMessageFiltered() {
        OrderMessage order = createTestOrder("ORDER-DUP");
        String messageId = "MSG-DUP-001";
        order.setMessageId(messageId);
        
        // 记录消息已处理
        idempotentManager.recordProcessing(messageId, order.getOrderId(), order.getVersion());
        
        // 再次检查应该显示已处理
        assertTrue(idempotentManager.isProcessed(messageId));
    }

    @Test
    @DisplayName("消息顺序性-版本号检查")
    void testOrdering_VersionCheck() {
        String orderId = "ORDER-VERSION";
        
        // 初始版本检查
        assertTrue(idempotentManager.isVersionValid(orderId, 1));
        
        // 记录版本1
        idempotentManager.recordProcessing("MSG-V1", orderId, 1);
        
        // 下一版本应该是2
        assertTrue(idempotentManager.isVersionValid(orderId, 2));
        assertFalse(idempotentManager.isVersionValid(orderId, 3));
        assertFalse(idempotentManager.isVersionValid(orderId, 1));
    }

    @Test
    @DisplayName("高并发发送消息")
    void testHighConcurrency() throws Exception {
        int threadCount = 10;
        var executor = java.util.concurrent.Executors.newFixedThreadPool(threadCount);
        var latch = new java.util.concurrent.CountDownLatch(threadCount);
        var successCount = new java.util.concurrent.atomic.AtomicInteger(0);
        
        for (int i = 0; i < threadCount; i++) {
            final int index = i;
            executor.submit(() -> {
                try {
                    OrderMessage order = createTestOrder("ORDER-CONCURRENT-" + index);
                    producer.sendSync(order);
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    // 忽略异常
                } finally {
                    latch.countDown();
                }
            });
        }
        
        assertTrue(latch.await(30, TimeUnit.SECONDS));
        assertEquals(threadCount, successCount.get());
        
        executor.shutdown();
    }

    private OrderMessage createTestOrder(String orderId) {
        OrderMessage order = new OrderMessage();
        order.setOrderId(orderId);
        order.setUserId("USER-001");
        order.setProductId("PRODUCT-001");
        order.setProductName("测试商品");
        order.setQuantity(1);
        order.setAmount(10000L);
        order.setStatus(OrderStatus.PENDING);
        order.setVersion(1);
        
        if (StringUtils.isBlank(order.getMessageId())) {
            order.generateMessageId();
        }
        
        return order;
    }
}
