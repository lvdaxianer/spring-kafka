package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.InventoryMessage;
import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.PaymentMessage;
import com.ecommerce.kafka.model.OrderStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * 事务服务测试
 * 面试题1：Kafka事务实现分布式事务
 *
 * @author lvdaxianer
 */
@ExtendWith(MockitoExtension.class)
@org.mockito.junit.jupiter.MockitoSettings(strictness = org.mockito.quality.Strictness.LENIENT)
class TransactionServiceTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Mock
    private OrderService orderService;

    @Mock
    private InventoryService inventoryService;

    @Mock
    private PaymentService paymentService;

    @InjectMocks
    private TransactionService transactionService;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(transactionService, "orderTopic", "order-topic");
        ReflectionTestUtils.setField(transactionService, "inventoryTopic", "inventory-topic");
        ReflectionTestUtils.setField(transactionService, "paymentTopic", "payment-topic");
    }

    /**
     * 测试分布式事务执行成功
     */
    @Test
    void testExecuteOrderTransaction_Success() throws Exception {
        // 准备测试数据
        OrderMessage orderMessage = createOrderMessage();
        InventoryMessage inventoryMessage = createInventoryMessage();
        PaymentMessage paymentMessage = createPaymentMessage();

        // Mock KafkaTemplate.executeInTransaction
        when(kafkaTemplate.executeInTransaction(any())).thenAnswer(invocation -> {
            return true;
        });

        // Mock 发送结果
        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(null);
        when(kafkaTemplate.send(eq("order-topic"), anyString(), any(OrderMessage.class)))
                .thenReturn(future);
        when(kafkaTemplate.send(eq("inventory-topic"), anyString(), any(InventoryMessage.class)))
                .thenReturn(future);
        when(kafkaTemplate.send(eq("payment-topic"), anyString(), any(PaymentMessage.class)))
                .thenReturn(future);

        // 执行测试
        boolean result = transactionService.executeOrderTransaction(
                orderMessage, inventoryMessage, paymentMessage);

        // 验证结果
        assertTrue(result);
        verify(orderService).createOrder(any(OrderMessage.class));
    }

    /**
     * 测试Kafka事务初始化
     */
    @Test
    void testInitTransactions() {
        // 执行测试
        transactionService.initTransactions();

        // 验证结果 - 不抛异常即通过
        assertNotNull(transactionService);
    }

    /**
     * 测试批量事务发送 - 成功场景
     */
    @Test
    void testSendBatchTransaction_Success() throws Exception {
        // 准备测试数据
        OrderMessage[] orders = new OrderMessage[]{
                createOrderMessage(),
                createOrderMessage()
        };
        orders[1].setOrderId("ORDER-002");

        // Mock
        when(kafkaTemplate.executeInTransaction(any())).thenAnswer(invocation -> true);

        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(null);
        when(kafkaTemplate.send(anyString(), anyString(), any(OrderMessage.class)))
                .thenReturn(future);

        // 执行测试
        boolean result = transactionService.sendBatchTransaction(orders);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试批量事务发送 - 失败场景
     */
    @Test
    void testSendBatchTransaction_Failure() {
        // 准备测试数据
        OrderMessage[] orders = new OrderMessage[]{
                createOrderMessage()
        };

        // Mock - 模拟事务执行失败
        when(kafkaTemplate.executeInTransaction(any())).thenThrow(new RuntimeException("Transaction failed"));

        // 执行测试
        boolean result = transactionService.sendBatchTransaction(orders);

        // 验证结果
        assertFalse(result);
    }

    /**
     * 测试带回调的事务消息发送
     */
    @Test
    void testSendTransactionMessageWithCallback() throws Exception {
        // 准备测试数据
        String topic = "test-topic";
        String key = "test-key";
        OrderMessage message = createOrderMessage();

        // Mock
        when(kafkaTemplate.executeInTransaction(any())).thenAnswer(invocation -> true);

        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(null);
        when(kafkaTemplate.send(eq(topic), eq(key), any(OrderMessage.class)))
                .thenReturn(future);

        // 创建回调
        TransactionService.SendCallback callback = mock(TransactionService.SendCallback.class);

        // 执行测试 - 不抛异常即通过
        assertDoesNotThrow(() ->
            transactionService.sendTransactionMessageWithCallback(topic, key, message, callback)
        );
    }

    // 辅助方法：创建订单消息
    private OrderMessage createOrderMessage() {
        OrderMessage message = new OrderMessage();
        message.setOrderId("ORDER-001");
        message.setStatus(OrderStatus.PENDING);
        message.setAmount(10000L);
        message.setVersion(1);
        message.setMessageId("MSG-001");
        return message;
    }

    // 辅助方法：创建库存消息
    private InventoryMessage createInventoryMessage() {
        InventoryMessage message = new InventoryMessage();
        message.setOrderId("ORDER-001");
        message.setProductId("PRODUCT-001");
        message.setQuantity(1);
        message.setOperationType(InventoryMessage.OP_DEDUCT);
        message.setVersion(1L);
        return message;
    }

    // 辅助方法：创建支付消息
    private PaymentMessage createPaymentMessage() {
        PaymentMessage message = new PaymentMessage();
        message.setOrderId("ORDER-001");
        message.setPaymentId("PAY-001");
        message.setAmount(new BigDecimal("100.00"));
        message.setPaymentStatus(PaymentMessage.STATUS_SUCCESS);
        message.setVersion(1L);
        return message;
    }
}
