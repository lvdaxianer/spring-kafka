package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.PaymentMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 支付服务测试
 * 面试题3：支付回调（幂等性处理）
 *
 * @author lvdaxianer
 */
class PaymentServiceTest {

    private PaymentService paymentService;

    @BeforeEach
    void setUp() {
        paymentService = new PaymentService();
    }

    /**
     * 测试支付回调成功
     */
    @Test
    void testProcessPaymentCallback_Success() {
        // 准备测试数据
        PaymentMessage message = createPaymentMessage("ORDER-001", "PAY-001", 
                PaymentMessage.STATUS_SUCCESS, 1L);

        // 执行测试
        boolean result = paymentService.processPaymentCallback(message);

        // 验证结果
        assertTrue(result);
        assertEquals(PaymentMessage.STATUS_SUCCESS, paymentService.getPaymentStatus("ORDER-001"));
    }

    /**
     * 测试支付回调 - 重复通知（版本号相同）
     */
    @Test
    void testProcessPaymentCallback_DuplicateWithSameVersion() {
        // 第一次处理
        PaymentMessage message1 = createPaymentMessage("ORDER-001", "PAY-001", 
                PaymentMessage.STATUS_SUCCESS, 1L);
        paymentService.processPaymentCallback(message1);

        // 重复通知（相同版本）
        PaymentMessage message2 = createPaymentMessage("ORDER-001", "PAY-001", 
                PaymentMessage.STATUS_SUCCESS, 1L);
        boolean result = paymentService.processPaymentCallback(message2);

        // 验证结果 - 应该被忽略
        assertTrue(result);
    }

    /**
     * 测试支付回调 - 重复通知（状态已成功）
     */
    @Test
    void testProcessPaymentCallback_DuplicateWithSuccessStatus() {
        // 第一次处理成功
        PaymentMessage message1 = createPaymentMessage("ORDER-001", "PAY-001", 
                PaymentMessage.STATUS_SUCCESS, 1L);
        paymentService.processPaymentCallback(message1);

        // 重复通知
        PaymentMessage message2 = createPaymentMessage("ORDER-001", "PAY-001", 
                PaymentMessage.STATUS_SUCCESS, 2L);
        boolean result = paymentService.processPaymentCallback(message2);

        // 验证结果 - 应该被忽略（订单已支付）
        assertTrue(result);
    }

    /**
     * 测试支付失败
     */
    @Test
    void testProcessPaymentCallback_Failed() {
        // 支付失败
        PaymentMessage message = createPaymentMessage("ORDER-001", "PAY-001", 
                PaymentMessage.STATUS_FAILED, 1L);

        // 执行测试
        boolean result = paymentService.processPaymentCallback(message);

        // 验证结果
        assertTrue(result);
        assertEquals(PaymentMessage.STATUS_FAILED, paymentService.getPaymentStatus("ORDER-001"));
    }

    /**
     * 测试支付pending状态
     */
    @Test
    void testProcessPaymentCallback_Pending() {
        // 支付pending
        PaymentMessage message = createPaymentMessage("ORDER-001", "PAY-001", 
                PaymentMessage.STATUS_PENDING, 1L);

        // 执行测试
        boolean result = paymentService.processPaymentCallback(message);

        // 验证结果
        assertTrue(result);
        assertEquals(PaymentMessage.STATUS_PENDING, paymentService.getPaymentStatus("ORDER-001"));
    }

    /**
     * 测试版本号更新 - 新版本可以处理
     */
    @Test
    void testProcessPaymentCallback_NewVersion() {
        // 第一次处理
        PaymentMessage message1 = createPaymentMessage("ORDER-001", "PAY-001", 
                PaymentMessage.STATUS_SUCCESS, 1L);
        paymentService.processPaymentCallback(message1);

        // 新版本通知（状态变更为退款）
        PaymentMessage message2 = createPaymentMessage("ORDER-001", "PAY-001", 
                PaymentMessage.STATUS_REFUNDED, 2L);
        boolean result = paymentService.processPaymentCallback(message2);

        // 验证结果 - 新版本可以处理
        assertTrue(result);
        assertEquals(PaymentMessage.STATUS_REFUNDED, paymentService.getPaymentStatus("ORDER-001"));
    }

    /**
     * 测试创建支付记录
     */
    @Test
    void testCreatePayment() {
        // 创建支付记录
        String paymentId = paymentService.createPayment("ORDER-001", new BigDecimal("100.00"));

        // 验证结果
        assertNotNull(paymentId);
        assertTrue(paymentId.startsWith("PAY-"));
        assertEquals(PaymentMessage.STATUS_PENDING, paymentService.getPaymentStatus("ORDER-001"));
    }

    /**
     * 测试获取不存在的支付状态
     */
    @Test
    void testGetPaymentStatus_NotFound() {
        // 获取不存在的订单状态
        String status = paymentService.getPaymentStatus("ORDER-999");

        // 验证结果
        assertNull(status);
    }

    /**
     * 测试支付金额验证（简化版）
     */
    @Test
    void testPaymentAmountVerification() {
        // 由于verifyPaymentAmount简化实现直接返回true，这里测试正常流程
        PaymentMessage message = createPaymentMessage("ORDER-001", "PAY-001", 
                PaymentMessage.STATUS_SUCCESS, 1L);

        boolean result = paymentService.processPaymentCallback(message);

        assertTrue(result);
    }

    // 辅助方法：创建支付消息
    private PaymentMessage createPaymentMessage(String orderId, String paymentId, 
            String status, Long version) {
        PaymentMessage message = new PaymentMessage();
        message.setOrderId(orderId);
        message.setPaymentId(paymentId);
        message.setAmount(new BigDecimal("100.00"));
        message.setPaymentMethod("ALIPAY");
        message.setPaymentStatus(status);
        message.setTransactionId("TXN-" + System.currentTimeMillis());
        message.setVersion(version);
        return message;
    }
}
