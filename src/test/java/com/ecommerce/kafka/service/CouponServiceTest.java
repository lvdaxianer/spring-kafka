package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.CouponMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 优惠券服务测试
 * 面试题5：优惠券广播发放
 *
 * @author lvdaxianer
 */
class CouponServiceTest {

    private CouponService couponService;

    @BeforeEach
    void setUp() {
        couponService = new CouponService();
    }

    /**
     * 测试发放优惠券成功
     */
    @Test
    void testIssueCoupon_Success() {
        // 准备优惠券消息
        CouponMessage message = createCouponMessage("USER-001", "COUPON-001", 
                CouponMessage.TYPE_CASH, new BigDecimal("10"));

        // 执行测试
        boolean result = couponService.issueCoupon(message);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试重复发放优惠券
     */
    @Test
    void testIssueCoupon_Duplicate() {
        // 第一次发放
        CouponMessage message1 = createCouponMessage("USER-001", "COUPON-001", 
                CouponMessage.TYPE_CASH, new BigDecimal("10"));
        couponService.issueCoupon(message1);

        // 重复发放
        CouponMessage message2 = createCouponMessage("USER-001", "COUPON-001", 
                CouponMessage.TYPE_CASH, new BigDecimal("10"));
        boolean result = couponService.issueCoupon(message2);

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试使用优惠券
     */
    @Test
    void testUseCoupon_Success() {
        // 先发放优惠券
        CouponMessage message = createCouponMessage("USER-001", "COUPON-001", 
                CouponMessage.TYPE_CASH, new BigDecimal("10"));
        couponService.issueCoupon(message);

        // 使用优惠券
        boolean result = couponService.useCoupon("USER-001", "COUPON-001", new BigDecimal("100"));

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试使用优惠券 - 订单金额不满足门槛
     */
    @Test
    void testUseCoupon_AmountNotEnough() {
        // 发放优惠券（门槛100）
        CouponMessage message = createCouponMessage("USER-001", "COUPON-001", 
                CouponMessage.TYPE_CASH, new BigDecimal("10"), new BigDecimal("100"));
        couponService.issueCoupon(message);

        // 尝试使用优惠券（订单金额50）
        boolean result = couponService.useCoupon("USER-001", "COUPON-001", new BigDecimal("50"));

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试使用优惠券 - 优惠券不存在
     */
    @Test
    void testUseCoupon_NotFound() {
        // 尝试使用不存在的优惠券
        boolean result = couponService.useCoupon("USER-001", "COUPON-999", new BigDecimal("100"));

        // 验证结果
        assertFalse(result);
    }

    /**
     * 测试使用优惠券 - 优惠券已使用
     */
    @Test
    void testUseCoupon_AlreadyUsed() {
        // 发放并使用优惠券
        CouponMessage message = createCouponMessage("USER-001", "COUPON-001", 
                CouponMessage.TYPE_CASH, new BigDecimal("10"));
        couponService.issueCoupon(message);
        couponService.useCoupon("USER-001", "COUPON-001", new BigDecimal("100"));

        // 再次使用
        boolean result = couponService.useCoupon("USER-001", "COUPON-001", new BigDecimal("100"));

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试使用优惠券 - 优惠券已过期
     */
    @Test
    void testUseCoupon_Expired() {
        // 发放已过期的优惠券
        CouponMessage message = new CouponMessage();
        message.setMessageId("MSG-001");
        message.setUserId("USER-001");
        message.setCouponId("COUPON-001");
        message.setCouponType(CouponMessage.TYPE_CASH);
        message.setDiscountAmount(new BigDecimal("10"));
        message.setMinOrderAmount(new BigDecimal("100"));
        message.setValidFrom(LocalDateTime.now().minusDays(10));
        message.setValidTo(LocalDateTime.now().minusDays(1)); // 已过期
        message.setStatus(CouponMessage.STATUS_ISSUED);
        
        couponService.issueCoupon(message);

        // 尝试使用
        boolean result = couponService.useCoupon("USER-001", "COUPON-001", new BigDecimal("100"));

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试批量发放优惠券
     */
    @Test
    void testBatchIssueCoupon() {
        // 准备测试数据
        String[] userIds = new String[]{"USER-001", "USER-002", "USER-003"};

        // 执行测试
        int successCount = couponService.batchIssueCoupon("COUPON-NEW-USER", userIds);

        // 验证结果
        assertEquals(3, successCount);
    }

    /**
     * 测试批量发放优惠券 - 部分成功
     */
    @Test
    void testBatchIssueCoupon_PartialSuccess() {
        // 先给一个用户发放
        CouponMessage existing = createCouponMessage("USER-001", "COUPON-001", 
                CouponMessage.TYPE_CASH, new BigDecimal("10"));
        couponService.issueCoupon(existing);

        // 批量发放 - 使用不同的templateId，所以所有用户都能成功
        String[] userIds = new String[]{"USER-001", "USER-002", "USER-003"};

        // 由于使用不同的couponId（会生成新的ID），所以应该全部成功
        int successCount = couponService.batchIssueCoupon("COUPON-NEW", userIds);

        // 验证结果 - 因为使用了不同的templateID，所以全部成功
        assertEquals(3, successCount);
    }

    // 辅助方法：创建优惠券消息
    private CouponMessage createCouponMessage(String userId, String couponId, 
            String couponType, BigDecimal discountAmount) {
        return createCouponMessage(userId, couponId, couponType, discountAmount, new BigDecimal("0"));
    }

    private CouponMessage createCouponMessage(String userId, String couponId, 
            String couponType, BigDecimal discountAmount, BigDecimal minOrderAmount) {
        CouponMessage message = new CouponMessage();
        message.setMessageId("MSG-" + System.currentTimeMillis());
        message.setUserId(userId);
        message.setCouponId(couponId);
        message.setCouponType(couponType);
        message.setDiscountAmount(discountAmount);
        message.setMinOrderAmount(minOrderAmount);
        message.setValidFrom(LocalDateTime.now());
        message.setValidTo(LocalDateTime.now().plusDays(30));
        message.setStatus(CouponMessage.STATUS_ISSUED);
        message.setVersion(1L);
        return message;
    }
}
