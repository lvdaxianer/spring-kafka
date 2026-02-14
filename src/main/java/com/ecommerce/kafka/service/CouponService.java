package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.CouponMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * 优惠券服务
 * 实现面试题5：优惠券发放场景
 * 使用消息广播机制发放优惠券
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class CouponService {

    private static final Logger log = LoggerFactory.getLogger(CouponService.class);

    private final Map<String, CouponData> couponStore = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<String> userCoupons = new ConcurrentLinkedQueue<>();

    /**
     * 优惠券数据
     */
    static class CouponData {
        private String couponId;
        private String userId;
        private String couponType;
        private BigDecimal discountAmount;
        private BigDecimal minOrderAmount;
        private LocalDateTime validFrom;
        private LocalDateTime validTo;
        private String status;

        public CouponData(String couponId, String userId, String couponType,
                BigDecimal discountAmount, BigDecimal minOrderAmount,
                LocalDateTime validFrom, LocalDateTime validTo, String status) {
            this.couponId = couponId;
            this.userId = userId;
            this.couponType = couponType;
            this.discountAmount = discountAmount;
            this.minOrderAmount = minOrderAmount;
            this.validFrom = validFrom;
            this.validTo = validTo;
            this.status = status;
        }

        public String getCouponId() {
            return couponId;
        }

        public String getUserId() {
            return userId;
        }

        public String getCouponType() {
            return couponType;
        }

        public BigDecimal getDiscountAmount() {
            return discountAmount;
        }

        public BigDecimal getMinOrderAmount() {
            return minOrderAmount;
        }

        public LocalDateTime getValidFrom() {
            return validFrom;
        }

        public LocalDateTime getValidTo() {
            return validTo;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(String status) {
            this.status = status;
        }
    }

    /**
     * 发放优惠券
     * 使用消息广播机制向用户发放优惠券
     *
     * @param couponMessage 优惠券消息
     * @return 发放结果
     */
    public boolean issueCoupon(CouponMessage couponMessage) {
        
        String userId = couponMessage.getUserId();
        String couponId = couponMessage.getCouponId();
        
        log.info("发放优惠券: userId={}, couponId={}, type={}", 
                userId, couponId, couponMessage.getCouponType());

        // 检查优惠券是否已发放
        String key = userId + ":" + couponId;
        if (couponStore.containsKey(key)) {
            log.warn("优惠券已发放: userId={}, couponId={}", userId, couponId);
            return false;
        }

        // 创建优惠券数据
        CouponData coupon = new CouponData(
                couponId,
                userId,
                couponMessage.getCouponType(),
                couponMessage.getDiscountAmount(),
                couponMessage.getMinOrderAmount(),
                couponMessage.getValidFrom(),
                couponMessage.getValidTo(),
                CouponMessage.STATUS_ISSUED
        );
        
        couponStore.put(key, coupon);
        userCoupons.add(key);
        
        log.info("优惠券发放成功: userId={}, couponId={}, validTo={}", 
                userId, couponId, couponMessage.getValidTo());
        
        return true;
    }

    /**
     * 使用优惠券
     */
    public boolean useCoupon(String userId, String couponId, BigDecimal orderAmount) {
        
        String key = userId + ":" + couponId;
        CouponData coupon = couponStore.get(key);
        
        if (coupon == null) {
            log.error("优惠券不存在: {}", key);
            return false;
        }

        // 检查优惠券状态
        if (!CouponMessage.STATUS_ISSUED.equals(coupon.getStatus())) {
            log.error("优惠券状态无效: status={}", coupon.getStatus());
            return false;
        }

        // 检查优惠券是否过期
        if (LocalDateTime.now().isAfter(coupon.getValidTo())) {
            log.error("优惠券已过期: validTo={}", coupon.getValidTo());
            return false;
        }

        // 检查订单金额是否满足门槛
        if (orderAmount.compareTo(coupon.getMinOrderAmount()) < 0) {
            log.error("订单金额不满足门槛: orderAmount={}, minAmount={}", 
                    orderAmount, coupon.getMinOrderAmount());
            return false;
        }

        // 使用优惠券
        coupon.setStatus(CouponMessage.STATUS_USED);
        couponStore.put(key, coupon);
        
        log.info("优惠券使用成功: userId={}, couponId={}, discount={}", 
                userId, couponId, coupon.getDiscountAmount());
        
        return true;
    }

    /**
     * 批量发放优惠券
     * 模拟消息广播场景
     */
    public int batchIssueCoupon(String couponTemplateId, String[] userIds) {
        
        log.info("批量发放优惠券: templateId={}, userCount={}", 
                couponTemplateId, userIds.length);
        
        int successCount = 0;
        
        for (String userId : userIds) {
            CouponMessage message = new CouponMessage();
            message.setMessageId("COUPON-" + System.currentTimeMillis() + "-" + userId);
            message.setUserId(userId);
            message.setCouponId(couponTemplateId + "-" + userId);
            message.setCouponType(CouponMessage.TYPE_CASH);
            message.setDiscountAmount(new BigDecimal("10"));
            message.setMinOrderAmount(new BigDecimal("100"));
            message.setValidFrom(LocalDateTime.now());
            message.setValidTo(LocalDateTime.now().plusDays(30));
            message.setStatus(CouponMessage.STATUS_ISSUED);
            message.setVersion(1L);
            
            if (issueCoupon(message)) {
                successCount++;
            }
        }
        
        log.info("批量发放完成: successCount={}/{}", successCount, userIds.length);
        
        return successCount;
    }
}
