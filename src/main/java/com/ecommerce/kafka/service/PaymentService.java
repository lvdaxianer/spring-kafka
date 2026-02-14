package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.PaymentMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 支付服务
 * 实现面试题3：支付回调场景
 * 处理第三方支付平台的回调通知
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final Map<String, PaymentData> paymentStore = new ConcurrentHashMap<>();

    /**
     * 支付数据
     */
    static class PaymentData {
        private String orderId;
        private BigDecimal amount;
        private String status;
        private String transactionId;
        private Long version;

        public PaymentData(String orderId, BigDecimal amount, String status, 
                String transactionId, Long version) {
            this.orderId = orderId;
            this.amount = amount;
            this.status = status;
            this.transactionId = transactionId;
            this.version = version;
        }

        public String getOrderId() {
            return orderId;
        }

        public BigDecimal getAmount() {
            return amount;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(String status) {
            this.status = status;
        }

        public String getTransactionId() {
            return transactionId;
        }

        public Long getVersion() {
            return version;
        }

        public void setVersion(Long version) {
            this.version = version;
        }
    }

    /**
     * 处理支付回调
     * 使用消息版本号防止重复处理
     *
     * @param paymentMessage 支付消息
     * @return 处理结果
     */
    public boolean processPaymentCallback(PaymentMessage paymentMessage) {
        
        String orderId = paymentMessage.getOrderId();
        String paymentId = paymentMessage.getPaymentId();
        Long version = paymentMessage.getVersion();
        
        log.info("处理支付回调: orderId={}, paymentId={}, status={}, version={}", 
                orderId, paymentId, paymentMessage.getPaymentStatus(), version);

        // 幂等性检查
        PaymentData existingPayment = paymentStore.get(orderId);
        
        if (existingPayment != null) {
            // 版本号检查，防止重复处理（版本号相同或更低才忽略）
            if (version != null && version <= existingPayment.getVersion()) {
                log.warn("支付消息版本过低，忽略: orderId={}, messageVersion={}, storedVersion={}", 
                        orderId, version, existingPayment.getVersion());
                return true; // 返回true表示已处理
            }
            
            // 状态检查 - 只有在版本号更高时才允许更新状态
            if (PaymentMessage.STATUS_SUCCESS.equals(existingPayment.getStatus())) {
                // 如果新版本且需要从SUCCESS变为REFUNDED，应该允许
                if (!PaymentMessage.STATUS_REFUNDED.equals(paymentMessage.getPaymentStatus())) {
                    log.warn("订单已支付，忽略重复回调: orderId={}", orderId);
                    return true;
                }
            }
        }

        // 验证支付金额（可选）
        if (!verifyPaymentAmount(paymentMessage)) {
            log.error("支付金额验证失败: orderId={}", orderId);
            return false;
        }

        // 更新支付状态
        PaymentData newPayment = new PaymentData(
                orderId,
                paymentMessage.getAmount(),
                paymentMessage.getPaymentStatus(),
                paymentMessage.getTransactionId(),
                version
        );
        
        paymentStore.put(orderId, newPayment);
        
        log.info("支付状态更新成功: orderId={}, status={}", 
                orderId, paymentMessage.getPaymentStatus());
        
        return true;
    }

    /**
     * 验证支付金额
     * 实际应用中应该从订单服务获取订单金额进行比对
     */
    private boolean verifyPaymentAmount(PaymentMessage paymentMessage) {
        // 简化实现：直接返回true
        // 实际应该查询订单服务获取订单金额
        return true;
    }

    /**
     * 创建支付记录
     */
    public String createPayment(String orderId, BigDecimal amount) {
        String paymentId = "PAY-" + System.currentTimeMillis();
        
        PaymentData payment = new PaymentData(
                orderId, 
                amount, 
                PaymentMessage.STATUS_PENDING, 
                null, 
                0L
        );
        
        paymentStore.put(orderId, payment);
        
        log.info("创建支付记录: orderId={}, paymentId={}, amount={}", 
                orderId, paymentId, amount);
        
        return paymentId;
    }

    /**
     * 获取支付状态
     */
    public String getPaymentStatus(String orderId) {
        PaymentData payment = paymentStore.get(orderId);
        return payment != null ? payment.getStatus() : null;
    }
}
