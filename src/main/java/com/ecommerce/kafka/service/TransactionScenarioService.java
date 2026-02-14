package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.InventoryMessage;
import com.ecommerce.kafka.model.OrderMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.*;

/**
 * 电商场景事务服务
 * 面试题补充：更多电商场景事务案例
 *
 * 场景涵盖：
 * 1. 订单创建场景（订单+库存+优惠券+积分）
 * 2. 退款处理场景（退款+库存恢复+优惠券返还+积分返还）
 * 3. 物流发货场景（发货+库存扣减+通知）
 * 4. 会员升级场景（支付+积分+会员等级+优惠券）
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class TransactionScenarioService {

    private static final Logger log = LoggerFactory.getLogger(TransactionScenarioService.class);

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topic.order:ecommerce-order}")
    private String orderTopic;

    @Value("${app.kafka.topic.payment:ecommerce-payment}")
    private String paymentTopic;

    @Value("${app.kafka.topic.inventory:ecommerce-inventory}")
    private String inventoryTopic;

    @Value("${app.kafka.topic.coupon:ecommerce-coupon}")
    private String couponTopic;

    @Value("${app.kafka.topic.points:ecommerce-points}")
    private String pointsTopic;

    @Value("${app.kafka.topic.shipping:ecommerce-shipping}")
    private String shippingTopic;

    @Value("${app.kafka.topic.notification:ecommerce-notification}")
    private String notificationTopic;

    /**
     * 事务结果
     */
    public static class TransactionResult {
        private final boolean success;
        private final String transactionId;
        private final String message;
        private final Map<String, String> details;

        public TransactionResult(boolean success, String transactionId, String message) {
            this.success = success;
            this.transactionId = transactionId;
            this.message = message;
            this.details = new HashMap<>();
        }

        public boolean isSuccess() { return success; }
        public String getTransactionId() { return transactionId; }
        public String getMessage() { return message; }
        public Map<String, String> getDetails() { return details; }

        public void addDetail(String key, String value) {
            this.details.put(key, value);
        }
    }

    // ==================== 场景1：订单创建 ====================

    /**
     * 订单创建场景
     * 涉及：订单、库存
     *
     * @param orderMessage    订单消息
     * @param inventoryMessage 库存消息
     * @return 事务结果
     */
    public TransactionResult createOrderWithAll(OrderMessage orderMessage,
            InventoryMessage inventoryMessage) {

        String transactionId = "TX-ORDER-" + orderMessage.getOrderId() + "-" + System.currentTimeMillis();
        final TransactionResult[] resultHolder = {new TransactionResult(true, transactionId, "订单创建成功")};

        log.info("开始订单创建场景: transactionId={}, orderId={}", transactionId, orderMessage.getOrderId());

        try {
            kafkaTemplate.executeInTransaction(operations -> {
                try {
                    // 1. 创建订单
                    operations.send(orderTopic, orderMessage.getOrderId(), orderMessage).get();
                    resultHolder[0].addDetail("order", "SUCCESS");

                    // 2. 扣减库存
                    operations.send(inventoryTopic, inventoryMessage.getProductId(), inventoryMessage).get();
                    resultHolder[0].addDetail("inventory", "SUCCESS");

                    return true;
                } catch (Exception e) {
                    throw new RuntimeException("订单创建失败: " + e.getMessage(), e);
                }
            });

            log.info("订单创建成功: transactionId={}, orderId={}", transactionId, orderMessage.getOrderId());

        } catch (Exception e) {
            resultHolder[0] = new TransactionResult(false, transactionId, "订单创建失败: " + e.getMessage());
            log.error("订单创建失败: transactionId={}, error={}", transactionId, e.getMessage());
        }

        return resultHolder[0];
    }

    // ==================== 场景2：退款处理 ====================

    /**
     * 退款处理场景
     * 涉及：退款、库存恢复
     *
     * @param refundMessage   退款消息（使用OrderMessage代替）
     * @param inventoryMessage 库存消息
     * @return 事务结果
     */
    public TransactionResult processRefund(OrderMessage refundMessage,
            InventoryMessage inventoryMessage) {

        String transactionId = "TX-REFUND-" + refundMessage.getOrderId() + "-" + System.currentTimeMillis();
        final TransactionResult[] resultHolder = {new TransactionResult(true, transactionId, "退款处理成功")};

        log.info("开始退款处理场景: transactionId={}, orderId={}", transactionId, refundMessage.getOrderId());

        try {
            kafkaTemplate.executeInTransaction(operations -> {
                try {
                    // 1. 处理退款
                    operations.send(paymentTopic, refundMessage.getOrderId(), refundMessage).get();
                    resultHolder[0].addDetail("refund", "SUCCESS");

                    // 2. 恢复库存
                    if (inventoryMessage != null) {
                        operations.send(inventoryTopic, inventoryMessage.getProductId(), inventoryMessage).get();
                        resultHolder[0].addDetail("inventory", "SUCCESS");
                    }

                    return true;
                } catch (Exception e) {
                    throw new RuntimeException("退款处理失败: " + e.getMessage(), e);
                }
            });

            log.info("退款处理成功: transactionId={}, orderId={}", transactionId, refundMessage.getOrderId());

        } catch (Exception e) {
            resultHolder[0] = new TransactionResult(false, transactionId, "退款处理失败: " + e.getMessage());
            log.error("退款处理失败: transactionId={}, error={}", transactionId, e.getMessage());
        }

        return resultHolder[0];
    }

    // ==================== 场景3：物流发货 ====================

    /**
     * 物流发货场景
     * 涉及：发货、库存确认、通知
     *
     * @param shippingMessage 物流消息（使用OrderMessage代替）
     * @param inventoryMessage 库存消息
     * @return 事务结果
     */
    public TransactionResult processShipping(OrderMessage shippingMessage,
            InventoryMessage inventoryMessage) {

        String transactionId = "TX-SHIP-" + shippingMessage.getOrderId() + "-" + System.currentTimeMillis();
        final TransactionResult[] resultHolder = {new TransactionResult(true, transactionId, "发货成功")};

        log.info("开始物流发货场景: transactionId={}, orderId={}", transactionId, shippingMessage.getOrderId());

        try {
            kafkaTemplate.executeInTransaction(operations -> {
                try {
                    // 1. 创建物流单
                    operations.send(shippingTopic, shippingMessage.getOrderId(), shippingMessage).get();
                    resultHolder[0].addDetail("shipping", "SUCCESS");

                    // 2. 确认库存
                    if (inventoryMessage != null) {
                        operations.send(inventoryTopic, inventoryMessage.getProductId(), inventoryMessage).get();
                        resultHolder[0].addDetail("inventory", "SUCCESS");
                    }

                    // 3. 发送通知
                    operations.send(notificationTopic, shippingMessage.getOrderId(), shippingMessage).get();
                    resultHolder[0].addDetail("notification", "SUCCESS");

                    return true;
                } catch (Exception e) {
                    throw new RuntimeException("发货处理失败: " + e.getMessage(), e);
                }
            });

            log.info("物流发货成功: transactionId={}, orderId={}", transactionId, shippingMessage.getOrderId());

        } catch (Exception e) {
            resultHolder[0] = new TransactionResult(false, transactionId, "发货处理失败: " + e.getMessage());
            log.error("发货处理失败: transactionId={}, error={}", transactionId, e.getMessage());
        }

        return resultHolder[0];
    }

    // ==================== 批量事务处理 ====================

    /**
     * 批量订单处理
     * 适用于秒杀、拼团等场景
     *
     * @param orders 订单列表
     * @return 事务结果
     */
    public TransactionResult processBatchOrders(List<OrderMessage> orders) {
        String transactionId = "TX-BATCH-" + System.currentTimeMillis();
        final int[] counts = {0, 0};

        log.info("开始批量订单处理: transactionId={}, count={}", transactionId, orders.size());

        try {
            kafkaTemplate.executeInTransaction(operations -> {
                for (OrderMessage order : orders) {
                    try {
                        operations.send(orderTopic, order.getOrderId(), order).get();
                        counts[0]++;
                    } catch (Exception e) {
                        counts[1]++;
                        log.error("订单处理失败: orderId={}, error={}", order.getOrderId(), e.getMessage());
                    }
                }
                return true;
            });

            TransactionResult result = new TransactionResult(true, transactionId, "批量订单处理成功");
            result.addDetail("successCount", String.valueOf(counts[0]));
            result.addDetail("failureCount", String.valueOf(counts[1]));

            log.info("批量订单处理完成: transactionId={}, success={}, failure={}",
                    transactionId, counts[0], counts[1]);

            return result;

        } catch (Exception e) {
            TransactionResult result = new TransactionResult(false, transactionId, "批量订单处理失败: " + e.getMessage());
            log.error("批量订单处理失败: transactionId={}, error={}", transactionId, e.getMessage());
            return result;
        }
    }
}
