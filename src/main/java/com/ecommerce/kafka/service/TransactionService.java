package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.InventoryMessage;
import com.ecommerce.kafka.model.PaymentMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.CompletableFuture;

/**
 * 分布式事务服务
 * 实现面试题1：Kafka事务场景
 * 使用Kafka事务保证订单创建、库存扣减、支付处理的原子性
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class TransactionService {

    private static final Logger log = LoggerFactory.getLogger(TransactionService.class);

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topic.order:ecommerce-order}")
    private String orderTopic;

    @Value("${app.kafka.topic.inventory:ecommerce-inventory}")
    private String inventoryTopic;

    @Value("${app.kafka.topic.payment:ecommerce-payment}")
    private String paymentTopic;

    @Autowired
    private OrderService orderService;

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private PaymentService paymentService;

    /**
     * 初始化Kafka事务
     * 需要配置transactional.id
     * 注意：Spring Kafka 3.x版本的KafkaTemplate已移除initTransactions方法
     * 事务功能通过executeInTransaction实现
     */
    public void initTransactions() {
        log.info("Kafka事务初始化（Spring Kafka 3.x使用executeInTransaction替代）");
    }

    /**
     * 执行分布式事务
     * 订单创建 + 库存扣减 + 支付处理在同一事务中
     *
     * @param orderMessage  订单消息
     * @param inventoryMessage 库存消息
     * @param paymentMessage   支付消息
     * @return 事务执行结果
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean executeOrderTransaction(OrderMessage orderMessage,
            InventoryMessage inventoryMessage,
            PaymentMessage paymentMessage) {

        log.info("开始执行分布式事务: orderId={}", orderMessage.getOrderId());

        try {
            // 开启Kafka事务
            kafkaTemplate.executeInTransaction(operations -> {

                try {
                    // 1. 发送订单创建消息
                    log.info("发送订单消息: orderId={}", orderMessage.getOrderId());
                    operations.send(orderTopic, orderMessage.getOrderId(), orderMessage)
                            .get();

                    // 2. 发送库存扣减消息
                    log.info("发送库存消息: orderId={}, productId={}",
                            inventoryMessage.getOrderId(), inventoryMessage.getProductId());
                    operations.send(inventoryTopic, inventoryMessage.getProductId(), inventoryMessage)
                            .get();

                    // 3. 发送支付消息
                    log.info("发送支付消息: orderId={}", paymentMessage.getOrderId());
                    operations.send(paymentTopic, paymentMessage.getOrderId(), paymentMessage)
                            .get();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("发送消息被中断", e);
                } catch (java.util.concurrent.ExecutionException e) {
                    throw new RuntimeException("发送消息执行失败", e);
                }

                return true;
            });

            // 4. 本地业务处理（与消息发送在同一事务）
            processLocalBusiness(orderMessage, inventoryMessage, paymentMessage);

            log.info("分布式事务执行成功: orderId={}", orderMessage.getOrderId());
            return true;

        } catch (Exception e) {
            log.error("分布式事务执行失败: orderId={}, error={}",
                    orderMessage.getOrderId(), e.getMessage(), e);
            return false;
        }
    }

    /**
     * 处理本地业务
     */
    private void processLocalBusiness(OrderMessage orderMessage,
            InventoryMessage inventoryMessage,
            PaymentMessage paymentMessage) {

        // 创建订单
        orderService.createOrder(orderMessage);

        // 扣减库存
        inventoryService.deductInventory(
                inventoryMessage.getProductId(),
                inventoryMessage.getQuantity(),
                inventoryMessage.getOrderId(),
                inventoryMessage.getVersion()
        );

        // 创建支付记录
        paymentService.createPayment(
                orderMessage.getOrderId(),
                paymentMessage.getAmount()
        );
    }

    /**
     * 发送事务消息（带回调）
     */
    public void sendTransactionMessageWithCallback(String topic, String key, Object message,
            SendCallback callback) {

        kafkaTemplate.executeInTransaction(operations -> {
            
            CompletableFuture<SendResult<String, Object>> future = 
                    operations.send(topic, key, message);
            
            future.whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("事务消息发送失败: topic={}, key={}, error={}",
                            topic, key, ex.getMessage(), ex);
                    callback.onFailure(ex);
                } else {
                    log.info("事务消息发送成功: topic={}, key={}, partition={}, offset={}",
                            topic, key, 
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset());
                    callback.onSuccess(result);
                }
            });
            
            return true;
        });
    }

    /**
     * 批量事务发送
     */
    public boolean sendBatchTransaction(OrderMessage[] orders) {

        log.info("开始批量事务发送: count={}", orders.length);

        try {
            kafkaTemplate.executeInTransaction(operations -> {

                try {
                    for (OrderMessage order : orders) {
                        operations.send(orderTopic, order.getOrderId(), order)
                                .get();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("批量发送被中断", e);
                } catch (java.util.concurrent.ExecutionException e) {
                    throw new RuntimeException("批量发送执行失败", e);
                }

                return true;
            });

            log.info("批量事务发送成功: count={}", orders.length);
            return true;

        } catch (Exception e) {
            log.error("批量事务发送失败: error={}", e.getMessage(), e);
            return false;
        }
    }

    /**
     * 发送回调接口
     */
    public interface SendCallback {
        void onSuccess(SendResult<String, Object> result);
        void onFailure(Throwable exception);
    }
}
