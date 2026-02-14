package com.ecommerce.kafka.producer;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.util.JsonUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * 订单消息生产者
 * <p>
 * 负责发送订单消息到Kafka，保证消息不丢失的关键措施：
 * 1. 使用acks=all配置，所有ISR副本都确认后才认为发送成功
 * 2. 发送失败时自动重试（配置了无限重试）
 * 3. 使用回调机制确认发送结果
 * 4. 使用订单ID作为分区Key，保证同一订单的消息发送到同一分区
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@Component
public class OrderMessageProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderMessageProducer.class);

    private final KafkaTemplate<String, OrderMessage> kafkaTemplate;

    @Value("${app.kafka.topic.order:ecommerce-order}")
    private String orderTopic;

    public OrderMessageProducer(KafkaTemplate<String, OrderMessage> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * 同步发送订单消息
     * <p>
     * 同步发送会阻塞当前线程，直到收到Broker的确认响应。
     * 适用于需要确保消息发送成功的场景。
     * </p>
     *
     * @param orderMessage 订单消息，不能为null
     * @return 发送结果，包含分区信息和offset
     * @throws RuntimeException 当消息发送失败时抛出
     */
    public SendResult<String, OrderMessage> sendSync(OrderMessage orderMessage) {
        Objects.requireNonNull(orderMessage, "orderMessage不能为空");
        
        // 生成消息ID
        if (StringUtils.isBlank(orderMessage.getMessageId())) {
            orderMessage.setMessageId(JsonUtils.generateMessageId(
                    orderMessage.getOrderId(), orderMessage.getVersion()));
        }
        
        String orderId = orderMessage.getOrderId();
        log.info("同步发送订单消息: orderId={}, messageId={}, status={}", 
                orderId, orderMessage.getMessageId(), orderMessage.getStatus());
        
        try {
            // 使用订单ID作为Key，保证同一订单的消息发送到同一分区，保证顺序性
            CompletableFuture<SendResult<String, OrderMessage>> future = 
                    kafkaTemplate.send(orderTopic, orderId, orderMessage);
            
            // 同步等待发送结果
            SendResult<String, OrderMessage> result = future.get();
            
            RecordMetadata metadata = result.getRecordMetadata();
            log.info("订单消息发送成功: orderId={}, partition={}, offset={}", 
                    orderId, metadata.partition(), metadata.offset());
            
            return result;
        } catch (Exception e) {
            log.error("订单消息发送失败: orderId={}, error={}", orderId, e.getMessage(), e);
            throw new RuntimeException("订单消息发送失败: " + e.getMessage(), e);
        }
    }

    /**
     * 异步发送订单消息
     * <p>
     * 异步发送不会阻塞当前线程，通过回调获取发送结果。
     * 适用于高吞吐量场景，不关心发送结果的实时性。
     * </p>
     *
     * @param orderMessage 订单消息，不能为null
     * @return CompletableFuture，可用于异步处理发送结果
     */
    public CompletableFuture<SendResult<String, OrderMessage>> sendAsync(OrderMessage orderMessage) {
        Objects.requireNonNull(orderMessage, "orderMessage不能为空");
        
        // 生成消息ID
        if (StringUtils.isBlank(orderMessage.getMessageId())) {
            orderMessage.setMessageId(JsonUtils.generateMessageId(
                    orderMessage.getOrderId(), orderMessage.getVersion()));
        }
        
        String orderId = orderMessage.getOrderId();
        log.info("异步发送订单消息: orderId={}, messageId={}, status={}", 
                orderId, orderMessage.getMessageId(), orderMessage.getStatus());
        
        // 使用订单ID作为Key，保证同一订单的消息发送到同一分区
        CompletableFuture<SendResult<String, OrderMessage>> future = 
                kafkaTemplate.send(orderTopic, orderId, orderMessage);
        
        // 添加回调处理
        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("订单消息异步发送失败: orderId={}, error={}", orderId, ex.getMessage(), ex);
            } else {
                RecordMetadata metadata = result.getRecordMetadata();
                log.info("订单消息异步发送成功: orderId={}, partition={}, offset={}", 
                        orderId, metadata.partition(), metadata.offset());
            }
        });
        
        return future;
    }

    /**
     * 发送订单消息（带回调）
     * <p>
     * 异步发送消息，通过回调函数处理发送结果
     * </p>
     *
     * @param orderMessage 订单消息，不能为null
     * @param callback     发送结果回调，成功时result不为null且exception为null，
     *                     失败时result为null且exception不为null
     */
    public void sendWithCallback(OrderMessage orderMessage, 
            SendMessageCallback callback) {
        Objects.requireNonNull(orderMessage, "orderMessage不能为空");
        
        // 生成消息ID
        if (StringUtils.isBlank(orderMessage.getMessageId())) {
            orderMessage.setMessageId(JsonUtils.generateMessageId(
                    orderMessage.getOrderId(), orderMessage.getVersion()));
        }
        
        String orderId = orderMessage.getOrderId();
        log.info("发送订单消息（带回调）: orderId={}, messageId={}, status={}", 
                orderId, orderMessage.getMessageId(), orderMessage.getStatus());
        
        // 使用订单ID作为Key
        CompletableFuture<SendResult<String, OrderMessage>> future = 
                kafkaTemplate.send(orderTopic, orderId, orderMessage);
        
        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("订单消息发送失败: orderId={}, error={}", orderId, ex.getMessage(), ex);
                if (callback != null) {
                    callback.onFailure(orderMessage, ex);
                }
            } else {
                RecordMetadata metadata = result.getRecordMetadata();
                log.info("订单消息发送成功: orderId={}, partition={}, offset={}", 
                        orderId, metadata.partition(), metadata.offset());
                if (callback != null) {
                    callback.onSuccess(orderMessage, result);
                }
            }
        });
    }

    /**
     * 发送消息到指定分区
     * <p>
     * 用于需要精确控制消息分区的场景
     * </p>
     *
     * @param orderMessage 订单消息，不能为null
     * @param partition    分区号，必须大于等于0
     * @return 发送结果
     */
    public SendResult<String, OrderMessage> sendToPartition(OrderMessage orderMessage, int partition) {
        Objects.requireNonNull(orderMessage, "orderMessage不能为空");
        
        if (partition < 0) {
            throw new IllegalArgumentException("分区号必须大于等于0");
        }
        
        // 生成消息ID
        if (StringUtils.isBlank(orderMessage.getMessageId())) {
            orderMessage.setMessageId(JsonUtils.generateMessageId(
                    orderMessage.getOrderId(), orderMessage.getVersion()));
        }
        
        String orderId = orderMessage.getOrderId();
        log.info("发送订单消息到指定分区: orderId={}, partition={}, messageId={}", 
                orderId, partition, orderMessage.getMessageId());
        
        try {
            CompletableFuture<SendResult<String, OrderMessage>> future = 
                    kafkaTemplate.send(orderTopic, partition, orderId, orderMessage);
            
            SendResult<String, OrderMessage> result = future.get();
            
            RecordMetadata metadata = result.getRecordMetadata();
            log.info("订单消息发送成功: orderId={}, partition={}, offset={}", 
                    orderId, metadata.partition(), metadata.offset());
            
            return result;
        } catch (Exception e) {
            log.error("订单消息发送失败: orderId={}, partition={}, error={}", 
                    orderId, partition, e.getMessage(), e);
            throw new RuntimeException("订单消息发送失败: " + e.getMessage(), e);
        }
    }

    /**
     * 消息发送回调接口
     */
    public interface SendMessageCallback {
        
        /**
         * 发送成功回调
         *
         * @param orderMessage 发送成功的消息
         * @param result       发送结果
         */
        void onSuccess(OrderMessage orderMessage, SendResult<String, OrderMessage> result);
        
        /**
         * 发送失败回调
         *
         * @param orderMessage 发送失败的消息
         * @param exception    失败异常
         */
        void onFailure(OrderMessage orderMessage, Throwable exception);
    }
}
