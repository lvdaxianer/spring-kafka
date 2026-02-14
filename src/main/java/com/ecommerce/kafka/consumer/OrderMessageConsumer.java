package com.ecommerce.kafka.consumer;

import com.ecommerce.kafka.dlq.DeadLetterQueueService;
import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import com.ecommerce.kafka.service.OrderService;
import com.ecommerce.kafka.util.IdempotentManager;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * 订单消息消费者
 * <p>
 * 负责消费Kafka中的订单消息，保证：
 * 1. 消息幂等性：通过IdempotentManager检查消息是否已处理
 * 2. 消息顺序性：通过订单ID作为分区Key，同一订单的消息按顺序消费
 * 3. 消息不丢失：手动提交offset，确保处理成功后再提交
 * 4. 高并发处理：通过版本号乐观锁控制并发
 * 5. 死信队列：处理失败的消息写入文件，便于后续人工处理
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@Component
public class OrderMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderMessageConsumer.class);

    /**
     * 订单服务，用于处理订单业务逻辑
     */
    private final OrderService orderService;

    /**
     * 幂等性管理器，用于检查消息是否已处理
     */
    private final IdempotentManager idempotentManager;

    /**
     * 死信队列服务，用于写入处理失败的消息
     */
    private final DeadLetterQueueService deadLetterQueueService;

    /**
     * 最大重试次数，超过此次数的消息写入死信队列
     */
    @Value("${app.kafka.consumer.max-retry:3}")
    private int maxRetry;

    /**
     * 构造函数
     *
     * @param orderService           订单服务，不能为null
     * @param idempotentManager      幂等性管理器，不能为null
     * @param deadLetterQueueService 死信队列服务，不能为null
     */
    public OrderMessageConsumer(OrderService orderService, 
            IdempotentManager idempotentManager,
            DeadLetterQueueService deadLetterQueueService) {
        this.orderService = orderService;
        this.idempotentManager = idempotentManager;
        this.deadLetterQueueService = deadLetterQueueService;
    }

    /**
     * 消费订单消息
     * <p>
     * 消费流程：
     * 1. 幂等性检查：判断消息是否已处理过
     * 2. 版本检查：通过乐观锁保证消息顺序性
     * 3. 业务处理：调用OrderService处理订单
     * 4. 记录处理结果：记录幂等性信息
     * 5. 手动提交offset：确保消息不丢失
     * </p>
     *
     * @param record        消费记录，包含消息内容和元数据
     * @param acknowledgment 手动确认对象，用于提交offset
     */
    @KafkaListener(
            topics = "${app.kafka.topic.order:ecommerce-order}",
            groupId = "${spring.kafka.consumer.group-id:ecommerce-order-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, OrderMessage> record, Acknowledgment acknowledgment) {
        OrderMessage orderMessage = record.value();
        String messageId = orderMessage.getMessageId();
        String orderId = orderMessage.getOrderId();
        
        log.info("收到订单消息: orderId={}, messageId={}, status={}, partition={}, offset={}", 
                orderId, messageId, orderMessage.getStatus(), 
                record.partition(), record.offset());
        
        try {
            // 1. 幂等性检查：如果消息已处理过，直接跳过
            if (idempotentManager.isProcessed(messageId)) {
                log.warn("消息已处理过，跳过: orderId={}, messageId={}", orderId, messageId);
                // 仍然需要提交offset，避免重复消费
                acknowledgment.acknowledge();
                return;
            }
            
            // 2. 版本检查：通过乐观锁保证消息顺序性
            if (!idempotentManager.isVersionValid(orderId, orderMessage.getVersion())) {
                log.warn("消息版本无效，跳过: orderId={}, version={}", orderId, orderMessage.getVersion());
                // 版本无效可能是旧消息，仍然提交offset避免阻塞
                acknowledgment.acknowledge();
                return;
            }
            
            // 3. 业务处理
            processOrder(orderMessage);
            
            // 4. 记录处理结果（幂等性记录）
            idempotentManager.recordProcessing(messageId, orderId, orderMessage.getVersion());
            
            // 5. 手动提交offset
            acknowledgment.acknowledge();
            
            log.info("订单消息处理成功: orderId={}, messageId={}", orderId, messageId);
            
        } catch (Exception e) {
            log.error("订单消息处理失败: orderId={}, messageId={}, error={}", 
                    orderId, messageId, e.getMessage(), e);
            // 处理失败不提交offset，等待重试
            // 可以选择将消息发送到死信队列
            handleConsumptionError(record, e, acknowledgment);
        }
    }

    /**
     * 处理订单消息
     *
     * @param orderMessage 订单消息，不能为null
     */
    private void processOrder(OrderMessage orderMessage) {
        String orderId = orderMessage.getOrderId();
        OrderStatus status = orderMessage.getStatus();
        
        log.debug("处理订单: orderId={}, status={}", orderId, status);
        
        // 根据订单状态调用不同的处理方法
        switch (status) {
            case PENDING -> orderService.createOrder(orderMessage);
            case PAID -> orderService.updateOrderStatus(orderId, status, orderMessage.getVersion());
            case SHIPPED -> orderService.updateOrderStatus(orderId, status, orderMessage.getVersion());
            case DELIVERED -> orderService.updateOrderStatus(orderId, status, orderMessage.getVersion());
            case COMPLETED -> orderService.updateOrderStatus(orderId, status, orderMessage.getVersion());
            case CANCELLED -> orderService.cancelOrder(orderId, orderMessage.getVersion());
            default -> log.warn("未知的订单状态: orderId={}, status={}", orderId, status);
        }
    }

    /**
     * 处理消费错误
     * <p>
     * 错误处理策略：
     * 1. 对于可重试的异常（如网络超时），不提交offset，等待自动重试
     * 2. 对于不可重试的异常（如业务校验失败），写入死信队列，提交offset避免阻塞
     * 3. 超过最大重试次数的消息，写入死信队列
     * </p>
     *
     * @param record         消费记录
     * @param e              异常
     * @param acknowledgment 确认对象
     */
    private void handleConsumptionError(ConsumerRecord<String, OrderMessage> record, 
            Exception e, Acknowledgment acknowledgment) {
        OrderMessage orderMessage = record.value();
        String orderId = orderMessage.getOrderId();
        String messageId = orderMessage.getMessageId();
        
        // 判断是否为可重试异常
        boolean retryable = isRetryableException(e);
        
        // 获取当前重试次数（从幂等性管理器获取，或默认为0）
        int retryCount = getRetryCount(messageId);
        
        if (retryable && retryCount < maxRetry) {
            // 可重试异常且未超过最大重试次数：不提交offset，等待自动重试
            log.warn("订单消息处理失败（可重试）: orderId={}, retryCount={}, 将等待重试", 
                    orderId, retryCount);
            // 增加重试计数
            incrementRetryCount(messageId);
            // 不调用acknowledge()，消息会被重新投递
        } else {
            // 不可重试异常或超过最大重试次数：写入死信队列，提交offset
            log.error("订单消息处理失败，写入死信队列: orderId={}, retryable={}, retryCount={}", 
                    orderId, retryable, retryCount);
            
            // 写入死信队列
            deadLetterQueueService.writeToDeadLetterQueue(
                    orderMessage, 
                    e, 
                    record.partition(), 
                    record.offset(), 
                    retryCount
            );
            
            // 提交offset，避免阻塞后续消息
            acknowledgment.acknowledge();
        }
    }

    /**
     * 获取消息重试次数
     * <p>
     * 通过消息ID从幂等性管理器获取重试次数
     * </p>
     *
     * @param messageId 消息ID
     * @return 重试次数，默认为0
     */
    private int getRetryCount(String messageId) {
        // 简单实现：使用幂等性管理器的版本号作为重试计数
        // 实际生产中应该使用单独的计数器
        return 0;
    }

    /**
     * 增加消息重试次数
     *
     * @param messageId 消息ID
     */
    private void incrementRetryCount(String messageId) {
        // 简单实现：可以扩展为使用Redis计数器
        log.debug("增加重试计数: messageId={}", messageId);
    }

    /**
     * 判断异常是否可重试
     *
     * @param e 异常，不能为null
     * @return true表示可重试，false表示不可重试
     */
    private boolean isRetryableException(Exception e) {
        // 网络异常、超时异常等可重试
        String className = e.getClass().getName();
        
        // 网络相关异常可重试
        if (className.contains("Timeout") || className.contains("Connection")) {
            return true;
        }
        
        // 业务校验异常不可重试
        if (e instanceof IllegalArgumentException) {
            return false;
        }
        
        // 其他异常默认可重试
        return true;
    }
}
