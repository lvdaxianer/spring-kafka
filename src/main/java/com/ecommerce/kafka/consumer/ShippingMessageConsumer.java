package com.ecommerce.kafka.consumer;

import com.ecommerce.kafka.model.ShippingMessage;
import com.ecommerce.kafka.service.ShippingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * 物流消息消费者
 * 实现面试题4：物流通知场景
 * 处理订单发货、物流跟踪等
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Component
public class ShippingMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(ShippingMessageConsumer.class);

    private final ShippingService shippingService;

    public ShippingMessageConsumer(ShippingService shippingService) {
        this.shippingService = shippingService;
    }

    /**
     * 消费物流消息
     * 处理物流状态更新
     */
    @KafkaListener(
            topics = "${app.kafka.topic.shipping:ecommerce-shipping}",
            groupId = "${spring.kafka.consumer.group-id:shipping-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, ShippingMessage> record, 
            Acknowledgment acknowledgment) {
        
        ShippingMessage message = record.value();
        
        log.info("收到物流消息: orderId={}, shippingId={}, status={}", 
                message.getOrderId(), message.getShippingId(), message.getShippingStatus());

        try {
            // 处理物流状态更新
            boolean success = shippingService.processShippingUpdate(message);

            if (success) {
                log.info("物流消息处理成功: orderId={}, status={}", 
                        message.getOrderId(), message.getShippingStatus());
                acknowledgment.acknowledge();
            } else {
                log.error("物流消息处理失败: orderId={}", message.getOrderId());
            }

        } catch (Exception e) {
            log.error("物流消息处理异常: orderId={}, error={}", 
                    message.getOrderId(), e.getMessage(), e);
        }
    }
}
