package com.ecommerce.kafka.consumer;

import com.ecommerce.kafka.model.PaymentMessage;
import com.ecommerce.kafka.service.PaymentService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * 支付消息消费者
 * 实现面试题3：支付回调场景
 * 处理第三方支付平台的回调通知
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Component
public class PaymentMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentMessageConsumer.class);

    private final PaymentService paymentService;

    public PaymentMessageConsumer(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    /**
     * 消费支付消息
     * 处理支付成功、失败等回调
     */
    @KafkaListener(
            topics = "${app.kafka.topic.payment:ecommerce-payment}",
            groupId = "${spring.kafka.consumer.group-id:payment-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, PaymentMessage> record, 
            Acknowledgment acknowledgment) {
        
        PaymentMessage message = record.value();
        
        log.info("收到支付消息: orderId={}, paymentId={}, status={}", 
                message.getOrderId(), message.getPaymentId(), message.getPaymentStatus());

        try {
            // 处理支付回调
            boolean success = paymentService.processPaymentCallback(message);

            if (success) {
                log.info("支付消息处理成功: orderId={}, status={}", 
                        message.getOrderId(), message.getPaymentStatus());
                acknowledgment.acknowledge();
            } else {
                log.error("支付消息处理失败: orderId={}", message.getOrderId());
            }

        } catch (Exception e) {
            log.error("支付消息处理异常: orderId={}, error={}", 
                    message.getOrderId(), e.getMessage(), e);
        }
    }
}
