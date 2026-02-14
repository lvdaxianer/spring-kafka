package com.ecommerce.kafka.consumer;

import com.ecommerce.kafka.model.InventoryMessage;
import com.ecommerce.kafka.service.InventoryService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * 库存消息消费者
 * 实现面试题2：库存扣减场景
 * 使用乐观锁保证库存不超卖
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Component
public class InventoryMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryMessageConsumer.class);

    private final InventoryService inventoryService;

    public InventoryMessageConsumer(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    /**
     * 消费库存消息
     * 处理库存扣减、解锁等操作
     */
    @KafkaListener(
            topics = "${app.kafka.topic.inventory:ecommerce-inventory}",
            groupId = "${spring.kafka.consumer.group-id:inventory-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, InventoryMessage> record, 
            Acknowledgment acknowledgment) {
        
        InventoryMessage message = record.value();
        
        log.info("收到库存消息: productId={}, operation={}, orderId={}", 
                message.getProductId(), message.getOperationType(), message.getOrderId());

        try {
            boolean success;
            
            switch (message.getOperationType()) {
                case InventoryMessage.OP_DEDUCT:
                    success = inventoryService.deductInventory(
                            message.getProductId(),
                            message.getQuantity(),
                            message.getOrderId(),
                            message.getVersion()
                    );
                    break;
                    
                case InventoryMessage.OP_RESTORE:
                    success = inventoryService.rollbackInventory(
                            message.getProductId(),
                            message.getQuantity(),
                            message.getOrderId()
                    );
                    break;
                    
                case InventoryMessage.OP_LOCK:
                    success = inventoryService.lockInventory(
                            message.getProductId(),
                            message.getQuantity(),
                            message.getOrderId()
                    );
                    break;
                    
                case InventoryMessage.OP_UNLOCK:
                    success = inventoryService.unlockInventory(
                            message.getProductId(),
                            message.getQuantity(),
                            message.getOrderId()
                    );
                    break;
                    
                default:
                    log.error("未知的库存操作: operation={}", message.getOperationType());
                    success = false;
            }

            if (success) {
                log.info("库存消息处理成功: productId={}, operation={}", 
                        message.getProductId(), message.getOperationType());
                acknowledgment.acknowledge();
            } else {
                log.error("库存消息处理失败: productId={}, operation={}", 
                        message.getProductId(), message.getOperationType());
            }

        } catch (Exception e) {
            log.error("库存消息处理异常: productId={}, error={}", 
                    message.getProductId(), e.getMessage(), e);
        }
    }
}
