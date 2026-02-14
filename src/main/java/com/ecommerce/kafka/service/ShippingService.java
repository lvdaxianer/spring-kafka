package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.ShippingMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 物流服务
 * 实现面试题4：物流通知场景
 * 处理订单发货、物流跟踪等
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class ShippingService {

    private static final Logger log = LoggerFactory.getLogger(ShippingService.class);

    private final Map<String, ShippingData> shippingStore = new ConcurrentHashMap<>();

    /**
     * 物流数据
     */
    static class ShippingData {
        private String orderId;
        private String shippingId;
        private String carrier;
        private String trackingNumber;
        private String status;
        private String currentLocation;
        private LocalDateTime shippedTime;
        private LocalDateTime estimatedDelivery;
        private Long version;

        public ShippingData(String orderId, String shippingId, String carrier,
                String trackingNumber, String status, String currentLocation,
                LocalDateTime shippedTime, LocalDateTime estimatedDelivery, Long version) {
            this.orderId = orderId;
            this.shippingId = shippingId;
            this.carrier = carrier;
            this.trackingNumber = trackingNumber;
            this.status = status;
            this.currentLocation = currentLocation;
            this.shippedTime = shippedTime;
            this.estimatedDelivery = estimatedDelivery;
            this.version = version;
        }

        public String getOrderId() {
            return orderId;
        }

        public String getShippingId() {
            return shippingId;
        }

        public String getCarrier() {
            return carrier;
        }

        public String getTrackingNumber() {
            return trackingNumber;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(String status) {
            this.status = status;
        }

        public String getCurrentLocation() {
            return currentLocation;
        }

        public void setCurrentLocation(String currentLocation) {
            this.currentLocation = currentLocation;
        }

        public LocalDateTime getShippedTime() {
            return shippedTime;
        }

        public LocalDateTime getEstimatedDelivery() {
            return estimatedDelivery;
        }

        public Long getVersion() {
            return version;
        }

        public void setVersion(Long version) {
            this.version = version;
        }
    }

    /**
     * 创建发货单
     */
    public String createShipping(String orderId, String carrier) {
        String shippingId = "SHIP-" + System.currentTimeMillis();
        String trackingNumber = generateTrackingNumber(carrier);
        
        ShippingData shipping = new ShippingData(
                orderId,
                shippingId,
                carrier,
                trackingNumber,
                ShippingMessage.STATUS_CREATED,
                null,
                LocalDateTime.now(),
                LocalDateTime.now().plusDays(3),
                0L
        );
        
        shippingStore.put(orderId, shipping);
        
        log.info("创建发货单: orderId={}, shippingId={}, trackingNumber={}", 
                orderId, shippingId, trackingNumber);
        
        return shippingId;
    }

    /**
     * 处理物流状态更新
     * 使用消息驱动处理物流状态变更
     *
     * @param shippingMessage 物流消息
     * @return 处理结果
     */
    public boolean processShippingUpdate(ShippingMessage shippingMessage) {
        
        String orderId = shippingMessage.getOrderId();
        Long version = shippingMessage.getVersion();
        
        log.info("处理物流更新: orderId={}, status={}, version={}", 
                orderId, shippingMessage.getShippingStatus(), version);

        ShippingData existing = shippingStore.get(orderId);
        
        if (existing == null) {
            log.warn("发货单不存在: orderId={}", orderId);
            return false;
        }

        // 验证版本号，防止乱序
        if (version != null && version <= existing.getVersion()) {
            log.warn("物流消息版本过低: orderId={}, messageVersion={}, storedVersion={}", 
                    orderId, version, existing.getVersion());
            return true;
        }

        // 更新物流状态
        existing.setStatus(shippingMessage.getShippingStatus());
        existing.setCurrentLocation(shippingMessage.getCurrentLocation());
        existing.setVersion(version);
        
        shippingStore.put(orderId, existing);
        
        log.info("物流状态更新成功: orderId={}, status={}, location={}", 
                orderId, shippingMessage.getShippingStatus(), 
                shippingMessage.getCurrentLocation());
        
        return true;
    }

    /**
     * 生成运单号
     */
    private String generateTrackingNumber(String carrier) {
        String prefix = carrier.substring(0, Math.min(2, carrier.length())).toUpperCase();
        return prefix + System.currentTimeMillis();
    }

    /**
     * 获取物流信息
     */
    public ShippingData getShippingInfo(String orderId) {
        return shippingStore.get(orderId);
    }
}
