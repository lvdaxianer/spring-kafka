package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.ShippingMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 物流服务测试
 * 面试题4：物流通知（消息驱动）
 *
 * @author lvdaxianer
 */
class ShippingServiceTest {

    private ShippingService shippingService;

    @BeforeEach
    void setUp() {
        shippingService = new ShippingService();
        // 创建发货单
        shippingService.createShipping("ORDER-001", "SF");
    }

    /**
     * 测试创建发货单
     */
    @Test
    void testCreateShipping() {
        // 创建发货单
        String shippingId = shippingService.createShipping("ORDER-002", "JD");

        // 验证结果
        assertNotNull(shippingId);
        assertTrue(shippingId.startsWith("SHIP-"));
        
        // 验证物流信息
        ShippingService.ShippingData shipping = shippingService.getShippingInfo("ORDER-002");
        assertNotNull(shipping);
        assertEquals("JD", shipping.getCarrier());
        assertEquals(ShippingMessage.STATUS_CREATED, shipping.getStatus());
    }

    /**
     * 测试物流状态更新 - 从创建到发货
     */
    @Test
    void testProcessShippingUpdate_CreatedToShipped() {
        // 准备物流消息
        ShippingMessage message = createShippingMessage("ORDER-001", 
                ShippingMessage.STATUS_SHIPPED, 1L);

        // 执行测试
        boolean result = shippingService.processShippingUpdate(message);

        // 验证结果
        assertTrue(result);
        
        ShippingService.ShippingData shipping = shippingService.getShippingInfo("ORDER-001");
        assertEquals(ShippingMessage.STATUS_SHIPPED, shipping.getStatus());
    }

    /**
     * 测试物流状态更新 - 从发货到运输中
     */
    @Test
    void testProcessShippingUpdate_InTransit() {
        // 先设置为发货状态
        shippingService.processShippingUpdate(createShippingMessage("ORDER-001", 
                ShippingMessage.STATUS_SHIPPED, 1L));

        // 更新为运输中
        ShippingMessage message = createShippingMessage("ORDER-001", 
                ShippingMessage.STATUS_IN_TRANSIT, 2L);
        message.setCurrentLocation("上海分拨中心");

        boolean result = shippingService.processShippingUpdate(message);

        // 验证结果
        assertTrue(result);
        
        ShippingService.ShippingData shipping = shippingService.getShippingInfo("ORDER-001");
        assertEquals(ShippingMessage.STATUS_IN_TRANSIT, shipping.getStatus());
        assertEquals("上海分拨中心", shipping.getCurrentLocation());
    }

    /**
     * 测试物流状态更新 - 从运输中到已送达
     */
    @Test
    void testProcessShippingUpdate_Delivered() {
        // 设置为运输中
        shippingService.processShippingUpdate(createShippingMessage("ORDER-001", 
                ShippingMessage.STATUS_IN_TRANSIT, 1L));

        // 更新为已送达
        ShippingMessage message = createShippingMessage("ORDER-001", 
                ShippingMessage.STATUS_DELIVERED, 2L);

        boolean result = shippingService.processShippingUpdate(message);

        // 验证结果
        assertTrue(result);
        
        ShippingService.ShippingData shipping = shippingService.getShippingInfo("ORDER-001");
        assertEquals(ShippingMessage.STATUS_DELIVERED, shipping.getStatus());
    }

    /**
     * 测试版本号过低 - 忽略旧消息
     */
    @Test
    void testProcessShippingUpdate_OldVersion() {
        // 当前版本是1
        shippingService.processShippingUpdate(createShippingMessage("ORDER-001", 
                ShippingMessage.STATUS_SHIPPED, 1L));

        // 尝试用旧版本更新（版本0）
        ShippingMessage message = createShippingMessage("ORDER-001", 
                ShippingMessage.STATUS_IN_TRANSIT, 0L);

        boolean result = shippingService.processShippingUpdate(message);

        // 验证结果 - 旧版本应该被忽略
        assertTrue(result);
        
        // 状态应该还是SHIPPED
        ShippingService.ShippingData shipping = shippingService.getShippingInfo("ORDER-001");
        assertEquals(ShippingMessage.STATUS_SHIPPED, shipping.getStatus());
    }

    /**
     * 测试发货单不存在
     */
    @Test
    void testProcessShippingUpdate_NotFound() {
        // 准备物流消息（订单不存在）
        ShippingMessage message = createShippingMessage("ORDER-999", 
                ShippingMessage.STATUS_SHIPPED, 1L);

        // 执行测试
        boolean result = shippingService.processShippingUpdate(message);

        // 验证结果
        assertFalse(result);
    }

    /**
     * 测试获取物流信息
     */
    @Test
    void testGetShippingInfo() {
        // 获取存在的物流信息
        ShippingService.ShippingData shipping = shippingService.getShippingInfo("ORDER-001");
        
        assertNotNull(shipping);
        assertEquals("ORDER-001", shipping.getOrderId());
        assertEquals("SF", shipping.getCarrier());

        // 获取不存在的物流信息
        ShippingService.ShippingData notFound = shippingService.getShippingInfo("ORDER-999");
        assertNull(notFound);
    }

    /**
     * 测试物流失败状态
     */
    @Test
    void testProcessShippingUpdate_Failed() {
        // 物流失败
        ShippingMessage message = createShippingMessage("ORDER-001", 
                ShippingMessage.STATUS_FAILED, 1L);

        boolean result = shippingService.processShippingUpdate(message);

        // 验证结果
        assertTrue(result);
        
        ShippingService.ShippingData shipping = shippingService.getShippingInfo("ORDER-001");
        assertEquals(ShippingMessage.STATUS_FAILED, shipping.getStatus());
    }

    // 辅助方法：创建物流消息
    private ShippingMessage createShippingMessage(String orderId, String status, Long version) {
        ShippingMessage message = new ShippingMessage();
        message.setOrderId(orderId);
        message.setShippingId("SHIP-" + System.currentTimeMillis());
        message.setCarrier("SF");
        message.setTrackingNumber("SF1234567890");
        message.setShippingStatus(status);
        message.setVersion(version);
        message.setShippedTime(LocalDateTime.now());
        message.setEstimatedDelivery(LocalDateTime.now().plusDays(3));
        return message;
    }
}
