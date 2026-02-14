package com.ecommerce.kafka.service;

import com.ecommerce.kafka.exception.OrderException;
import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import com.ecommerce.kafka.util.IdempotentManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * OrderService测试类
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@DisplayName("OrderService测试")
class OrderServiceTest {

    private OrderService orderService;
    private IdempotentManager idempotentManager;

    @BeforeEach
    void setUp() {
        idempotentManager = new IdempotentManager();
        orderService = new OrderServiceImpl(idempotentManager);
    }

    @Test
    @DisplayName("创建订单-成功")
    void testCreateOrder_Success() {
        OrderMessage order = createTestOrder("ORDER-001");
        
        boolean result = orderService.createOrder(order);
        
        assertTrue(result);
        assertTrue(orderService.existsOrder("ORDER-001"));
    }

    @Test
    @DisplayName("创建订单-订单已存在")
    void testCreateOrder_AlreadyExists() {
        OrderMessage order = createTestOrder("ORDER-001");
        orderService.createOrder(order);
        
        boolean result = orderService.createOrder(order);
        
        assertFalse(result);
    }

    @Test
    @DisplayName("创建订单-状态不是PENDING")
    void testCreateOrder_StatusNotPending() {
        OrderMessage order = createTestOrder("ORDER-001");
        order.setStatus(OrderStatus.PAID);
        
        assertThrows(OrderException.class, () -> orderService.createOrder(order));
    }

    @Test
    @DisplayName("创建订单-版本号不是1")
    void testCreateOrder_VersionNotOne() {
        OrderMessage order = createTestOrder("ORDER-001");
        order.setVersion(2);
        
        assertThrows(OrderException.class, () -> orderService.createOrder(order));
    }

    @Test
    @DisplayName("创建订单-参数为null")
    void testCreateOrder_NullOrder() {
        assertThrows(NullPointerException.class, () -> orderService.createOrder(null));
    }

    @Test
    @DisplayName("更新订单状态-PENDING到PAID")
    void testUpdateOrderStatus_PendingToPaid() {
        OrderMessage order = createTestOrder("ORDER-001");
        orderService.createOrder(order);
        
        boolean result = orderService.updateOrderStatus("ORDER-001", OrderStatus.PAID, 2);
        
        assertTrue(result);
        assertEquals(OrderStatus.PAID, orderService.getOrder("ORDER-001").getStatus());
        assertEquals(2, orderService.getOrder("ORDER-001").getVersion());
    }

    @Test
    @DisplayName("更新订单状态-完整流程")
    void testUpdateOrderStatus_FullFlow() {
        OrderMessage order = createTestOrder("ORDER-001");
        orderService.createOrder(order);
        
        // PENDING -> PAID
        assertTrue(orderService.updateOrderStatus("ORDER-001", OrderStatus.PAID, 2));
        // PAID -> SHIPPED
        assertTrue(orderService.updateOrderStatus("ORDER-001", OrderStatus.SHIPPED, 3));
        // SHIPPED -> DELIVERED
        assertTrue(orderService.updateOrderStatus("ORDER-001", OrderStatus.DELIVERED, 4));
        // DELIVERED -> COMPLETED
        assertTrue(orderService.updateOrderStatus("ORDER-001", OrderStatus.COMPLETED, 5));
        
        assertEquals(OrderStatus.COMPLETED, orderService.getOrder("ORDER-001").getStatus());
    }

    @Test
    @DisplayName("更新订单状态-订单不存在")
    void testUpdateOrderStatus_OrderNotFound() {
        assertThrows(OrderException.class, 
                () -> orderService.updateOrderStatus("ORDER-999", OrderStatus.PAID, 2));
    }

    @Test
    @DisplayName("更新订单状态-非法状态转换")
    void testUpdateOrderStatus_IllegalTransition() {
        OrderMessage order = createTestOrder("ORDER-001");
        orderService.createOrder(order);
        
        // PENDING不能直接跳到SHIPPED
        assertThrows(OrderException.class, 
                () -> orderService.updateOrderStatus("ORDER-001", OrderStatus.SHIPPED, 2));
    }

    @Test
    @DisplayName("更新订单状态-版本冲突")
    void testUpdateOrderStatus_VersionConflict() {
        OrderMessage order = createTestOrder("ORDER-001");
        orderService.createOrder(order);
        
        // 期望版本是2，但传入3
        assertThrows(OrderException.class, 
                () -> orderService.updateOrderStatus("ORDER-001", OrderStatus.PAID, 3));
    }

    @Test
    @DisplayName("取消订单-成功")
    void testCancelOrder_Success() {
        OrderMessage order = createTestOrder("ORDER-001");
        orderService.createOrder(order);
        
        boolean result = orderService.cancelOrder("ORDER-001", 2);
        
        assertTrue(result);
        assertEquals(OrderStatus.CANCELLED, orderService.getOrder("ORDER-001").getStatus());
    }

    @Test
    @DisplayName("取消订单-已发货不能取消")
    void testCancelOrder_CannotCancelAfterShipped() {
        OrderMessage order = createTestOrder("ORDER-001");
        orderService.createOrder(order);
        orderService.updateOrderStatus("ORDER-001", OrderStatus.PAID, 2);
        orderService.updateOrderStatus("ORDER-001", OrderStatus.SHIPPED, 3);
        
        assertThrows(OrderException.class, () -> orderService.cancelOrder("ORDER-001", 4));
    }

    @Test
    @DisplayName("查询订单-存在")
    void testGetOrder_Exists() {
        OrderMessage order = createTestOrder("ORDER-001");
        orderService.createOrder(order);
        
        OrderMessage found = orderService.getOrder("ORDER-001");
        
        assertNotNull(found);
        assertEquals("ORDER-001", found.getOrderId());
    }

    @Test
    @DisplayName("查询订单-不存在")
    void testGetOrder_NotExists() {
        assertNull(orderService.getOrder("ORDER-999"));
    }

    @Test
    @DisplayName("检查订单是否存在")
    void testExistsOrder() {
        assertFalse(orderService.existsOrder("ORDER-001"));
        
        orderService.createOrder(createTestOrder("ORDER-001"));
        
        assertTrue(orderService.existsOrder("ORDER-001"));
    }

    @Test
    @DisplayName("清空订单")
    void testClear() {
        OrderServiceImpl impl = (OrderServiceImpl) orderService;
        
        orderService.createOrder(createTestOrder("ORDER-001"));
        orderService.createOrder(createTestOrder("ORDER-002"));
        
        assertEquals(2, impl.getOrderCount());
        
        impl.clear();
        
        assertEquals(0, impl.getOrderCount());
    }

    private OrderMessage createTestOrder(String orderId) {
        OrderMessage order = new OrderMessage();
        order.setOrderId(orderId);
        order.setUserId("USER-001");
        order.setProductId("PRODUCT-001");
        order.setProductName("测试商品");
        order.setQuantity(1);
        order.setAmount(10000L);
        order.setStatus(OrderStatus.PENDING);
        order.setVersion(1);
        order.setMessageId("MSG-" + orderId);
        return order;
    }
}
