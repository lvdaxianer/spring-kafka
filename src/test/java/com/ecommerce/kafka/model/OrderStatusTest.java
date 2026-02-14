package com.ecommerce.kafka.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * OrderStatus枚举测试类
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@DisplayName("OrderStatus枚举测试")
class OrderStatusTest {

    @Test
    @DisplayName("根据状态码获取订单状态-正常")
    void testFromCode_Success() {
        assertEquals(OrderStatus.PENDING, OrderStatus.fromCode(1));
        assertEquals(OrderStatus.PAID, OrderStatus.fromCode(2));
        assertEquals(OrderStatus.SHIPPED, OrderStatus.fromCode(3));
        assertEquals(OrderStatus.DELIVERED, OrderStatus.fromCode(4));
        assertEquals(OrderStatus.COMPLETED, OrderStatus.fromCode(5));
        assertEquals(OrderStatus.CANCELLED, OrderStatus.fromCode(99));
    }

    @Test
    @DisplayName("根据状态码获取订单状态-不存在")
    void testFromCode_NotFound() {
        assertNull(OrderStatus.fromCode(0));
        assertNull(OrderStatus.fromCode(100));
        assertNull(OrderStatus.fromCode(-1));
    }

    @Test
    @DisplayName("状态转换-PENDING可转换到PAID")
    void testCanTransitionTo_PendingToPaid() {
        assertTrue(OrderStatus.PENDING.canTransitionTo(OrderStatus.PAID));
    }

    @Test
    @DisplayName("状态转换-PENDING可转换到CANCELLED")
    void testCanTransitionTo_PendingToCancelled() {
        assertTrue(OrderStatus.PENDING.canTransitionTo(OrderStatus.CANCELLED));
    }

    @Test
    @DisplayName("状态转换-PAID可转换到SHIPPED")
    void testCanTransitionTo_PaidToShipped() {
        assertTrue(OrderStatus.PAID.canTransitionTo(OrderStatus.SHIPPED));
    }

    @Test
    @DisplayName("状态转换-PAID可转换到CANCELLED")
    void testCanTransitionTo_PaidToCancelled() {
        assertTrue(OrderStatus.PAID.canTransitionTo(OrderStatus.CANCELLED));
    }

    @Test
    @DisplayName("状态转换-SHIPPED可转换到DELIVERED")
    void testCanTransitionTo_ShippedToDelivered() {
        assertTrue(OrderStatus.SHIPPED.canTransitionTo(OrderStatus.DELIVERED));
    }

    @Test
    @DisplayName("状态转换-DELIVERED可转换到COMPLETED")
    void testCanTransitionTo_DeliveredToCompleted() {
        assertTrue(OrderStatus.DELIVERED.canTransitionTo(OrderStatus.COMPLETED));
    }

    @Test
    @DisplayName("状态转换-CANCELLED不可转换")
    void testCanTransitionTo_CancelledCannotTransition() {
        assertFalse(OrderStatus.CANCELLED.canTransitionTo(OrderStatus.PENDING));
        assertFalse(OrderStatus.CANCELLED.canTransitionTo(OrderStatus.PAID));
    }

    @Test
    @DisplayName("状态转换-COMPLETED不可转换")
    void testCanTransitionTo_CompletedCannotTransition() {
        assertFalse(OrderStatus.COMPLETED.canTransitionTo(OrderStatus.PENDING));
        assertFalse(OrderStatus.COMPLETED.canTransitionTo(OrderStatus.CANCELLED));
    }

    @Test
    @DisplayName("状态转换-非法转换")
    void testCanTransitionTo_IllegalTransition() {
        // PENDING不能直接跳到SHIPPED
        assertFalse(OrderStatus.PENDING.canTransitionTo(OrderStatus.SHIPPED));
        // PENDING不能直接跳到DELIVERED
        assertFalse(OrderStatus.PENDING.canTransitionTo(OrderStatus.DELIVERED));
        // PENDING不能直接跳到COMPLETED
        assertFalse(OrderStatus.PENDING.canTransitionTo(OrderStatus.COMPLETED));
    }

    @Test
    @DisplayName("状态转换-目标为null")
    void testCanTransitionTo_NullTarget() {
        assertFalse(OrderStatus.PENDING.canTransitionTo(null));
    }

    @Test
    @DisplayName("获取状态码和描述")
    void testGetCodeAndDesc() {
        assertEquals(1, OrderStatus.PENDING.getCode());
        assertEquals("待支付", OrderStatus.PENDING.getDesc());
        assertEquals(99, OrderStatus.CANCELLED.getCode());
        assertEquals("已取消", OrderStatus.CANCELLED.getDesc());
    }
}
