package com.ecommerce.kafka.model;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;

/**
 * OrderMessage模型测试类
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@DisplayName("OrderMessage模型测试")
class OrderMessageTest {

    private OrderMessage orderMessage;

    @BeforeEach
    void setUp() {
        orderMessage = new OrderMessage();
        orderMessage.setOrderId("ORDER-001");
        orderMessage.setUserId("USER-001");
        orderMessage.setProductId("PRODUCT-001");
        orderMessage.setProductName("测试商品");
        orderMessage.setQuantity(1);
        orderMessage.setAmount(10000L);
        orderMessage.setStatus(OrderStatus.PENDING);
    }

    @Test
    @DisplayName("创建订单消息-默认值")
    void testCreateOrderMessage_DefaultValues() {
        OrderMessage msg = new OrderMessage();
        assertNotNull(msg.getCreateTime());
        assertNotNull(msg.getUpdateTime());
        assertEquals(1, msg.getVersion());
    }

    @Test
    @DisplayName("生成消息ID")
    void testGenerateMessageId() {
        orderMessage.generateMessageId();
        assertNotNull(orderMessage.getMessageId());
        assertTrue(orderMessage.getMessageId().startsWith("ORDER-001_1_"));
    }

    @Test
    @DisplayName("递增版本号")
    void testIncrementVersion() {
        int oldVersion = orderMessage.getVersion();
        LocalDateTime oldUpdateTime = orderMessage.getUpdateTime();
        
        orderMessage.incrementVersion();
        
        assertEquals(oldVersion + 1, orderMessage.getVersion());
        assertTrue(orderMessage.getUpdateTime().isAfter(oldUpdateTime) 
                || orderMessage.getUpdateTime().isEqual(oldUpdateTime));
    }

    @Test
    @DisplayName("equals和hashCode-相同messageId和orderId")
    void testEqualsAndHashCode_SameMessageId() {
        OrderMessage msg1 = new OrderMessage();
        msg1.setMessageId("MSG-001");
        msg1.setOrderId("ORDER-001");
        
        OrderMessage msg2 = new OrderMessage();
        msg2.setMessageId("MSG-001");
        msg2.setOrderId("ORDER-001");
        
        assertEquals(msg1, msg2);
        assertEquals(msg1.hashCode(), msg2.hashCode());
    }

    @Test
    @DisplayName("equals和hashCode-不同messageId")
    void testEqualsAndHashCode_DifferentMessageId() {
        OrderMessage msg1 = new OrderMessage();
        msg1.setMessageId("MSG-001");
        msg1.setOrderId("ORDER-001");
        
        OrderMessage msg2 = new OrderMessage();
        msg2.setMessageId("MSG-002");
        msg2.setOrderId("ORDER-001");
        
        assertNotEquals(msg1, msg2);
    }

    @Test
    @DisplayName("equals-同一对象")
    void testEquals_SameObject() {
        assertEquals(orderMessage, orderMessage);
    }

    @Test
    @DisplayName("equals-null")
    void testEquals_Null() {
        assertNotEquals(null, orderMessage);
    }

    @Test
    @DisplayName("equals-不同类型")
    void testEquals_DifferentType() {
        assertNotEquals("ORDER-001", orderMessage);
    }

    @Test
    @DisplayName("toString包含关键信息")
    void testToString() {
        String str = orderMessage.toString();
        assertTrue(str.contains("ORDER-001"));
        assertTrue(str.contains("USER-001"));
        assertTrue(str.contains("PRODUCT-001"));
        assertTrue(str.contains("PENDING"));
    }

    @Test
    @DisplayName("setter和getter")
    void testSetterGetter() {
        orderMessage.setMessageId("MSG-TEST");
        orderMessage.setVersion(5);
        orderMessage.setQuantity(10);
        orderMessage.setAmount(50000L);
        
        assertEquals("MSG-TEST", orderMessage.getMessageId());
        assertEquals(5, orderMessage.getVersion());
        assertEquals(10, orderMessage.getQuantity());
        assertEquals(50000L, orderMessage.getAmount());
    }
}
