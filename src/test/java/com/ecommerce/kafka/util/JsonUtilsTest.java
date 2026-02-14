package com.ecommerce.kafka.util;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import com.fasterxml.jackson.core.type.TypeReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * JsonUtils工具类测试
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@DisplayName("JsonUtils工具类测试")
class JsonUtilsTest {

    @Test
    @DisplayName("对象转JSON-成功")
    void testToJson_Success() {
        OrderMessage order = createTestOrder();
        String json = JsonUtils.toJson(order);
        
        assertNotNull(json);
        assertTrue(json.contains("ORDER-001"));
        assertTrue(json.contains("PENDING"));
    }

    @Test
    @DisplayName("对象转JSON-null对象")
    void testToJson_Null() {
        String json = JsonUtils.toJson(null);
        assertNull(json);
    }

    @Test
    @DisplayName("对象转格式化JSON-成功")
    void testToPrettyJson_Success() {
        OrderMessage order = createTestOrder();
        String json = JsonUtils.toPrettyJson(order);
        
        assertNotNull(json);
        assertTrue(json.contains("\n"));
        assertTrue(json.contains("ORDER-001"));
    }

    @Test
    @DisplayName("JSON转对象-成功")
    void testFromJson_Success() {
        String json = "{\"orderId\":\"ORDER-001\",\"userId\":\"USER-001\",\"status\":\"PENDING\",\"version\":1}";
        OrderMessage order = JsonUtils.fromJson(json, OrderMessage.class);
        
        assertNotNull(order);
        assertEquals("ORDER-001", order.getOrderId());
        assertEquals("USER-001", order.getUserId());
        assertEquals(OrderStatus.PENDING, order.getStatus());
        assertEquals(1, order.getVersion());
    }

    @Test
    @DisplayName("JSON转对象-空字符串")
    void testFromJson_EmptyString() {
        OrderMessage order = JsonUtils.fromJson("", OrderMessage.class);
        assertNull(order);
    }

    @Test
    @DisplayName("JSON转对象-null")
    void testFromJson_Null() {
        OrderMessage order = JsonUtils.fromJson(null, OrderMessage.class);
        assertNull(order);
    }

    @Test
    @DisplayName("JSON转对象-无效JSON")
    void testFromJson_InvalidJson() {
        OrderMessage order = JsonUtils.fromJson("invalid json", OrderMessage.class);
        assertNull(order);
    }

    @Test
    @DisplayName("JSON转复杂类型-List")
    void testFromJson_List() {
        String json = "[\"a\",\"b\",\"c\"]";
        List<String> list = JsonUtils.fromJson(json, new TypeReference<List<String>>() {});
        
        assertNotNull(list);
        assertEquals(3, list.size());
        assertEquals(Arrays.asList("a", "b", "c"), list);
    }

    @Test
    @DisplayName("JSON转复杂类型-Map")
    void testFromJson_Map() {
        String json = "{\"key1\":\"value1\",\"key2\":\"value2\"}";
        Map<String, String> map = JsonUtils.fromJson(json, new TypeReference<Map<String, String>>() {});
        
        assertNotNull(map);
        assertEquals(2, map.size());
        assertEquals("value1", map.get("key1"));
        assertEquals("value2", map.get("key2"));
    }

    @Test
    @DisplayName("深拷贝-成功")
    void testDeepCopy_Success() {
        OrderMessage original = createTestOrder();
        OrderMessage copy = JsonUtils.deepCopy(original, OrderMessage.class);
        
        assertNotNull(copy);
        assertEquals(original.getOrderId(), copy.getOrderId());
        assertEquals(original.getUserId(), copy.getUserId());
        assertNotSame(original, copy);
    }

    @Test
    @DisplayName("深拷贝-null对象")
    void testDeepCopy_Null() {
        OrderMessage copy = JsonUtils.deepCopy(null, OrderMessage.class);
        assertNull(copy);
    }

    @Test
    @DisplayName("判断有效JSON-有效")
    void testIsValidJson_Valid() {
        assertTrue(JsonUtils.isValidJson("{\"name\":\"test\"}"));
        assertTrue(JsonUtils.isValidJson("[1,2,3]"));
        assertTrue(JsonUtils.isValidJson("\"string\""));
        assertTrue(JsonUtils.isValidJson("123"));
        assertTrue(JsonUtils.isValidJson("true"));
    }

    @Test
    @DisplayName("判断有效JSON-无效")
    void testIsValidJson_Invalid() {
        assertFalse(JsonUtils.isValidJson(null));
        assertFalse(JsonUtils.isValidJson(""));
        assertFalse(JsonUtils.isValidJson("   "));
        assertFalse(JsonUtils.isValidJson("invalid"));
        assertFalse(JsonUtils.isValidJson("{invalid}"));
    }

    @Test
    @DisplayName("生成消息ID")
    void testGenerateMessageId() {
        String messageId = JsonUtils.generateMessageId("ORDER-001", 1);
        
        assertNotNull(messageId);
        assertTrue(messageId.startsWith("ORDER-001_1_"));
    }

    @Test
    @DisplayName("生成消息ID-null orderId抛出异常")
    void testGenerateMessageId_NullOrderId() {
        assertThrows(NullPointerException.class, () -> JsonUtils.generateMessageId(null, 1));
    }

    @Test
    @DisplayName("生成消息ID-null version抛出异常")
    void testGenerateMessageId_NullVersion() {
        assertThrows(NullPointerException.class, () -> JsonUtils.generateMessageId("ORDER-001", null));
    }

    @Test
    @DisplayName("获取ObjectMapper")
    void testGetObjectMapper() {
        assertNotNull(JsonUtils.getObjectMapper());
    }

    private OrderMessage createTestOrder() {
        OrderMessage order = new OrderMessage();
        order.setOrderId("ORDER-001");
        order.setUserId("USER-001");
        order.setProductId("PRODUCT-001");
        order.setProductName("测试商品");
        order.setQuantity(1);
        order.setAmount(10000L);
        order.setStatus(OrderStatus.PENDING);
        order.setMessageId("MSG-001");
        return order;
    }
}
