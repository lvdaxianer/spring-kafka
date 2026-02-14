package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.ProductMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 商品服务测试
 * 面试题10：商品数据同步
 *
 * @author lvdaxianer
 */
class ProductServiceTest {

    private ProductService productService;

    @BeforeEach
    void setUp() {
        productService = new ProductService();
    }

    /**
     * 测试创建商品
     */
    @Test
    void testProcessProductMessage_Create() {
        // 准备商品消息
        ProductMessage message = createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_ONLINE, 1L);

        // 执行测试
        boolean result = productService.processProductMessage(message);

        // 验证结果
        assertTrue(result);
        
        // 验证商品列表
        List<ProductService.ProductData> products = 
                productService.getProductsByCategory("CATEGORY-001");
        assertEquals(1, products.size());
        assertEquals("商品名称", products.get(0).getProductName());
    }

    /**
     * 测试更新商品
     */
    @Test
    void testProcessProductMessage_Update() {
        // 先创建商品
        ProductMessage createMsg = createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_ONLINE, 1L);
        productService.processProductMessage(createMsg);

        // 更新商品（版本号更高）
        ProductMessage updateMsg = createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_ONLINE, 2L);
        updateMsg.setProductName("更新后的商品名称");

        boolean result = productService.processProductMessage(updateMsg);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试版本号过低 - 跳过更新
     */
    @Test
    void testProcessProductMessage_OldVersion() {
        // 先创建商品（版本1）
        ProductMessage createMsg = createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_ONLINE, 1L);
        productService.processProductMessage(createMsg);

        // 尝试用旧版本更新（版本0）
        ProductMessage updateMsg = createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_ONLINE, 0L);

        boolean result = productService.processProductMessage(updateMsg);

        // 验证结果 - 应该被跳过
        assertTrue(result);
    }

    /**
     * 测试下架商品
     */
    @Test
    void testProcessProductMessage_Offline() {
        // 先创建商品
        ProductMessage createMsg = createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_ONLINE, 1L);
        productService.processProductMessage(createMsg);

        // 下架商品
        ProductMessage offlineMsg = createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_OFFLINE, 2L);

        boolean result = productService.processProductMessage(offlineMsg);

        // 验证结果
        assertTrue(result);
        
        // 验证商品已下架
        List<ProductService.ProductData> products = 
                productService.getProductsByCategory("CATEGORY-001");
        assertEquals(0, products.size());
    }

    /**
     * 测试删除商品
     */
    @Test
    void testProcessProductMessage_Delete() {
        // 先创建商品
        ProductMessage createMsg = createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_ONLINE, 1L);
        productService.processProductMessage(createMsg);

        // 删除商品
        ProductMessage deleteMsg = createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_DELETED, 2L);

        boolean result = productService.processProductMessage(deleteMsg);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试未知状态
     */
    @Test
    void testProcessProductMessage_UnknownStatus() {
        // 准备未知状态的消息
        ProductMessage message = new ProductMessage();
        message.setProductId("PRODUCT-001");
        message.setStatus("UNKNOWN");

        // 执行测试
        boolean result = productService.processProductMessage(message);

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试搜索商品
     */
    @Test
    void testSearchProducts() {
        // 创建商品
        productService.processProductMessage(createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_ONLINE, 1L));

        // 搜索商品
        List<ProductService.ProductData> results = productService.searchProducts("商品");

        // 验证结果
        assertTrue(results.size() > 0);
    }

    /**
     * 测试更新库存
     */
    @Test
    void testUpdateStock() {
        // 创建商品
        productService.processProductMessage(createProductMessage("PRODUCT-001", 
                ProductMessage.STATUS_ONLINE, 1L));

        // 更新库存
        boolean result = productService.updateStock("PRODUCT-001", 50);

        // 验证结果
        assertTrue(result);
    }

    // 辅助方法：创建商品消息
    private ProductMessage createProductMessage(String productId, String status, Long version) {
        ProductMessage message = new ProductMessage();
        message.setMessageId("MSG-" + System.currentTimeMillis());
        message.setProductId(productId);
        message.setProductName("商品名称");
        message.setCategoryId("CATEGORY-001");
        message.setPrice(new BigDecimal("99.00"));
        message.setStock(100);
        message.setStatus(status);
        message.setTags(Arrays.asList("热门", "推荐"));
        message.setVersion(version);
        return message;
    }
}
