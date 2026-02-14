package com.ecommerce.kafka.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 库存服务测试
 * 面试题2：库存扣减（乐观锁防超卖）
 *
 * @author lvdaxianer
 */
class InventoryServiceTest {

    private InventoryService inventoryService;

    @BeforeEach
    void setUp() {
        inventoryService = new InventoryService();
        // 初始化商品库存
        inventoryService.initInventory("PRODUCT-001", 100);
        inventoryService.initInventory("PRODUCT-002", 50);
    }

    /**
     * 测试库存扣减成功
     */
    @Test
    void testDeductInventory_Success() {
        // 执行库存扣减
        boolean result = inventoryService.deductInventory("PRODUCT-001", 10, "ORDER-001", 0L);

        // 验证结果
        assertTrue(result);
        assertEquals(90, inventoryService.getStock("PRODUCT-001"));
    }

    /**
     * 测试库存不足
     */
    @Test
    void testDeductInventory_InsufficientStock() {
        // 尝试扣减超过库存的数量
        boolean result = inventoryService.deductInventory("PRODUCT-001", 150, "ORDER-001", 0L);

        // 验证结果
        assertFalse(result);
        assertEquals(100, inventoryService.getStock("PRODUCT-001"));
    }

    /**
     * 测试商品不存在
     */
    @Test
    void testDeductInventory_ProductNotFound() {
        // 尝试扣减不存在的商品
        boolean result = inventoryService.deductInventory("PRODUCT-999", 10, "ORDER-001", 0L);

        // 验证结果
        assertFalse(result);
    }

    /**
     * 测试乐观锁 - 版本号不匹配
     */
    @Test
    void testDeductInventory_VersionMismatch() {
        // 先扣减一次，版本号变为1
        inventoryService.deductInventory("PRODUCT-001", 10, "ORDER-001", 0L);

        // 使用旧版本号再次扣减，应该失败
        boolean result = inventoryService.deductInventory("PRODUCT-001", 10, "ORDER-002", 0L);

        // 验证结果 - 版本不匹配应该失败
        assertFalse(result);
    }

    /**
     * 测试库存回滚
     */
    @Test
    void testRollbackInventory() {
        // 初始库存
        assertEquals(100, inventoryService.getStock("PRODUCT-001"));

        // 扣减库存
        inventoryService.deductInventory("PRODUCT-001", 20, "ORDER-001", 0L);
        assertEquals(80, inventoryService.getStock("PRODUCT-001"));

        // 回滚库存
        boolean result = inventoryService.rollbackInventory("PRODUCT-001", 20, "ORDER-001");

        // 验证结果
        assertTrue(result);
        assertEquals(100, inventoryService.getStock("PRODUCT-001"));
    }

    /**
     * 测试锁定库存
     */
    @Test
    void testLockInventory() {
        // 锁定库存
        boolean result = inventoryService.lockInventory("PRODUCT-001", 15, "ORDER-001");

        // 验证结果
        assertTrue(result);
        assertEquals(85, inventoryService.getStock("PRODUCT-001"));
    }

    /**
     * 测试解锁库存
     */
    @Test
    void testUnlockInventory() {
        // 先锁定库存
        inventoryService.lockInventory("PRODUCT-001", 15, "ORDER-001");
        assertEquals(85, inventoryService.getStock("PRODUCT-001"));

        // 解锁库存
        boolean result = inventoryService.unlockInventory("PRODUCT-001", 15, "ORDER-001");

        // 验证结果
        assertTrue(result);
        assertEquals(100, inventoryService.getStock("PRODUCT-001"));
    }

    /**
     * 测试连续扣减
     */
    @Test
    void testContinuousDeduction() {
        // 第一次扣减
        assertTrue(inventoryService.deductInventory("PRODUCT-001", 30, "ORDER-001", 0L));
        assertEquals(70, inventoryService.getStock("PRODUCT-001"));

        // 第二次扣减（使用版本1）
        assertTrue(inventoryService.deductInventory("PRODUCT-001", 20, "ORDER-002", 1L));
        assertEquals(50, inventoryService.getStock("PRODUCT-001"));
    }

    /**
     * 测试获取库存
     */
    @Test
    void testGetStock() {
        assertEquals(100, inventoryService.getStock("PRODUCT-001"));
        assertEquals(50, inventoryService.getStock("PRODUCT-002"));
        assertEquals(0, inventoryService.getStock("PRODUCT-999"));
    }
}
