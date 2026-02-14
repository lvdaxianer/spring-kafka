package com.ecommerce.kafka.util;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * IdempotentManager测试类
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@DisplayName("IdempotentManager测试")
class IdempotentManagerTest {

    private IdempotentManager idempotentManager;

    @BeforeEach
    void setUp() {
        idempotentManager = new IdempotentManager();
    }

    @Test
    @DisplayName("消息未处理过")
    void testIsProcessed_NotProcessed() {
        assertFalse(idempotentManager.isProcessed("MSG-001"));
    }

    @Test
    @DisplayName("消息已处理过")
    void testIsProcessed_Processed() {
        idempotentManager.recordProcessing("MSG-001", "ORDER-001", 1);
        assertTrue(idempotentManager.isProcessed("MSG-001"));
    }

    @Test
    @DisplayName("消息ID为空时返回false")
    void testIsProcessed_NullMessageId() {
        assertFalse(idempotentManager.isProcessed(null));
        assertFalse(idempotentManager.isProcessed(""));
        assertFalse(idempotentManager.isProcessed("   "));
    }

    @Test
    @DisplayName("记录处理结果")
    void testRecordProcessing() {
        idempotentManager.recordProcessing("MSG-001", "ORDER-001", 1);
        
        assertTrue(idempotentManager.isProcessed("MSG-001"));
        assertEquals(1, idempotentManager.getCurrentVersion("ORDER-001"));
    }

    @Test
    @DisplayName("记录处理结果-自定义过期时间")
    void testRecordProcessing_CustomExpire() {
        idempotentManager.recordProcessing("MSG-001", "ORDER-001", 1, 3600);
        
        assertTrue(idempotentManager.isProcessed("MSG-001"));
    }

    @Test
    @DisplayName("版本检查-新订单版本1")
    void testIsVersionValid_NewOrder() {
        assertTrue(idempotentManager.isVersionValid("ORDER-001", 1));
    }

    @Test
    @DisplayName("版本检查-新订单版本不是1")
    void testIsVersionValid_NewOrderWrongVersion() {
        assertFalse(idempotentManager.isVersionValid("ORDER-001", 2));
        assertFalse(idempotentManager.isVersionValid("ORDER-001", 0));
    }

    @Test
    @DisplayName("版本检查-已存在订单版本+1")
    void testIsVersionValid_ExistingOrderCorrectVersion() {
        idempotentManager.recordProcessing("MSG-001", "ORDER-001", 1);
        
        // 下一版本应该是2
        assertTrue(idempotentManager.isVersionValid("ORDER-001", 2));
        assertFalse(idempotentManager.isVersionValid("ORDER-001", 3));
        assertFalse(idempotentManager.isVersionValid("ORDER-001", 1));
    }

    @Test
    @DisplayName("版本检查-订单ID为空")
    void testIsVersionValid_NullOrderId() {
        assertFalse(idempotentManager.isVersionValid(null, 1));
        assertFalse(idempotentManager.isVersionValid("", 1));
    }

    @Test
    @DisplayName("版本检查-版本号为空")
    void testIsVersionValid_NullVersion() {
        assertFalse(idempotentManager.isVersionValid("ORDER-001", null));
    }

    @Test
    @DisplayName("获取当前版本")
    void testGetCurrentVersion() {
        assertNull(idempotentManager.getCurrentVersion("ORDER-001"));
        
        idempotentManager.recordProcessing("MSG-001", "ORDER-001", 1);
        assertEquals(1, idempotentManager.getCurrentVersion("ORDER-001"));
    }

    @Test
    @DisplayName("更新版本")
    void testUpdateVersion() {
        idempotentManager.updateVersion("ORDER-001", 2);
        assertEquals(2, idempotentManager.getCurrentVersion("ORDER-001"));
        
        idempotentManager.updateVersion("ORDER-001", 3);
        assertEquals(3, idempotentManager.getCurrentVersion("ORDER-001"));
    }

    @Test
    @DisplayName("清空所有记录")
    void testClear() {
        idempotentManager.recordProcessing("MSG-001", "ORDER-001", 1);
        idempotentManager.recordProcessing("MSG-002", "ORDER-002", 1);
        
        assertEquals(2, idempotentManager.getRecordCount());
        
        idempotentManager.clear();
        
        assertEquals(0, idempotentManager.getRecordCount());
        assertNull(idempotentManager.getCurrentVersion("ORDER-001"));
    }

    @Test
    @DisplayName("移除指定订单记录")
    void testRemoveByOrderId() {
        idempotentManager.recordProcessing("MSG-001", "ORDER-001", 1);
        idempotentManager.recordProcessing("MSG-002", "ORDER-002", 1);
        
        idempotentManager.removeByOrderId("ORDER-001");
        
        assertNull(idempotentManager.getCurrentVersion("ORDER-001"));
        assertEquals(1, idempotentManager.getCurrentVersion("ORDER-002"));
    }

    @Test
    @DisplayName("高并发版本更新")
    void testConcurrentVersionUpdate() throws InterruptedException {
        int threadCount = 10;
        Thread[] threads = new Thread[threadCount];
        
        for (int i = 0; i < threadCount; i++) {
            final int version = i + 1;
            threads[i] = new Thread(() -> {
                idempotentManager.updateVersion("ORDER-001", version);
            });
        }
        
        for (Thread thread : threads) {
            thread.start();
        }
        
        for (Thread thread : threads) {
            thread.join();
        }
        
        // 最终版本应该是最后更新的版本
        assertNotNull(idempotentManager.getCurrentVersion("ORDER-001"));
    }
}
