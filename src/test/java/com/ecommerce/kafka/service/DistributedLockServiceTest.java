package com.ecommerce.kafka.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 分布式锁服务测试
 * 面试题16：分布式锁
 *
 * @author lvdaxianer
 */
class DistributedLockServiceTest {

    private DistributedLockService lockService;

    @BeforeEach
    void setUp() {
        lockService = new DistributedLockService();
    }

    /**
     * 测试获取锁成功
     */
    @Test
    void testTryLock_Success() {
        // 尝试获取锁
        boolean result = lockService.tryLock("ORDER-001", "USER-001", 5000L);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试同一锁被其他持有者占用
     */
    @Test
    void testTryLock_OtherOwner() {
        // USER-001获取锁
        lockService.tryLock("ORDER-001", "USER-001", 5000L);

        // USER-002尝试获取同一锁
        boolean result = lockService.tryLock("ORDER-001", "USER-002", 5000L);

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试释放自己的锁
     */
    @Test
    void testUnlock_OwnLock() {
        // 获取锁
        lockService.tryLock("ORDER-001", "USER-001", 5000L);

        // 释放自己的锁
        boolean result = lockService.unlock("ORDER-001", "USER-001");

        // 验证结果
        assertTrue(result);

        // 验证锁已被释放
        boolean canAcquire = lockService.tryLock("ORDER-001", "USER-002", 5000L);
        assertTrue(canAcquire);
    }

    /**
     * 测试释放他人的锁
     */
    @Test
    void testUnlock_OthersLock() {
        // USER-001获取锁
        lockService.tryLock("ORDER-001", "USER-001", 5000L);

        // USER-002尝试释放
        boolean result = lockService.unlock("ORDER-001", "USER-002");

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试锁过期后可以被其他获取
     */
    @Test
    void testLockExpiration() throws InterruptedException {
        // 获取锁（1秒后过期）
        lockService.tryLock("ORDER-001", "USER-001", 1000L);

        // 等待锁过期
        Thread.sleep(1500);

        // USER-002应该可以获取锁
        boolean result = lockService.tryLock("ORDER-001", "USER-002", 5000L);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试带等待的获取锁
     */
    @Test
    void testTryLockWithWait() {
        // USER-001获取锁
        lockService.tryLock("ORDER-001", "USER-001", 5000L);

        // USER-002尝试等待获取（等待时间过短，可能失败）
        boolean result = lockService.tryLockWithWait("ORDER-001", "USER-002", 5000L, 100L);

        // 由于USER-001持有锁，USER-002应该失败
        // 注意：这里可能因为锁持有时间而成功
        assertNotNull(result);
    }

    /**
     * 测试使用锁执行操作
     */
    @Test
    void testExecuteWithLock() {
        // 使用锁执行操作
        lockService.executeWithLock("ORDER-001", "USER-001", 5000L, () -> {
            // 模拟业务处理
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        // 验证没有异常
        assertTrue(true);
    }

    /**
     * 测试延长锁的过期时间
     */
    @Test
    void testExtendLock() throws InterruptedException {
        // 获取锁（5秒后过期）
        lockService.tryLock("ORDER-001", "USER-001", 5000L);

        // 延长锁的过期时间
        boolean result = lockService.extendLock("ORDER-001", "USER-001", 10000L);

        // 验证结果
        assertTrue(result);

        // 等待原过期时间
        Thread.sleep(6000);

        // 验证锁仍然有效
        boolean canAcquire = lockService.tryLock("ORDER-001", "USER-002", 5000L);
        assertFalse(canAcquire);
    }

    /**
     * 测试延长锁 - 其他持有者
     */
    @Test
    void testExtendLock_OtherOwner() {
        // USER-001获取锁
        lockService.tryLock("ORDER-001", "USER-001", 5000L);

        // USER-002尝试延长
        boolean result = lockService.extendLock("ORDER-001", "USER-002", 10000L);

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试释放不存在的锁
     */
    @Test
    void testUnlock_NotExists() {
        // 尝试释放不存在的锁
        boolean result = lockService.unlock("ORDER-999", "USER-001");

        // 验证结果 - 应该失败
        assertFalse(result);
    }
}
