package com.ecommerce.kafka.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 分布式锁服务
 * 实现面试题16：分布式锁场景
 * 使用Kafka实现分布式锁
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class DistributedLockService {

    private static final Logger log = LoggerFactory.getLogger(DistributedLockService.class);

    private final Map<String, LockData> lockMap = new ConcurrentHashMap<>();

    /**
     * 锁数据
     */
    static class LockData {
        private String lockKey;
        private String owner;
        private long expireTime;
        private ReentrantLock localLock;

        public LockData(String lockKey, String owner, long expireTime) {
            this.lockKey = lockKey;
            this.owner = owner;
            this.expireTime = expireTime;
            this.localLock = new ReentrantLock();
        }

        public String getLockKey() {
            return lockKey;
        }

        public String getOwner() {
            return owner;
        }

        public long getExpireTime() {
            return expireTime;
        }

        public ReentrantLock getLocalLock() {
            return localLock;
        }

        public boolean isExpired() {
            return System.currentTimeMillis() > expireTime;
        }
    }

    /**
     * 尝试获取分布式锁
     * 使用本地锁 + 过期时间实现
     *
     * @param lockKey   锁key
     * @param owner     锁持有者
     * @param expireMs  过期时间（毫秒）
     * @return 是否获取成功
     */
    public boolean tryLock(String lockKey, String owner, long expireMs) {
        
        log.info("尝试获取分布式锁: lockKey={}, owner={}, expireMs={}", 
                lockKey, owner, expireMs);

        LockData existing = lockMap.get(lockKey);
        
        // 检查锁是否存在且未过期
        if (existing != null) {
            if (existing.isExpired()) {
                // 锁已过期，删除
                lockMap.remove(lockKey);
                log.info("锁已过期，移除: lockKey={}", lockKey);
            } else if (!existing.getOwner().equals(owner)) {
                // 锁被其他持有者占用
                log.warn("锁已被其他持有者占用: lockKey={}, owner={}, otherOwner={}", 
                        lockKey, owner, existing.getOwner());
                return false;
            }
        }

        // 创建新锁
        long expireTime = System.currentTimeMillis() + expireMs;
        LockData newLock = new LockData(lockKey, owner, expireTime);
        
        LockData previous = lockMap.putIfAbsent(lockKey, newLock);
        
        if (previous != null) {
            log.warn("锁竞争，获取失败: lockKey={}, owner={}", lockKey, owner);
            return false;
        }

        log.info("获取分布式锁成功: lockKey={}, owner={}", lockKey, owner);
        return true;
    }

    /**
     * 释放分布式锁
     *
     * @param lockKey 锁key
     * @param owner   锁持有者
     * @return 是否释放成功
     */
    public boolean unlock(String lockKey, String owner) {
        
        log.info("释放分布式锁: lockKey={}, owner={}", lockKey, owner);

        LockData lockData = lockMap.get(lockKey);
        
        if (lockData == null) {
            log.warn("锁不存在: lockKey={}", lockKey);
            return false;
        }

        // 验证持有者
        if (!lockData.getOwner().equals(owner)) {
            log.error("锁持有者不匹配: lockKey={}, owner={}, actualOwner={}", 
                    lockKey, owner, lockData.getOwner());
            return false;
        }

        // 释放本地锁
        if (lockData.getLocalLock().isHeldByCurrentThread()) {
            lockData.getLocalLock().unlock();
        }

        // 删除锁
        lockMap.remove(lockKey);
        
        log.info("释放分布式锁成功: lockKey={}", lockKey);
        return true;
    }

    /**
     * 尝试加锁（带超时）
     *
     * @param lockKey   锁key
     * @param owner     锁持有者
     * @param expireMs  过期时间
     * @param waitMs    等待超时时间
     * @return 是否获取成功
     */
    public boolean tryLockWithWait(String lockKey, String owner, 
            long expireMs, long waitMs) {
        
        long startTime = System.currentTimeMillis();
        
        while (System.currentTimeMillis() - startTime < waitMs) {
            if (tryLock(lockKey, owner, expireMs)) {
                return true;
            }
            
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        
        log.warn("等待超时，获取锁失败: lockKey={}, owner={}, waitMs={}", 
                lockKey, owner, waitMs);
        return false;
    }

    /**
     * 使用本地锁进行同步
     *
     * @param lockKey 锁key
     * @param owner   锁持有者
     * @param expireMs 过期时间
     * @param runnable 要执行的代码
     */
    public void executeWithLock(String lockKey, String owner, 
            long expireMs, Runnable runnable) {
        
        if (!tryLock(lockKey, owner, expireMs)) {
            throw new RuntimeException("获取锁失败: " + lockKey);
        }

        try {
            LockData lockData = lockMap.get(lockKey);
            lockData.getLocalLock().lock();
            
            try {
                runnable.run();
            } finally {
                lockData.getLocalLock().unlock();
            }
        } finally {
            unlock(lockKey, owner);
        }
    }

    /**
     * 延长锁的过期时间
     *
     * @param lockKey   锁key
     * @param owner     锁持有者
     * @param expireMs  新的过期时间
     * @return 是否延长成功
     */
    public boolean extendLock(String lockKey, String owner, long expireMs) {
        
        LockData lockData = lockMap.get(lockKey);
        
        if (lockData == null) {
            log.warn("锁不存在，无法延长: lockKey={}", lockKey);
            return false;
        }

        if (!lockData.getOwner().equals(owner)) {
            log.error("锁持有者不匹配: lockKey={}, owner={}", lockKey, owner);
            return false;
        }

        // 延长过期时间
        lockData.expireTime = System.currentTimeMillis() + expireMs;
        
        log.info("延长锁过期时间成功: lockKey={}, newExpireTime={}", 
                lockKey, lockData.expireTime);
        
        return true;
    }
}
