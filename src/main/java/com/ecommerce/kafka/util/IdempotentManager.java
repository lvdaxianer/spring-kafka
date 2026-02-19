package com.ecommerce.kafka.util;

import com.ecommerce.kafka.model.IdempotentRecord;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 幂等性管理器
 * <p>
 * 用于管理消息的幂等性，防止重复消费。
 * 实现原理：
 * 1. 使用ConcurrentHashMap存储已处理消息的记录
 * 2. 每条消息处理前检查是否已存在记录
 * 3. 处理成功后记录消息ID和版本号
 * 4. 支持记录过期清理
 * </p>
 * <p>
 * 注意：这是基于内存的幂等性管理，仅适用于单机环境。
 * 生产环境应使用Redis或数据库实现分布式幂等性管理。
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@Component
public class IdempotentManager {

    private static final Logger log = LoggerFactory.getLogger(IdempotentManager.class);

    /**
     * 幂等性记录存储，使用ConcurrentHashMap保证线程安全
     * Key: 消息ID（messageId）
     * Value: 幂等性记录
     */
    private final Map<String, IdempotentRecord> idempotentRecords = new ConcurrentHashMap<>();

    /**
     * 订单版本记录存储，用于乐观锁控制
     * Key: 订单ID（orderId）
     * Value: 当前版本号
     */
    private final Map<String, Integer> orderVersions = new ConcurrentHashMap<>();

    /**
     * 默认过期时间，24小时
     */
    private static final int DEFAULT_EXPIRE_SECONDS = 86400;

    /**
     * 检查消息是否已处理（幂等性检查）
     *
     * @param messageId 消息ID，不能为空
     * @return true表示消息已处理过（重复消息），false表示消息未处理过
     */
    public boolean isProcessed(String messageId) {
        if (StringUtils.isBlank(messageId)) {
            return false;
        }
        
        IdempotentRecord record = idempotentRecords.get(messageId);
        // 如果记录存在且未过期，则认为已处理过
        if (record != null) {
            if (record.getExpireTime() == null || record.getExpireTime().isAfter(LocalDateTime.now())) {
                log.debug("消息已处理过: messageId={}, orderId={}", messageId, record.getOrderId());
                return true;
            }
            // 记录已过期，删除记录
            idempotentRecords.remove(messageId);
        }
        return false;
    }

    /**
     * 记录消息处理结果（幂等性记录）
     *
     * @param messageId 消息ID，不能为空
     * @param orderId   订单ID，不能为空
     * @param version   版本号，不能为null
     */
    public void recordProcessing(String messageId, String orderId, Integer version) {
        recordProcessing(messageId, orderId, version, DEFAULT_EXPIRE_SECONDS);
    }

    /**
     * 记录消息处理结果（幂等性记录）
     *
     * @param messageId     消息ID，不能为空
     * @param orderId       订单ID，不能为空
     * @param version       版本号，不能为null
     * @param expireSeconds 过期时间（秒），必须大于0
     */
    public void recordProcessing(String messageId, String orderId, Integer version, int expireSeconds) {
        if (StringUtils.isBlank(messageId) || StringUtils.isBlank(orderId) || version == null) {
            return;
        }
        
        IdempotentRecord record = IdempotentRecord.of(messageId, orderId, version);
        record.setExpireTime(LocalDateTime.now().plusSeconds(expireSeconds));
        
        idempotentRecords.put(messageId, record);
        orderVersions.put(orderId, version);
        
        log.debug("记录消息处理结果: messageId={}, orderId={}, version={}", messageId, orderId, version);
    }

    /**
     * 检查订单版本是否有效（乐观锁检查）
     * <p>
     * 版本号规则：
     * 1. 新消息的版本号应该等于当前版本号+1
     * 2. 如果订单不存在，则新消息的版本号应该为1
     * 3. 如果版本号不匹配，说明消息顺序错乱或过期
     * </p>
     *
     * @param orderId       订单ID，不能为空
     * @param messageVersion 消息版本号，不能为null
     * @return true表示版本有效可以处理，false表示版本无效需要跳过
     */
    public boolean isVersionValid(String orderId, Integer messageVersion) {
        if (StringUtils.isBlank(orderId) || messageVersion == null) {
            return false;
        }
        
        Integer currentVersion = orderVersions.get(orderId);
        
        // 订单不存在，新消息版本应该为1
        if (currentVersion == null) {
            boolean valid = messageVersion == 1;
            if (!valid) {
                log.warn("订单版本无效: orderId={}, 期望版本=1, 实际版本={}", orderId, messageVersion);
            }
            return valid;
        }
        
        // 新消息版本应该等于当前版本+1
        boolean valid = messageVersion == currentVersion + 1;
        if (!valid) {
            log.warn("订单版本无效: orderId={}, 当前版本={}, 消息版本={}", orderId, currentVersion, messageVersion);
        }
        return valid;
    }

    /**
     * 获取订单当前版本号
     *
     * @param orderId 订单ID，不能为空
     * @return 当前版本号，如果订单不存在则返回null
     */
    public Integer getCurrentVersion(String orderId) {
        if (StringUtils.isBlank(orderId)) {
            return null;
        }
        return orderVersions.get(orderId);
    }

    /**
     * 更新订单版本号
     *
     * @param orderId   订单ID，不能为空
     * @param newVersion 新版本号，不能为null
     */
    public void updateVersion(String orderId, Integer newVersion) {
        if (StringUtils.isBlank(orderId) || newVersion == null) {
            return;
        }
        orderVersions.put(orderId, newVersion);
        log.debug("更新订单版本: orderId={}, newVersion={}", orderId, newVersion);
    }

    /**
     * 清理过期记录
     * <p>
     * 建议定期调用此方法清理过期的幂等性记录，释放内存
     * </p>
     */
    public void cleanExpiredRecords() {
        LocalDateTime now = LocalDateTime.now();
        idempotentRecords.entrySet().removeIf(entry -> {
            IdempotentRecord record = entry.getValue();
            return record.getExpireTime() != null && record.getExpireTime().isBefore(now);
        });
        log.debug("清理过期幂等性记录完成，当前记录数: {}", idempotentRecords.size());
    }

    /**
     * 获取当前幂等性记录数量
     *
     * @return 幂等性记录数量
     */
    public int getRecordCount() {
        return idempotentRecords.size();
    }

    /**
     * 清空所有记录（仅用于测试）
     */
    public void clear() {
        idempotentRecords.clear();
        orderVersions.clear();
        log.debug("清空所有幂等性记录");
    }

    /**
     * 移除指定订单的记录
     *
     * @param orderId 订单ID，不能为空
     */
    public void removeByOrderId(String orderId) {
        if (StringUtils.isBlank(orderId)) {
            return;
        }
        
        // 移除版本记录
        orderVersions.remove(orderId);
        
        // 移除相关的幂等性记录
        idempotentRecords.entrySet().removeIf(entry -> 
                Objects.equals(entry.getValue().getOrderId(), orderId));
        
        log.debug("移除订单记录: orderId={}", orderId);
    }

    /**
     * 获取消息重试次数
     *
     * @param messageId 消息ID，不能为空
     * @return 重试次数，如果消息不存在则返回0
     */
    public int getRetryCount(String messageId) {
        if (StringUtils.isBlank(messageId)) {
            return 0;
        }
        
        IdempotentRecord record = idempotentRecords.get(messageId);
        if (record != null && record.getRetryCount() != null) {
            return record.getRetryCount();
        }
        return 0;
    }

    /**
     * 增加消息重试次数
     *
     * @param messageId 消息ID，不能为空
     * @return 增加后的重试次数
     */
    public int incrementRetryCount(String messageId) {
        if (StringUtils.isBlank(messageId)) {
            return 0;
        }
        
        IdempotentRecord record = idempotentRecords.get(messageId);
        if (record == null) {
            record = new IdempotentRecord();
            record.setMessageId(messageId);
            record.setRetryCount(1);
            idempotentRecords.put(messageId, record);
            log.debug("创建重试记录并增加重试次数: messageId={}, retryCount=1", messageId);
            return 1;
        }
        
        int newRetryCount = (record.getRetryCount() == null ? 0 : record.getRetryCount()) + 1;
        record.setRetryCount(newRetryCount);
        log.debug("增加重试次数: messageId={}, retryCount={}", messageId, newRetryCount);
        return newRetryCount;
    }
}
