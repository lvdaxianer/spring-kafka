package com.ecommerce.kafka.service;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 消息分区服务
 * 实现面试题19：自定义分区策略场景
 * 根据用户ID、地区等实现自定义分区
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class CustomPartitionService implements Partitioner {

    private static final Logger log = LoggerFactory.getLogger(CustomPartitionService.class);

    private final Map<String, Integer> userRegionMap = new ConcurrentHashMap<>();

    /**
     * 自定义分区策略
     * 根据消息key实现不同的分区策略
     *
     * @param topic      主题名
     * @param key       消息key
     * @param keyBytes  key的字节数组
     * @param value     消息value
     * @param valueBytes value的字节数组
     * @param cluster   集群信息
     * @return 分区号
     */
    @Override
    public int partition(String topic, Object key, byte[] keyBytes, 
            Object value, byte[] valueBytes, Cluster cluster) {
        
        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();
        
        if (keyBytes == null) {
            // 没有key，使用轮询分区
            return Utils.toPositive(Utils.murmur2(valueBytes)) % numPartitions;
        }
        
        String keyStr = new String(keyBytes);
        
        // 策略1：以用户ID作为key，直接哈希
        if (keyStr.startsWith("user:")) {
            return hashByUserId(keyStr, numPartitions);
        }
        
        // 策略2：以订单ID作为key，保证同一订单消息有序
        if (keyStr.startsWith("order:")) {
            return hashByOrderId(keyStr, numPartitions);
        }
        
        // 策略3：以地区作为key，同一地区消息在同一分区
        if (keyStr.startsWith("region:")) {
            return hashByRegion(keyStr, numPartitions);
        }
        
        // 默认：使用key的哈希值
        return Utils.toPositive(Utils.murmur2(keyBytes)) % numPartitions;
    }

    /**
     * 按用户ID分区
     * 同一用户的消息进入同一分区
     */
    private int hashByUserId(String key, int numPartitions) {
        
        String userId = key.substring(5); // 去掉 "user:" 前缀
        
        int hash = userId.hashCode();
        int partition = Utils.toPositive(hash) % numPartitions;
        
        log.debug("按用户ID分区: userId={}, partition={}", userId, partition);
        
        return partition;
    }

    /**
     * 按订单ID分区
     * 同一订单的消息进入同一分区，保证顺序
     */
    private int hashByOrderId(String key, int numPartitions) {
        
        String orderId = key.substring(6); // 去掉 "order:" 前缀
        
        int hash = orderId.hashCode();
        int partition = Utils.toPositive(hash) % numPartitions;
        
        log.debug("按订单ID分区: orderId={}, partition={}", orderId, partition);
        
        return partition;
    }

    /**
     * 按地区分区
     * 同一地区的消息进入同一分区
     */
    private int hashByRegion(String key, int numPartitions) {
        
        String region = key.substring(7); // 去掉 "region:" 前缀
        
        // 使用缓存的地区分区映射
        Integer cachedPartition = userRegionMap.get(region);
        
        if (cachedPartition != null) {
            return cachedPartition;
        }
        
        // 首次计算，使用哈希
        int hash = region.hashCode();
        int partition = Utils.toPositive(hash) % numPartitions;
        
        // 缓存映射
        userRegionMap.put(region, partition);
        
        log.debug("按地区分区: region={}, partition={}", region, partition);
        
        return partition;
    }

    @Override
    public void close() {
        // 清理资源
    }

    @Override
    public void configure(Map<String, ?> configs) {
        // 配置
    }

    /**
     * 获取地区分区映射
     */
    public Map<String, Integer> getRegionPartitionMap() {
        return new ConcurrentHashMap<>(userRegionMap);
    }

    /**
     * 手动指定分区
     * 用于需要精确控制分区的场景
     */
    public int getPartitionForKey(String key, int numPartitions, Integer preferredPartition) {
        
        if (preferredPartition != null && preferredPartition >= 0 
                && preferredPartition < numPartitions) {
            
            // 检查分区是否可用
            log.debug("使用指定分区: key={}, partition={}", key, preferredPartition);
            
            return preferredPartition;
        }
        
        // 回退到默认分区策略
        return partition(null, key, key != null ? key.getBytes() : null, 
                null, null, null);
    }
}
