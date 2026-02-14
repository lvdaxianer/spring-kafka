package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.UserBehaviorLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * 用户行为分析服务
 * 实现面试题13：用户行为分析场景
 * 收集和分析用户行为数据
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class UserBehaviorService {

    private static final Logger log = LoggerFactory.getLogger(UserBehaviorService.class);

    private final Map<String, UserBehaviorRecord> behaviorStore = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> eventCounter = new ConcurrentHashMap<>();

    /**
     * 用户行为记录
     */
    static class UserBehaviorRecord {
        private String messageId;
        private String userId;
        private String sessionId;
        private String eventType;
        private String pageUrl;
        private Map<String, Object> properties;
        private LocalDateTime eventTime;

        public UserBehaviorRecord(String messageId, String userId, String sessionId,
                String eventType, String pageUrl, Map<String, Object> properties,
                LocalDateTime eventTime) {
            this.messageId = messageId;
            this.userId = userId;
            this.sessionId = sessionId;
            this.eventType = eventType;
            this.pageUrl = pageUrl;
            this.properties = properties;
            this.eventTime = eventTime;
        }

        public String getMessageId() {
            return messageId;
        }

        public String getUserId() {
            return userId;
        }

        public String getSessionId() {
            return sessionId;
        }

        public String getEventType() {
            return eventType;
        }

        public String getPageUrl() {
            return pageUrl;
        }

        public Map<String, Object> getProperties() {
            return properties;
        }

        public LocalDateTime getEventTime() {
            return eventTime;
        }
    }

    /**
     * 处理用户行为日志
     * 用于埋点上报和用户行为分析
     *
     * @param behaviorLog 行为日志
     * @return 处理结果
     */
    public boolean processUserBehavior(UserBehaviorLog behaviorLog) {
        
        String messageId = behaviorLog.getMessageId();
        String userId = behaviorLog.getUserId();
        String eventType = behaviorLog.getEventType();
        
        log.info("处理用户行为: messageId={}, userId={}, eventType={}", 
                messageId, userId, eventType);

        // 存储行为记录
        UserBehaviorRecord record = new UserBehaviorRecord(
                messageId,
                userId,
                behaviorLog.getSessionId(),
                eventType,
                behaviorLog.getPageUrl(),
                behaviorLog.getProperties(),
                behaviorLog.getEventTime()
        );
        
        behaviorStore.put(messageId, record);

        // 更新事件计数器
        eventCounter.computeIfAbsent(eventType, k -> new AtomicLong(0))
                .incrementAndGet();

        log.info("用户行为处理成功: messageId={}, eventType={}", 
                messageId, eventType);
        
        return true;
    }

    /**
     * 获取用户行为路径
     */
    public List<String> getUserBehaviorPath(String userId) {
        
        return behaviorStore.values().stream()
                .filter(r -> userId.equals(r.getUserId()))
                .sorted(Comparator.comparing(UserBehaviorRecord::getEventTime))
                .map(r -> r.getPageUrl() + ":" + r.getEventType())
                .collect(Collectors.toList());
    }

    /**
     * 获取事件统计
     */
    public Map<String, Long> getEventStatistics() {
        
        Map<String, Long> stats = new HashMap<>();
        
        eventCounter.forEach((eventType, counter) -> 
                stats.put(eventType, counter.get()));
        
        return stats;
    }

    /**
     * 获取热门页面
     */
    public List<String> getHotPages(int topN) {
        
        Map<String, Long> pageCount = new HashMap<>();
        
        behaviorStore.values().forEach(record -> {
            String page = record.getPageUrl();
            pageCount.merge(page, 1L, Long::sum);
        });
        
        return pageCount.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                .limit(topN)
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    /**
     * 获取用户活跃度
     */
    public long getUserActivityCount(String userId) {
        
        return behaviorStore.values().stream()
                .filter(r -> userId.equals(r.getUserId()))
                .count();
    }

    /**
     * 实时计算转化率
     * 浏览 -> 加购 -> 购买
     */
    public double calculateConversionRate(String userId) {
        
        List<UserBehaviorRecord> userBehaviors = behaviorStore.values().stream()
                .filter(r -> userId.equals(r.getUserId()))
                .sorted(Comparator.comparing(UserBehaviorRecord::getEventTime))
                .collect(Collectors.toList());

        long viewCount = userBehaviors.stream()
                .filter(r -> UserBehaviorLog.EVENT_VIEW.equals(r.getEventType()))
                .count();
        
        long addCartCount = userBehaviors.stream()
                .filter(r -> UserBehaviorLog.EVENT_ADD_CART.equals(r.getEventType()))
                .count();
        
        long purchaseCount = userBehaviors.stream()
                .filter(r -> UserBehaviorLog.EVENT_PURCHASE.equals(r.getEventType()))
                .count();

        if (viewCount == 0) {
            return 0.0;
        }

        return (double) purchaseCount / viewCount * 100;
    }

    /**
     * 批量处理用户行为
     */
    public int batchProcessBehavior(List<UserBehaviorLog> logs) {
        
        log.info("批量处理用户行为: count={}", logs.size());
        
        int successCount = 0;
        
        for (UserBehaviorLog log : logs) {
            if (processUserBehavior(log)) {
                successCount++;
            }
        }
        
        log.info("批量处理完成: successCount={}/{}", successCount, logs.size());
        
        return successCount;
    }
}
