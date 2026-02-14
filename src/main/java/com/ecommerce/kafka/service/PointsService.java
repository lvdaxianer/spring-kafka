package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.PointsMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 积分服务
 * 实现面试题6：会员积分场景
 * 处理积分获取、扣减、过期等
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class PointsService {

    private static final Logger log = LoggerFactory.getLogger(PointsService.class);

    private final Map<String, UserPoints> userPointsStore = new ConcurrentHashMap<>();

    /**
     * 用户积分
     */
    static class UserPoints {
        private String userId;
        private Integer totalPoints;
        private Integer availablePoints;
        private Long version;

        public UserPoints(String userId, Integer totalPoints, Integer availablePoints, Long version) {
            this.userId = userId;
            this.totalPoints = totalPoints;
            this.availablePoints = availablePoints;
            this.version = version;
        }

        public String getUserId() {
            return userId;
        }

        public Integer getTotalPoints() {
            return totalPoints;
        }

        public void setTotalPoints(Integer totalPoints) {
            this.totalPoints = totalPoints;
        }

        public Integer getAvailablePoints() {
            return availablePoints;
        }

        public void setAvailablePoints(Integer availablePoints) {
            this.availablePoints = availablePoints;
        }

        public Long getVersion() {
            return version;
        }

        public void setVersion(Long version) {
            this.version = version;
        }
    }

    /**
     * 处理积分消息
     * 根据消息类型执行积分操作
     *
     * @param pointsMessage 积分消息
     * @return 处理结果
     */
    public boolean processPointsMessage(PointsMessage pointsMessage) {
        
        String userId = pointsMessage.getUserId();
        String pointsType = pointsMessage.getPointsType();
        
        log.info("处理积分消息: userId={}, type={}, points={}", 
                userId, pointsType, pointsMessage.getPoints());

        boolean result;
        
        switch (pointsType) {
            case PointsMessage.TYPE_EARN:
                result = earnPoints(userId, pointsMessage.getPoints(), 
                        pointsMessage.getOrderId(), pointsMessage.getAmount());
                break;
            case PointsMessage.TYPE_DEDUCT:
                result = deductPoints(userId, pointsMessage.getPoints(), 
                        pointsMessage.getOrderId());
                break;
            case PointsMessage.TYPE_EXPIRE:
                result = expirePoints(userId, pointsMessage.getPoints());
                break;
            case PointsMessage.TYPE_ADJUST:
                result = adjustPoints(userId, pointsMessage.getPoints(), 
                        pointsMessage.getOrderId());
                break;
            default:
                log.error("未知的积分类型: {}", pointsType);
                result = false;
        }
        
        return result;
    }

    /**
     * 获取积分
     */
    private boolean earnPoints(String userId, Integer points, String orderId, BigDecimal amount) {
        
        UserPoints userPoints = userPointsStore.get(userId);
        
        if (userPoints == null) {
            userPoints = new UserPoints(userId, points, points, 1L);
        } else {
            userPoints.setTotalPoints(userPoints.getTotalPoints() + points);
            userPoints.setAvailablePoints(userPoints.getAvailablePoints() + points);
            userPoints.setVersion(userPoints.getVersion() + 1);
        }
        
        userPointsStore.put(userId, userPoints);
        
        log.info("积分获取成功: userId={}, points={}, total={}, available={}", 
                userId, points, userPoints.getTotalPoints(), 
                userPoints.getAvailablePoints());
        
        return true;
    }

    /**
     * 扣减积分
     */
    private boolean deductPoints(String userId, Integer points, String orderId) {
        
        UserPoints userPoints = userPointsStore.get(userId);
        
        if (userPoints == null || userPoints.getAvailablePoints() < points) {
            log.error("积分不足: userId={}, available={}, required={}", 
                    userId, 
                    userPoints != null ? userPoints.getAvailablePoints() : 0, 
                    points);
            return false;
        }
        
        userPoints.setTotalPoints(userPoints.getTotalPoints() - points);
        userPoints.setAvailablePoints(userPoints.getAvailablePoints() - points);
        userPoints.setVersion(userPoints.getVersion() + 1);
        
        userPointsStore.put(userId, userPoints);
        
        log.info("积分扣减成功: userId={}, points={}, available={}", 
                userId, points, userPoints.getAvailablePoints());
        
        return true;
    }

    /**
     * 积分过期
     */
    private boolean expirePoints(String userId, Integer points) {
        
        UserPoints userPoints = userPointsStore.get(userId);
        
        if (userPoints == null) {
            log.warn("用户积分不存在: userId={}", userId);
            return false;
        }
        
        int expirePoints = Math.min(points, userPoints.getAvailablePoints());
        
        userPoints.setTotalPoints(userPoints.getTotalPoints() - expirePoints);
        userPoints.setAvailablePoints(userPoints.getAvailablePoints() - expirePoints);
        userPoints.setVersion(userPoints.getVersion() + 1);
        
        userPointsStore.put(userId, userPoints);
        
        log.info("积分过期: userId={}, expiredPoints={}, available={}", 
                userId, expirePoints, userPoints.getAvailablePoints());
        
        return true;
    }

    /**
     * 积分调整
     */
    private boolean adjustPoints(String userId, Integer points, String reason) {
        
        UserPoints userPoints = userPointsStore.get(userId);
        
        if (userPoints == null) {
            userPoints = new UserPoints(userId, points, points, 1L);
        } else {
            int newTotal = userPoints.getTotalPoints() + points;
            int newAvailable = Math.max(0, userPoints.getAvailablePoints() + points);
            
            userPoints.setTotalPoints(newTotal);
            userPoints.setAvailablePoints(newAvailable);
            userPoints.setVersion(userPoints.getVersion() + 1);
        }
        
        userPointsStore.put(userId, userPoints);
        
        log.info("积分调整: userId={}, adjustPoints={}, reason={}", 
                userId, points, reason);
        
        return true;
    }

    /**
     * 获取用户积分
     */
    public UserPoints getUserPoints(String userId) {
        return userPointsStore.get(userId);
    }

    /**
 * 初始化用户积分
     */
    public void initUserPoints(String userId, Integer points) {
        userPointsStore.put(userId, new UserPoints(userId, points, points, 0L));
    }
}
