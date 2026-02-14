package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.PointsMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 积分服务测试
 * 面试题6：会员积分计算
 *
 * @author lvdaxianer
 */
class PointsServiceTest {

    private PointsService pointsService;

    @BeforeEach
    void setUp() {
        pointsService = new PointsService();
    }

    /**
     * 测试获取积分
     */
    @Test
    void testProcessPointsMessage_Earn() {
        // 准备积分消息（获取积分）
        PointsMessage message = createPointsMessage("USER-001", PointsMessage.TYPE_EARN, 100);

        // 执行测试
        boolean result = pointsService.processPointsMessage(message);

        // 验证结果
        assertTrue(result);
        
        // 验证积分
        PointsService.UserPoints userPoints = pointsService.getUserPoints("USER-001");
        assertNotNull(userPoints);
        assertEquals(100, userPoints.getTotalPoints());
        assertEquals(100, userPoints.getAvailablePoints());
    }

    /**
     * 测试扣减积分
     */
    @Test
    void testProcessPointsMessage_Deduct() {
        // 先获取积分
        PointsMessage earnMessage = createPointsMessage("USER-001", PointsMessage.TYPE_EARN, 100);
        pointsService.processPointsMessage(earnMessage);

        // 扣减积分
        PointsMessage deductMessage = createPointsMessage("USER-001", PointsMessage.TYPE_DEDUCT, 30);
        boolean result = pointsService.processPointsMessage(deductMessage);

        // 验证结果
        assertTrue(result);
        
        PointsService.UserPoints userPoints = pointsService.getUserPoints("USER-001");
        assertEquals(70, userPoints.getTotalPoints());
        assertEquals(70, userPoints.getAvailablePoints());
    }

    /**
     * 测试扣减积分 - 积分不足
     */
    @Test
    void testProcessPointsMessage_Deduct_Insufficient() {
        // 获取少量积分
        PointsMessage earnMessage = createPointsMessage("USER-001", PointsMessage.TYPE_EARN, 50);
        pointsService.processPointsMessage(earnMessage);

        // 尝试扣减更多积分
        PointsMessage deductMessage = createPointsMessage("USER-001", PointsMessage.TYPE_DEDUCT, 100);
        boolean result = pointsService.processPointsMessage(deductMessage);

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试积分过期
     */
    @Test
    void testProcessPointsMessage_Expire() {
        // 获取积分
        PointsMessage earnMessage = createPointsMessage("USER-001", PointsMessage.TYPE_EARN, 100);
        pointsService.processPointsMessage(earnMessage);

        // 积分过期
        PointsMessage expireMessage = createPointsMessage("USER-001", PointsMessage.TYPE_EXPIRE, 30);
        boolean result = pointsService.processPointsMessage(expireMessage);

        // 验证结果
        assertTrue(result);
        
        PointsService.UserPoints userPoints = pointsService.getUserPoints("USER-001");
        assertEquals(70, userPoints.getTotalPoints());
        assertEquals(70, userPoints.getAvailablePoints());
    }

    /**
     * 测试积分调整
     */
    @Test
    void testProcessPointsMessage_Adjust() {
        // 积分调整（增加）
        PointsMessage adjustMessage = createPointsMessage("USER-001", PointsMessage.TYPE_ADJUST, 50);
        boolean result = pointsService.processPointsMessage(adjustMessage);

        // 验证结果
        assertTrue(result);
        
        PointsService.UserPoints userPoints = pointsService.getUserPoints("USER-001");
        assertEquals(50, userPoints.getTotalPoints());
        assertEquals(50, userPoints.getAvailablePoints());
    }

    /**
     * 测试积分调整 - 负数调整
     */
    @Test
    void testProcessPointsMessage_AdjustNegative() {
        // 初始积分
        PointsMessage earnMessage = createPointsMessage("USER-001", PointsMessage.TYPE_EARN, 100);
        pointsService.processPointsMessage(earnMessage);

        // 负数调整（扣减）
        PointsMessage adjustMessage = createPointsMessage("USER-001", PointsMessage.TYPE_ADJUST, -30);
        boolean result = pointsService.processPointsMessage(adjustMessage);

        // 验证结果
        assertTrue(result);
        
        PointsService.UserPoints userPoints = pointsService.getUserPoints("USER-001");
        assertEquals(70, userPoints.getTotalPoints());
        assertEquals(70, userPoints.getAvailablePoints());
    }

    /**
     * 测试未知积分类型
     */
    @Test
    void testProcessPointsMessage_UnknownType() {
        // 准备未知类型的积分消息
        PointsMessage message = createPointsMessage("USER-001", "UNKNOWN", 100);

        // 执行测试
        boolean result = pointsService.processPointsMessage(message);

        // 验证结果 - 应该失败
        assertFalse(result);
    }

    /**
     * 测试获取用户积分 - 不存在
     */
    @Test
    void testGetUserPoints_NotFound() {
        // 获取不存在的用户积分
        PointsService.UserPoints userPoints = pointsService.getUserPoints("USER-999");

        // 验证结果
        assertNull(userPoints);
    }

    /**
     * 测试连续获取和扣减积分
     */
    @Test
    void testContinuousEarnAndDeduct() {
        // 第一次获取积分
        pointsService.processPointsMessage(createPointsMessage("USER-001", PointsMessage.TYPE_EARN, 50));
        
        // 第二次获取积分
        pointsService.processPointsMessage(createPointsMessage("USER-001", PointsMessage.TYPE_EARN, 30));
        
        // 扣减积分
        pointsService.processPointsMessage(createPointsMessage("USER-001", PointsMessage.TYPE_DEDUCT, 20));

        // 验证结果: 50 + 30 - 20 = 60
        PointsService.UserPoints userPoints = pointsService.getUserPoints("USER-001");
        assertEquals(60, userPoints.getTotalPoints());
        assertEquals(60, userPoints.getAvailablePoints());
    }

    /**
     * 测试初始化用户积分
     */
    @Test
    void testInitUserPoints() {
        // 初始化用户积分
        pointsService.initUserPoints("USER-001", 100);

        // 验证结果
        PointsService.UserPoints userPoints = pointsService.getUserPoints("USER-001");
        assertNotNull(userPoints);
        assertEquals(100, userPoints.getTotalPoints());
        assertEquals(100, userPoints.getAvailablePoints());
    }

    // 辅助方法：创建积分消息
    private PointsMessage createPointsMessage(String userId, String pointsType, Integer points) {
        PointsMessage message = new PointsMessage();
        message.setMessageId("MSG-" + System.currentTimeMillis());
        message.setUserId(userId);
        message.setOrderId("ORDER-001");
        message.setPoints(points);
        message.setPointsType(pointsType);
        message.setAmount(new BigDecimal("100.00"));
        message.setStatus(PointsMessage.STATUS_COMPLETED);
        message.setVersion(1L);
        return message;
    }
}
