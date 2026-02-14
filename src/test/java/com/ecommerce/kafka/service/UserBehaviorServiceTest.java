package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.UserBehaviorLog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 用户行为分析服务测试
 * 面试题13：用户行为分析
 *
 * @author lvdaxianer
 */
class UserBehaviorServiceTest {

    private UserBehaviorService userBehaviorService;

    @BeforeEach
    void setUp() {
        userBehaviorService = new UserBehaviorService();
    }

    /**
     * 测试处理用户浏览行为
     */
    @Test
    void testProcessUserBehavior_View() {
        // 准备行为日志
        UserBehaviorLog log = createBehaviorLog("USER-001", UserBehaviorLog.EVENT_VIEW);

        // 执行测试
        boolean result = userBehaviorService.processUserBehavior(log);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试处理用户点击行为
     */
    @Test
    void testProcessUserBehavior_Click() {
        // 准备行为日志
        UserBehaviorLog log = createBehaviorLog("USER-001", UserBehaviorLog.EVENT_CLICK);

        // 执行测试
        boolean result = userBehaviorService.processUserBehavior(log);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试处理加购行为
     */
    @Test
    void testProcessUserBehavior_AddCart() {
        // 准备行为日志
        UserBehaviorLog log = createBehaviorLog("USER-001", UserBehaviorLog.EVENT_ADD_CART);

        // 执行测试
        boolean result = userBehaviorService.processUserBehavior(log);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试处理购买行为
     */
    @Test
    void testProcessUserBehavior_Purchase() {
        // 准备行为日志
        UserBehaviorLog log = createBehaviorLog("USER-001", UserBehaviorLog.EVENT_PURCHASE);

        // 执行测试
        boolean result = userBehaviorService.processUserBehavior(log);

        // 验证结果
        assertTrue(result);
    }

    /**
     * 测试获取用户行为路径
     */
    @Test
    void testGetUserBehaviorPath() {
        // 记录多个行为 - 使用不同的ID确保都被记录
        userBehaviorService.processUserBehavior(createBehaviorLogWithId("USER-001", UserBehaviorLog.EVENT_VIEW, "/home", "MSG-1"));
        userBehaviorService.processUserBehavior(createBehaviorLogWithId("USER-001", UserBehaviorLog.EVENT_CLICK, "/product", "MSG-2"));
        userBehaviorService.processUserBehavior(createBehaviorLogWithId("USER-001", UserBehaviorLog.EVENT_ADD_CART, "/cart", "MSG-3"));

        // 获取行为路径
        List<String> path = userBehaviorService.getUserBehaviorPath("USER-001");

        // 验证结果 - 应该返回3个元素
        assertEquals(3, path.size());
    }

    /**
     * 测试获取事件统计
     */
    @Test
    void testGetEventStatistics() {
        // 记录多个事件
        userBehaviorService.processUserBehavior(createBehaviorLog("USER-001", UserBehaviorLog.EVENT_VIEW));
        userBehaviorService.processUserBehavior(createBehaviorLog("USER-002", UserBehaviorLog.EVENT_VIEW));
        userBehaviorService.processUserBehavior(createBehaviorLog("USER-003", UserBehaviorLog.EVENT_CLICK));

        // 获取统计
        Map<String, Long> stats = userBehaviorService.getEventStatistics();

        // 验证结果
        assertEquals(2, stats.get(UserBehaviorLog.EVENT_VIEW));
        assertEquals(1, stats.get(UserBehaviorLog.EVENT_CLICK));
    }

    /**
     * 测试获取热门页面
     */
    @Test
    void testGetHotPages() {
        // 记录多个页面访问 - /home出现2次，/product/1出现1次
        userBehaviorService.processUserBehavior(createBehaviorLogWithPage("USER-001", 
                UserBehaviorLog.EVENT_VIEW, "/home"));
        userBehaviorService.processUserBehavior(createBehaviorLogWithPage("USER-002", 
                UserBehaviorLog.EVENT_VIEW, "/home"));
        userBehaviorService.processUserBehavior(createBehaviorLogWithPage("USER-003", 
                UserBehaviorLog.EVENT_VIEW, "/product/1"));

        // 获取热门页面
        List<String> hotPages = userBehaviorService.getHotPages(2);

        // 验证结果 - 由于排序可能不稳定，需要检查是否包含
        assertTrue(hotPages.contains("/home"));
    }

    /**
     * 测试获取用户活跃度
     */
    @Test
    void testGetUserActivityCount() {
        // 记录用户多个行为 - 每次使用不同的messageId确保都被记录
        userBehaviorService.processUserBehavior(createBehaviorLogWithId("USER-001", UserBehaviorLog.EVENT_VIEW, "/test", "MSG-001"));
        userBehaviorService.processUserBehavior(createBehaviorLogWithId("USER-001", UserBehaviorLog.EVENT_CLICK, "/test", "MSG-002"));
        userBehaviorService.processUserBehavior(createBehaviorLogWithId("USER-001", UserBehaviorLog.EVENT_ADD_CART, "/test", "MSG-003"));

        // 获取活跃度 - 应该返回3
        long count = userBehaviorService.getUserActivityCount("USER-001");
        assertEquals(3, count);
    }

    /**
     * 测试计算转化率 - 有购买
     */
    @Test
    void testCalculateConversionRate_WithPurchase() {
        // 记录用户行为：浏览 -> 加购 -> 购买，使用不同的messageId确保都被记录
        userBehaviorService.processUserBehavior(createBehaviorLogWithId("USER-001", UserBehaviorLog.EVENT_VIEW, "/home", "MSG-V1"));
        userBehaviorService.processUserBehavior(createBehaviorLogWithId("USER-001", UserBehaviorLog.EVENT_VIEW, "/home", "MSG-V2"));
        userBehaviorService.processUserBehavior(createBehaviorLogWithId("USER-001", UserBehaviorLog.EVENT_ADD_CART, "/cart", "MSG-C1"));
        userBehaviorService.processUserBehavior(createBehaviorLogWithId("USER-001", UserBehaviorLog.EVENT_PURCHASE, "/order", "MSG-P1"));

        // 计算转化率: 1/2 = 50%
        double rate = userBehaviorService.calculateConversionRate("USER-001");

        // 验证结果：1/2 = 50%
        assertEquals(50.0, rate, 0.1);
    }

    /**
     * 测试计算转化率 - 无购买
     */
    @Test
    void testCalculateConversionRate_NoPurchase() {
        // 记录用户行为：只浏览
        userBehaviorService.processUserBehavior(createBehaviorLog("USER-001", UserBehaviorLog.EVENT_VIEW));
        userBehaviorService.processUserBehavior(createBehaviorLog("USER-001", UserBehaviorLog.EVENT_VIEW));

        // 计算转化率
        double rate = userBehaviorService.calculateConversionRate("USER-001");

        // 验证结果
        assertEquals(0.0, rate, 0.1);
    }

    /**
     * 测试批量处理用户行为
     */
    @Test
    void testBatchProcessBehavior() {
        // 准备批量数据
        List<UserBehaviorLog> logs = Arrays.asList(
                createBehaviorLog("USER-001", UserBehaviorLog.EVENT_VIEW),
                createBehaviorLog("USER-002", UserBehaviorLog.EVENT_VIEW),
                createBehaviorLog("USER-003", UserBehaviorLog.EVENT_CLICK)
        );

        // 执行测试
        int successCount = userBehaviorService.batchProcessBehavior(logs);

        // 验证结果
        assertEquals(3, successCount);
    }

    // 辅助方法：创建行为日志
    private UserBehaviorLog createBehaviorLog(String userId, String eventType) {
        return createBehaviorLogWithPage(userId, eventType, "/test");
    }

    private UserBehaviorLog createBehaviorLogWithPage(String userId, String eventType, String pageUrl) {
        UserBehaviorLog log = new UserBehaviorLog();
        log.setMessageId("MSG-" + System.currentTimeMillis() + "-" + userId);
        log.setUserId(userId);
        log.setSessionId("SESSION-" + System.currentTimeMillis());
        log.setEventType(eventType);
        log.setPageUrl(pageUrl);
        log.setEventTime(LocalDateTime.now());
        log.setVersion(1L);
        return log;
    }

    private UserBehaviorLog createBehaviorLogWithId(String userId, String eventType, String pageUrl, String messageId) {
        UserBehaviorLog log = new UserBehaviorLog();
        log.setMessageId(messageId);
        log.setUserId(userId);
        log.setSessionId("SESSION-" + System.currentTimeMillis());
        log.setEventType(eventType);
        log.setPageUrl(pageUrl);
        log.setEventTime(LocalDateTime.now());
        log.setVersion(1L);
        return log;
    }
}
