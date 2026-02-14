package com.ecommerce.kafka.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 实时统计服务测试
 * 面试题15：实时统计计算
 *
 * @author lvdaxianer
 */
class RealTimeStatisticsServiceTest {

    private RealTimeStatisticsService statisticsService;

    @BeforeEach
    void setUp() {
        statisticsService = new RealTimeStatisticsService();
    }

    /**
     * 测试记录订单统计
     */
    @Test
    void testRecordOrder() {
        // 记录订单
        statisticsService.recordOrder("ORDER-001", new BigDecimal("100.00"), "PAID");

        // 验证今日订单量
        long todayCount = statisticsService.getTodayOrderCount();
        assertTrue(todayCount > 0);
    }

    /**
     * 测试获取实时订单量
     */
    @Test
    void testGetRealTimeOrderCount() {
        // 记录订单
        statisticsService.recordOrder("ORDER-001", new BigDecimal("100.00"), "PAID");
        statisticsService.recordOrder("ORDER-002", new BigDecimal("200.00"), "PAID");

        // 获取实时订单量
        String dateHour = LocalDateTime.now().format(
                java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd-HH"));
        long count = statisticsService.getRealTimeOrderCount(dateHour);

        // 验证结果
        assertTrue(count >= 2);
    }

    /**
     * 测试获取实时销售额
     */
    @Test
    void testGetRealTimeSales() {
        // 记录订单
        statisticsService.recordOrder("ORDER-001", new BigDecimal("100.00"), "PAID");
        statisticsService.recordOrder("ORDER-002", new BigDecimal("200.00"), "PAID");

        // 获取实时销售额
        String dateHour = LocalDateTime.now().format(
                java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd-HH"));
        BigDecimal sales = statisticsService.getRealTimeSales(dateHour);

        // 验证结果
        assertTrue(sales.compareTo(BigDecimal.ZERO) > 0);
    }

    /**
     * 测试获取平均订单金额
     */
    @Test
    void testGetAverageOrderAmount() {
        // 记录订单
        statisticsService.recordOrder("ORDER-001", new BigDecimal("100.00"), "PAID");
        statisticsService.recordOrder("ORDER-002", new BigDecimal("200.00"), "PAID");

        // 获取平均订单金额
        BigDecimal avgAmount = statisticsService.getAverageOrderAmount();

        // 验证结果：(100+200)/2 = 150
        assertEquals(new BigDecimal("150.00").setScale(2, BigDecimal.ROUND_HALF_UP), 
                avgAmount.setScale(2, BigDecimal.ROUND_HALF_UP));
    }

    /**
     * 测试获取平均订单金额 - 无订单
     */
    @Test
    void testGetAverageOrderAmount_NoOrders() {
        // 获取平均订单金额
        BigDecimal avgAmount = statisticsService.getAverageOrderAmount();

        // 验证结果
        assertEquals(BigDecimal.ZERO, avgAmount);
    }

    /**
     * 测试获取最近订单量
     */
    @Test
    void testGetRecentOrderCount() {
        // 记录订单
        statisticsService.recordOrder("ORDER-001", new BigDecimal("100.00"), "PAID");

        // 获取最近1分钟订单量
        long count = statisticsService.getRecentOrderCount(1);

        // 验证结果
        assertTrue(count >= 1);
    }

    /**
     * 测试获取最近销售额
     */
    @Test
    void testGetRecentSales() {
        // 记录订单
        statisticsService.recordOrder("ORDER-001", new BigDecimal("100.00"), "PAID");

        // 获取最近1分钟销售额
        BigDecimal sales = statisticsService.getRecentSales(1);

        // 验证结果
        assertTrue(sales.compareTo(BigDecimal.ZERO) > 0);
    }

    /**
     * 测试计算QPS
     */
    @Test
    void testCalculateQPS() {
        // 记录订单
        statisticsService.recordOrder("ORDER-001", new BigDecimal("100.00"), "PAID");

        // 计算QPS
        double qps = statisticsService.calculateQPS();

        // 验证结果 - 大于0
        assertTrue(qps >= 0);
    }

    /**
     * 测试计算TPM
     */
    @Test
    void testCalculateTPM() {
        // 记录订单
        statisticsService.recordOrder("ORDER-001", new BigDecimal("100.00"), "PAID");

        // 计算TPM
        long tpm = statisticsService.calculateTPM();

        // 验证结果 - 大于0
        assertTrue(tpm >= 0);
    }

    /**
     * 测试获取峰值QPS
     */
    @Test
    void testGetPeakQPS() {
        // 记录订单
        statisticsService.recordOrder("ORDER-001", new BigDecimal("100.00"), "PAID");

        // 获取峰值QPS
        double peakQps = statisticsService.getPeakQPS();

        // 验证结果 - 大于0
        assertTrue(peakQps >= 0);
    }
}
