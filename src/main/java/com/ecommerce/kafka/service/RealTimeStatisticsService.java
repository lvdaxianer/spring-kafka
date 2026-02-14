package com.ecommerce.kafka.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 实时统计服务
 * 实现面试题15：实时统计场景
 * 实时计算订单量、销售额等指标
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class RealTimeStatisticsService {

    private static final Logger log = LoggerFactory.getLogger(RealTimeStatisticsService.class);

    private final Map<String, MetricData> metrics = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> orderCounters = new ConcurrentHashMap<>();
    private final Map<String, AtomicReference<BigDecimal>> amountAccumulators = new ConcurrentHashMap<>();
    private final List<OrderStatRecord> recentOrders = Collections.synchronizedList(new LinkedList<>());

    /**
     * 指标数据
     */
    static class MetricData {
        private String metricName;
        private long value;
        private long timestamp;

        public MetricData(String metricName, long value) {
            this.metricName = metricName;
            this.value = value;
            this.timestamp = System.currentTimeMillis();
        }

        public String getMetricName() {
            return metricName;
        }

        public long getValue() {
            return value;
        }

        public void setValue(long value) {
            this.value = value;
        }

        public long getTimestamp() {
            return timestamp;
        }
    }

    /**
     * 订单统计记录
     */
    static class OrderStatRecord {
        private String orderId;
        private BigDecimal amount;
        private String status;
        private LocalDateTime createTime;

        public OrderStatRecord(String orderId, BigDecimal amount, String status) {
            this.orderId = orderId;
            this.amount = amount;
            this.status = status;
            this.createTime = LocalDateTime.now();
        }

        public String getOrderId() {
            return orderId;
        }

        public BigDecimal getAmount() {
            return amount;
        }

        public String getStatus() {
            return status;
        }

        public LocalDateTime getCreateTime() {
            return createTime;
        }
    }

    /**
     * 记录订单统计
     * 实时更新订单量和销售额
     *
     * @param orderId  订单ID
     * @param amount   订单金额
     * @param status   订单状态
     */
    public void recordOrder(String orderId, BigDecimal amount, String status) {
        
        log.info("记录订单统计: orderId={}, amount={}, status={}", 
                orderId, amount, status);

        // 更新订单计数器
        String key = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd-HH"));
        orderCounters.computeIfAbsent(key, k -> new AtomicLong(0)).incrementAndGet();

        // 更新金额累加器
        amountAccumulators.computeIfAbsent(key, k -> new AtomicReference<>(BigDecimal.ZERO))
                .getAndUpdate(v -> v.add(amount));

        // 记录订单详情
        recentOrders.add(new OrderStatRecord(orderId, amount, status));

        // 限制最近订单记录数量
        if (recentOrders.size() > 10000) {
            recentOrders.remove(0);
        }

        log.info("订单统计更新成功: key={}, count={}, amount={}", 
                key, orderCounters.get(key).get(), 
                amountAccumulators.get(key).get());
    }

    /**
     * 获取实时订单量
     */
    public long getRealTimeOrderCount(String dateHour) {
        AtomicLong counter = orderCounters.get(dateHour);
        return counter != null ? counter.get() : 0;
    }

    /**
     * 获取实时销售额
     */
    public BigDecimal getRealTimeSales(String dateHour) {
        AtomicReference<BigDecimal> accumulator = amountAccumulators.get(dateHour);
        return accumulator != null ? accumulator.get() : BigDecimal.ZERO;
    }

    /**
     * 获取今日订单量
     */
    public long getTodayOrderCount() {
        String today = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
        
        return orderCounters.entrySet().stream()
                .filter(e -> e.getKey().startsWith(today))
                .mapToLong(e -> e.getValue().get())
                .sum();
    }

    /**
     * 获取今日销售额
     */
    public BigDecimal getTodaySales() {
        String today = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
        
        return amountAccumulators.entrySet().stream()
                .filter(e -> e.getKey().startsWith(today))
                .map(e -> e.getValue().get())
                .reduce(BigDecimal.ZERO, BigDecimal::add);
    }

    /**
     * 获取平均订单金额
     */
    public BigDecimal getAverageOrderAmount() {
        long totalCount = orderCounters.values().stream()
                .mapToLong(AtomicLong::get)
                .sum();
        
        BigDecimal totalAmount = amountAccumulators.values().stream()
                .map(AtomicReference::get)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        
        if (totalCount == 0) {
            return BigDecimal.ZERO;
        }
        
        return totalAmount.divide(BigDecimal.valueOf(totalCount), 2, BigDecimal.ROUND_HALF_UP);
    }

    /**
     * 获取最近N分钟的订单量
     */
    public long getRecentOrderCount(int minutes) {
        
        LocalDateTime cutoffTime = LocalDateTime.now().minusMinutes(minutes);
        
        return recentOrders.stream()
                .filter(r -> r.getCreateTime().isAfter(cutoffTime))
                .count();
    }

    /**
     * 获取最近N分钟的销售额
     */
    public BigDecimal getRecentSales(int minutes) {
        
        LocalDateTime cutoffTime = LocalDateTime.now().minusMinutes(minutes);
        
        return recentOrders.stream()
                .filter(r -> r.getCreateTime().isAfter(cutoffTime))
                .map(OrderStatRecord::getAmount)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
    }

    /**
     * 获取每秒查询率 (QPS)
     */
    public double calculateQPS() {
        
        long recentCount = getRecentOrderCount(1);
        return recentCount / 60.0;
    }

    /**
     * 获取每分钟事务率 (TPM)
     */
    public long calculateTPM() {
        
        return getRecentOrderCount(1);
    }

    /**
     * 获取峰值QPS
     */
    public double getPeakQPS() {
        
        Map<String, Long> hourlyCounts = new HashMap<>();
        
        orderCounters.forEach((key, counter) -> {
            String hour = key.substring(0, 13);
            hourlyCounts.merge(hour, counter.get(), Long::sum);
        });
        
        return hourlyCounts.values().stream()
                .mapToDouble(c -> c / 3600.0)
                .max()
                .orElse(0.0);
    }
}
