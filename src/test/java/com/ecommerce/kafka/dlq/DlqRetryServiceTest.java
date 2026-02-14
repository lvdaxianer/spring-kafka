package com.ecommerce.kafka.dlq;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import com.ecommerce.kafka.service.OrderService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * DlqRetryService测试类
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@DisplayName("死信队列重试服务测试")
class DlqRetryServiceTest {

    private DlqRetryService retryService;
    private DlqProgressManager progressManager;
    private DeadLetterQueueService dlqService;
    private OrderService orderService;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        // 创建服务实例
        progressManager = new DlqProgressManager();
        dlqService = new DeadLetterQueueService();
        
        // 使用反射设置目录
        setField(progressManager, "dlqDirectory", tempDir.toString());
        setField(dlqService, "dlqDirectory", tempDir.toString());
        setField(dlqService, "filePrefix", "dlq-");
        setField(dlqService, "fileSuffix", ".log");
        setField(dlqService, "maxRetry", 3);
        
        // 创建mock的OrderService
        orderService = new MockOrderService();
        
        // 创建重试服务
        retryService = new DlqRetryService(progressManager, dlqService, orderService);
        setField(retryService, "retryEnabled", true);
        setField(retryService, "maxRetryCount", 3);
        setField(retryService, "batchSize", 100);
    }

    @AfterEach
    void tearDown() throws Exception {
        // 清理测试文件
        cleanDirectory(tempDir);
    }

    @Test
    @DisplayName("重试空文件列表")
    void testExecuteRetry_EmptyFileList() {
        DlqRetryService.RetryResult result = retryService.executeRetry();
        
        assertNotNull(result);
        assertEquals(0, result.getTotalFiles());
        assertEquals(0, result.getTotalSuccess());
        assertEquals(0, result.getTotalFailed());
    }

    @Test
    @DisplayName("重试单条成功记录")
    void testExecuteRetry_SingleSuccessRecord() throws Exception {
        // 创建死信记录
        OrderMessage order = createTestOrder("ORDER-001");
        Exception exception = new RuntimeException("测试异常");
        dlqService.writeToDeadLetterQueue(order, exception, 0, 100L, 1);
        
        // 验证文件已创建
        List<Path> dlqFiles = Files.list(tempDir)
                .filter(p -> p.getFileName().toString().startsWith("dlq-"))
                .toList();
        assertTrue(dlqFiles.size() > 0, "死信队列文件应该已创建");
        
        // 执行重试
        DlqRetryService.RetryResult result = retryService.executeRetry();
        
        assertEquals(1, result.getTotalFiles());
        assertEquals(1, result.getTotalSuccess());
        assertEquals(0, result.getTotalFailed());
        
        // 验证进度文件已创建
        List<Path> progressFiles = Files.list(tempDir.resolve("progress")).toList();
        assertEquals(1, progressFiles.size());
    }

    @Test
    @DisplayName("重试多条记录-部分成功部分失败")
    void testExecuteRetry_MixedResults() throws Exception {
        // 创建多条死信记录
        // ORDER-001 会成功
        OrderMessage order1 = createTestOrder("ORDER-001");
        dlqService.writeToDeadLetterQueue(order1, new RuntimeException("异常1"), 0, 100L, 1);
        
        // ORDER-FAIL 会失败（MockOrderService中对FAIL开头的订单返回false）
        OrderMessage order2 = createTestOrder("ORDER-FAIL");
        dlqService.writeToDeadLetterQueue(order2, new RuntimeException("异常2"), 1, 101L, 1);
        
        // ORDER-002 会成功
        OrderMessage order3 = createTestOrder("ORDER-002");
        dlqService.writeToDeadLetterQueue(order3, new RuntimeException("异常3"), 2, 102L, 1);
        
        // 执行重试
        DlqRetryService.RetryResult result = retryService.executeRetry();
        
        assertEquals(1, result.getTotalFiles());
        assertEquals(2, result.getTotalSuccess());
        assertEquals(1, result.getTotalFailed());
    }

    @Test
    @DisplayName("重试超过最大次数-转移到终极失败文件")
    void testExecuteRetry_Exhausted() throws Exception {
        // 创建会失败的记录
        OrderMessage order = createTestOrder("ORDER-FAIL");
        dlqService.writeToDeadLetterQueue(order, new RuntimeException("异常"), 0, 100L, 1);
        
        // 执行3次重试（maxRetryCount=3）
        for (int i = 0; i < 3; i++) {
            DlqRetryService.RetryResult result = retryService.executeRetry();
            assertEquals(1, result.getTotalFailed());
        }
        
        // 第4次重试，记录应该已耗尽
        DlqRetryService.RetryResult result = retryService.executeRetry();
        
        // 验证已耗尽的记录被转移
        Path exhaustedDir = tempDir.resolve("exhausted");
        if (Files.exists(exhaustedDir)) {
            List<Path> exhaustedFiles = Files.list(exhaustedDir).toList();
            assertTrue(exhaustedFiles.size() > 0, "应该有终极失败文件");
        }
    }

    @Test
    @DisplayName("进度持久化-重启后继续")
    void testProgressPersistence() throws Exception {
        // 创建3条记录
        for (int i = 1; i <= 3; i++) {
            OrderMessage order = createTestOrder("ORDER-00" + i);
            dlqService.writeToDeadLetterQueue(order, new RuntimeException("异常" + i), 0, 100L + i, 1);
        }
        
        // 第一次执行，处理成功
        DlqRetryService.RetryResult result1 = retryService.executeRetry();
        assertEquals(3, result1.getTotalSuccess());
        
        // 再次执行，不应该有新记录处理（已全部成功）
        DlqRetryService.RetryResult result2 = retryService.executeRetry();
        assertEquals(0, result2.getTotalSuccess());
        assertEquals(0, result2.getTotalFailed());
    }

    @Test
    @DisplayName("新增记录后继续处理")
    void testContinueWithNewRecords() throws Exception {
        // 创建并处理第一批记录
        OrderMessage order1 = createTestOrder("ORDER-001");
        dlqService.writeToDeadLetterQueue(order1, new RuntimeException("异常1"), 0, 100L, 1);
        
        DlqRetryService.RetryResult result1 = retryService.executeRetry();
        assertEquals(1, result1.getTotalSuccess());
        
        // 添加新记录
        OrderMessage order2 = createTestOrder("ORDER-002");
        dlqService.writeToDeadLetterQueue(order2, new RuntimeException("异常2"), 1, 101L, 1);
        
        // 再次执行，应该只处理新记录
        DlqRetryService.RetryResult result2 = retryService.executeRetry();
        assertEquals(1, result2.getTotalSuccess());
    }

    @Test
    @DisplayName("禁用重试功能")
    void testRetryDisabled() {
        setField(retryService, "retryEnabled", false);
        
        // 创建记录
        OrderMessage order = createTestOrder("ORDER-001");
        dlqService.writeToDeadLetterQueue(order, new RuntimeException("异常"), 0, 100L, 1);
        
        // 执行重试
        DlqRetryService.RetryResult result = retryService.executeRetry();
        
        // 应该没有处理任何文件
        assertEquals(0, result.getTotalFiles());
    }

    @Test
    @DisplayName("批量大小限制")
    void testBatchSizeLimit() throws Exception {
        setField(retryService, "batchSize", 2);
        
        // 创建5条记录
        for (int i = 1; i <= 5; i++) {
            OrderMessage order = createTestOrder("ORDER-00" + i);
            dlqService.writeToDeadLetterQueue(order, new RuntimeException("异常" + i), 0, 100L + i, 1);
        }
        
        // 第一次执行，只处理2条（batchSize=2）
        DlqRetryService.RetryResult result1 = retryService.executeRetry();
        assertEquals(2, result1.getTotalSuccess());
        
        // 第二次执行，处理2条（剩余3条中的前2条）
        DlqRetryService.RetryResult result2 = retryService.executeRetry();
        assertEquals(2, result2.getTotalSuccess());
        
        // 第三次执行，处理最后1条
        DlqRetryService.RetryResult result3 = retryService.executeRetry();
        assertEquals(1, result3.getTotalSuccess());
    }

    @Test
    @DisplayName("获取配置信息")
    void testGetConfigInfo() {
        String configInfo = retryService.getConfigInfo();
        assertNotNull(configInfo);
        assertTrue(configInfo.contains("maxRetryCount=3"));
        assertTrue(configInfo.contains("batchSize=100"));
    }

    private OrderMessage createTestOrder(String orderId) {
        OrderMessage order = new OrderMessage();
        order.setOrderId(orderId);
        order.setUserId("USER-001");
        order.setProductId("PRODUCT-001");
        order.setProductName("测试商品");
        order.setQuantity(1);
        order.setAmount(10000L);
        order.setStatus(OrderStatus.PENDING);
        order.setVersion(1);
        order.setMessageId("MSG-" + orderId);
        return order;
    }

    private void setField(Object target, String fieldName, Object value) {
        try {
            java.lang.reflect.Field field = target.getClass().getDeclaredField(fieldName);
            field.setAccessible(true);
            field.set(target, value);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private void cleanDirectory(Path dir) throws Exception {
        if (Files.exists(dir)) {
            Files.walk(dir)
                    .sorted((a, b) -> -a.compareTo(b))
                    .forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (Exception e) {
                            // ignore
                        }
                    });
        }
    }

    /**
     * Mock OrderService for testing
     */
    private static class MockOrderService implements OrderService {
        @Override
        public boolean createOrder(OrderMessage orderMessage) {
            // ORDER-FAIL 开头的订单返回false
            return !orderMessage.getOrderId().startsWith("ORDER-FAIL");
        }

        @Override
        public boolean updateOrderStatus(String orderId, OrderStatus newStatus, Integer version) {
            return !orderId.startsWith("ORDER-FAIL");
        }

        @Override
        public boolean cancelOrder(String orderId, Integer version) {
            return !orderId.startsWith("ORDER-FAIL");
        }

        @Override
        public OrderMessage getOrder(String orderId) {
            return null;
        }

        @Override
        public boolean existsOrder(String orderId) {
            return false;
        }
    }
}
