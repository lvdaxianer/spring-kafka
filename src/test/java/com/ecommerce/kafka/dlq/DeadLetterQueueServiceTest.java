package com.ecommerce.kafka.dlq;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * DeadLetterQueueService测试类
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@DisplayName("死信队列服务测试")
class DeadLetterQueueServiceTest {

    private DeadLetterQueueService dlqService;

    @TempDir
    Path tempDir;

    private String tempDirPath;

    @BeforeEach
    void setUp() {
        dlqService = new DeadLetterQueueService();
        tempDirPath = tempDir.toString();
        // 使用反射设置字段
        setField(dlqService, "dlqDirectory", tempDirPath);
        setField(dlqService, "filePrefix", "dlq-");
        setField(dlqService, "fileSuffix", ".log");
        setField(dlqService, "maxRetry", 3);
    }

    @AfterEach
    void tearDown() throws Exception {
        // 清理测试文件
        Files.walk(tempDir)
                .sorted((a, b) -> -a.compareTo(b))
                .forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (Exception e) {
                        // ignore
                    }
                });
    }

    @Test
    @DisplayName("写入死信队列-成功")
    void testWriteToDeadLetterQueue_Success() throws Exception {
        OrderMessage order = createTestOrder();
        Exception exception = new RuntimeException("测试异常");

        dlqService.writeToDeadLetterQueue(order, exception, 0, 100L, 3);

        // 验证文件已创建
        List<Path> files = Files.list(tempDir).toList();
        assertEquals(1, files.size());
        
        // 验证文件内容
        Path dlqFile = files.get(0);
        List<String> lines = Files.readAllLines(dlqFile);
        assertEquals(1, lines.size());
        
        String content = lines.get(0);
        assertTrue(content.contains("ORDER-001"));
        assertTrue(content.contains("测试异常"));
        assertTrue(content.contains("PENDING"));
    }

    @Test
    @DisplayName("写入死信队列-多条记录顺序追加")
    void testWriteToDeadLetterQueue_MultipleRecords() throws Exception {
        OrderMessage order1 = createTestOrder("ORDER-001");
        OrderMessage order2 = createTestOrder("ORDER-002");
        OrderMessage order3 = createTestOrder("ORDER-003");

        Exception exception = new RuntimeException("测试异常");

        dlqService.writeToDeadLetterQueue(order1, exception, 0, 100L, 3);
        dlqService.writeToDeadLetterQueue(order2, exception, 1, 101L, 3);
        dlqService.writeToDeadLetterQueue(order3, exception, 2, 102L, 3);

        // 验证文件内容
        Path dlqFile = Files.list(tempDir).findFirst().orElseThrow();
        List<String> lines = Files.readAllLines(dlqFile);
        assertEquals(3, lines.size());
        
        // 验证顺序
        assertTrue(lines.get(0).contains("ORDER-001"));
        assertTrue(lines.get(1).contains("ORDER-002"));
        assertTrue(lines.get(2).contains("ORDER-003"));
    }

    @Test
    @DisplayName("写入死信队列-包含完整异常信息")
    void testWriteToDeadLetterQueue_WithFullExceptionInfo() throws Exception {
        OrderMessage order = createTestOrder();
        Exception exception = new IllegalArgumentException("参数错误");

        dlqService.writeToDeadLetterQueue(order, exception, 0, 100L, 5);

        Path dlqFile = Files.list(tempDir).findFirst().orElseThrow();
        String content = Files.readString(dlqFile);
        
        assertTrue(content.contains("IllegalArgumentException"));
        assertTrue(content.contains("参数错误"));
        assertTrue(content.contains("\"retryCount\":5"));
        assertTrue(content.contains("\"partition\":0"));
        assertTrue(content.contains("\"offset\":100"));
    }

    @Test
    @DisplayName("判断是否写入死信队列-达到最大重试次数")
    void testShouldWriteToDeadLetterQueue_MaxRetryReached() {
        assertTrue(dlqService.shouldWriteToDeadLetterQueue(3));
        assertTrue(dlqService.shouldWriteToDeadLetterQueue(4));
        assertTrue(dlqService.shouldWriteToDeadLetterQueue(10));
    }

    @Test
    @DisplayName("判断是否写入死信队列-未达到最大重试次数")
    void testShouldWriteToDeadLetterQueue_NotMaxRetry() {
        assertFalse(dlqService.shouldWriteToDeadLetterQueue(0));
        assertFalse(dlqService.shouldWriteToDeadLetterQueue(1));
        assertFalse(dlqService.shouldWriteToDeadLetterQueue(2));
    }

    @Test
    @DisplayName("写入死信队列-null消息抛出异常")
    void testWriteToDeadLetterQueue_NullMessage() {
        Exception exception = new RuntimeException("测试异常");
        
        assertThrows(NullPointerException.class, () -> 
                dlqService.writeToDeadLetterQueue(null, exception, 0, 100L, 3));
    }

    @Test
    @DisplayName("写入死信队列-null异常抛出异常")
    void testWriteToDeadLetterQueue_NullException() {
        OrderMessage order = createTestOrder();
        
        assertThrows(NullPointerException.class, () -> 
                dlqService.writeToDeadLetterQueue(order, null, 0, 100L, 3));
    }

    @Test
    @DisplayName("写入死信队列-默认重试次数")
    void testWriteToDeadLetterQueue_DefaultRetryCount() throws Exception {
        OrderMessage order = createTestOrder();
        Exception exception = new RuntimeException("测试异常");

        // 使用默认重试次数的重载方法
        dlqService.writeToDeadLetterQueue(order, exception, 0, 100L);

        Path dlqFile = Files.list(tempDir).findFirst().orElseThrow();
        String content = Files.readString(dlqFile);
        
        // 默认重试次数应该是0
        assertTrue(content.contains("\"retryCount\":0"));
    }

    @Test
    @DisplayName("并发写入-顺序追加")
    void testWriteToDeadLetterQueue_SequentialWrite() throws Exception {
        int count = 10;
        
        // 顺序写入多条记录
        for (int i = 0; i < count; i++) {
            OrderMessage order = createTestOrder("ORDER-" + i);
            Exception exception = new RuntimeException("异常-" + i);
            dlqService.writeToDeadLetterQueue(order, exception, 0, i, 3);
        }

        // 验证所有记录都已写入
        Path dlqFile = Files.list(tempDir).findFirst().orElseThrow();
        List<String> lines = Files.readAllLines(dlqFile);
        assertEquals(count, lines.size());
        
        // 验证顺序
        for (int i = 0; i < count; i++) {
            assertTrue(lines.get(i).contains("ORDER-" + i));
        }
    }

    private OrderMessage createTestOrder() {
        return createTestOrder("ORDER-001");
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
}
