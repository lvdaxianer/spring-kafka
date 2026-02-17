package com.ecommerce.kafka.integration;

import com.ecommerce.kafka.EcommerceKafkaApplication;
import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import com.ecommerce.kafka.producer.OrderMessageProducer;
import com.ecommerce.kafka.service.OrderService;
import com.ecommerce.kafka.util.IdempotentManager;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 并发消费测试
 * <p>
 * 测试目标：
 * 1. 并发发送10000+条消息，每条消息使用不同的orderId
 * 2. 验证消息分流到不同分区
 * 3. 验证消费者能正确并发处理所有消息
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@SpringBootTest(classes = {EcommerceKafkaApplication.class, ConcurrentConsumerTest.TestConfig.class})
@EmbeddedKafka(partitions = 3, brokerProperties = {
        "listeners=PLAINTEXT://localhost:9092",
        "port=9092"
})
@DirtiesContext
@DisplayName("并发消费测试")
class ConcurrentConsumerTest {

    @Configuration
    static class TestConfig {
        @Value("${spring.embedded.kafka.brokers:localhost:9092}")
        private String bootstrapServers;

        @Bean
        public ProducerFactory<String, Object> producerFactory() {
            Map<String, Object> configProps = new HashMap<>();
            configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.springframework.kafka.support.serializer.JsonSerializer.class);
            return new DefaultKafkaProducerFactory<>(configProps);
        }

        @Bean
        public ProducerFactory<String, OrderMessage> orderMessageProducerFactory() {
            Map<String, Object> configProps = new HashMap<>();
            configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.springframework.kafka.support.serializer.JsonSerializer.class);
            return new DefaultKafkaProducerFactory<>(configProps);
        }

        @Bean
        @Primary
        public KafkaTemplate<String, Object> kafkaTemplate() {
            return new KafkaTemplate<>(producerFactory());
        }

        @Bean
        public KafkaTemplate<String, OrderMessage> orderMessageKafkaTemplate() {
            return new KafkaTemplate<>(orderMessageProducerFactory());
        }
    }

    @Autowired
    private OrderMessageProducer producer;

    @Autowired
    private OrderService orderService;

    @Autowired
    private IdempotentManager idempotentManager;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    private static final int MESSAGE_COUNT = 10000;
    private static final int THREAD_COUNT = 100;

    @BeforeEach
    void setUp() {
        if (orderService instanceof com.ecommerce.kafka.service.OrderServiceImpl impl) {
            impl.clear();
        }
        idempotentManager.clear();
    }

    @Test
    @DisplayName("并发消费测试-10000条消息分流到不同分区")
    void testConcurrentConsumerWith10000Messages() throws Exception {
        System.out.println("========================================");
        System.out.println("       并发消费测试开始");
        System.out.println("========================================");
        System.out.println("消息总数: " + MESSAGE_COUNT);
        System.out.println("并发线程数: " + THREAD_COUNT);
        System.out.println("----------------------------------------");

        long startTime = System.currentTimeMillis();

        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        CountDownLatch sendLatch = new CountDownLatch(MESSAGE_COUNT);
        
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failCount = new AtomicInteger(0);
        List<String> orderIds = new ArrayList<>(MESSAGE_COUNT);

        List<PartitionInfo> partitionInfos = new CopyOnWriteArrayList<>();

        for (int i = 1; i <= MESSAGE_COUNT; i++) {
            final String orderId = "ORDER-" + String.format("%05d", i);
            orderIds.add(orderId);
        }

        for (String orderId : orderIds) {
            executor.submit(() -> {
                try {
                    OrderMessage order = createTestOrder(orderId);
                    var result = producer.sendSync(order);
                    
                    int partition = result.getRecordMetadata().partition();
                    long offset = result.getRecordMetadata().offset();
                    partitionInfos.add(new PartitionInfo(partition, offset));
                    
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    failCount.incrementAndGet();
                    System.err.println("发送失败: " + orderId + ", error: " + e.getMessage());
                } finally {
                    sendLatch.countDown();
                }
            });
        }

        boolean sendResult = sendLatch.await(120, TimeUnit.SECONDS);
        long sendEndTime = System.currentTimeMillis();
        
        System.out.println("发送完成状态: " + (sendResult ? "成功" : "超时/失败"));
        System.out.println("发送成功数量: " + successCount.get());
        System.out.println("发送失败数量: " + failCount.get());
        System.out.println("发送耗时: " + (sendEndTime - startTime) + " ms");
        System.out.println("----------------------------------------");

        assertTrue(sendResult, "消息发送应该完成");
        assertEquals(MESSAGE_COUNT, successCount.get(), "成功发送数量应该等于消息总数");

        System.out.println("等待消费处理...");
        System.out.println("----------------------------------------");

        boolean consumed = waitForConsumption(MESSAGE_COUNT, 120);
        
        long consumeEndTime = System.currentTimeMillis();

        System.out.println("消费完成状态: " + (consumed ? "成功" : "失败"));
        System.out.println("消费记录数: " + idempotentManager.getRecordCount());
        System.out.println("消费耗时: " + (consumeEndTime - sendEndTime) + " ms");
        System.out.println("总耗时: " + (consumeEndTime - startTime) + " ms");
        System.out.println("----------------------------------------");

        assertTrue(consumed, "消息应该被消费完成");
        assertEquals(MESSAGE_COUNT, idempotentManager.getRecordCount(), "消费记录数应该等于消息总数");

        System.out.println("分区分布统计:");
        System.out.println("----------------------------------------");
        
        java.util.Map<Integer, Long> partitionCount = new java.util.concurrent.ConcurrentHashMap<>();
        for (PartitionInfo info : partitionInfos) {
            partitionCount.merge(info.partition, 1L, Long::sum);
        }

        partitionCount.forEach((partition, count) -> {
            double percentage = (count * 100.0) / MESSAGE_COUNT;
            System.out.printf("  分区 %d: %d 条消息 (%.2f%%)%n", partition, count, percentage);
        });

        System.out.println("----------------------------------------");
        
        int partitionCountSize = partitionCount.size();
        System.out.println("消息分布的分区数: " + partitionCountSize);
        
        assertTrue(partitionCountSize >= 2, "消息应该分布在至少2个分区");

        System.out.println("----------------------------------------");
        System.out.println("打印前10条消费记录:");
        System.out.println("----------------------------------------");
        
        int printCount = 0;
        for (String orderId : orderIds) {
            if (printCount >= 10) {
                break;
            }
            Integer version = idempotentManager.getCurrentVersion(orderId);
            if (version != null) {
                System.out.printf("  OrderId: %s, Version: %d%n", orderId, version);
                printCount++;
            }
        }

        System.out.println("----------------------------------------");
        System.out.println("打印最后10条消费记录:");
        System.out.println("----------------------------------------");
        
        for (int i = orderIds.size() - 10; i < orderIds.size(); i++) {
            String orderId = orderIds.get(i);
            Integer version = idempotentManager.getCurrentVersion(orderId);
            if (version != null) {
                System.out.printf("  OrderId: %s, Version: %d%n", orderId, version);
            }
        }

        System.out.println("----------------------------------------");
        System.out.println("       并发消费测试完成");
        System.out.println("========================================");

        executor.shutdown();
    }

    private boolean waitForConsumption(int expectedCount, int timeoutSeconds) throws InterruptedException {
        long startTime = System.currentTimeMillis();
        long timeoutMillis = timeoutSeconds * 1000L;
        
        while (System.currentTimeMillis() - startTime < timeoutMillis) {
            int currentCount = idempotentManager.getRecordCount();
            if (currentCount >= expectedCount) {
                return true;
            }
            if (currentCount > 0) {
                System.out.println("  已消费: " + currentCount + "/" + expectedCount);
            }
            Thread.sleep(500);
        }
        return false;
    }

    private OrderMessage createTestOrder(String orderId) {
        OrderMessage order = new OrderMessage();
        order.setOrderId(orderId);
        order.setUserId("USER-" + orderId.substring(6));
        order.setProductId("PRODUCT-" + (Integer.parseInt(orderId.substring(6)) % 1000));
        order.setProductName("测试商品-" + orderId);
        order.setQuantity(1);
        order.setAmount(10000L);
        order.setStatus(OrderStatus.PENDING);
        order.setVersion(1);
        
        if (StringUtils.isBlank(order.getMessageId())) {
            order.generateMessageId();
        }
        
        return order;
    }

    private static class PartitionInfo {
        private final int partition;
        private final long offset;

        public PartitionInfo(int partition, long offset) {
            this.partition = partition;
            this.offset = offset;
        }

        public int getPartition() {
            return partition;
        }

        public long getOffset() {
            return offset;
        }
    }
}
