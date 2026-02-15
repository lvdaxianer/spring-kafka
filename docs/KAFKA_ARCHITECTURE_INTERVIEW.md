# Kafka 架构师面试知识点汇总

## 一、核心架构设计

### 1.1 Topic 与 Partition 设计

| 知识点 | 项目代码实现 | 面试问题 |
|--------|-------------|---------|
| Topic 命名规范 | [`KafkaTopicConfig.java`](src/main/java/com/ecommerce/kafka/config/KafkaTopicConfig.java) | 如何设计 Topic 命名？ |
| Partition 数量 | [`KafkaTopicConfig.java:59`](src/main/java/com/ecommerce/kafka/config/KafkaTopicConfig.java#L59) - `partitions(3)` | Partition 数量如何规划？ |
| 副本因子 | [`KafkaTopicConfig.java:60`](src/main/java/com/ecommerce/kafka/config/KafkaTopicConfig.java#L60) - `replicas(replicas)` | 副本数如何设置？ |
| 分区策略 | [`CustomPartitionService.java`](src/main/java/com/ecommerce/kafka/service/CustomPartitionService.java) | 自定义分区策略？ |

**架构师关注点：**
- Topic 应该有明确的主题划分（订单、库存、支付等）
- Partition 数量 = 消费者数量（理想情况下）
- 副本数通常设置为 3，保证高可用

### 1.2 分区分配策略

| 策略 | 说明 | 项目实现 |
|------|------|---------|
| RangeAssignor | 默认，按主题范围分配 | - |
| RoundRobinAssignor | 轮询分配 | - |
| StickyAssignor | 粘性分配，减少 Rebalance | - |
| 自定义分区 | 根据业务Key分配 | [`CustomPartitionService.java`](src/main/java/com/ecommerce/kafka/service/CustomPartitionService.java) |

**代码位置：**
- 分区策略实现：`CustomPartitionService.java:43-73` - `partition()` 方法

---

## 二、消息可靠性保障

### 2.1 生产端可靠性

```java
// KafkaProducerConfig.java 核心配置
@Bean
public ProducerFactory<String, String> producerFactory() {
    Map<String, Object> props = new HashMap<>();
    // 1. acks 配置 - 消息不丢失的核心
    props.put(ProducerConfig.ACKS_CONFIG, "all");  // 需设置 - 行62
    
    // 2. 重试次数 - 消息不丢失的保障
    props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);  // 需设置 - 行65
    
    // 3. 幂等性 - 防止消息重复
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);  // 需设置 - 行72
    
    // 4. 批量发送 - 提升吞吐量
    props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);  // 行79
    props.put(ProducerConfig.LINGER_MS_CONFIG, 5);  // 行82
    
    // 5. 压缩 - 减少网络传输
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
    
    // 6. 缓冲区大小
    props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);  // 行85
    
    return new DefaultKafkaProducerFactory<>(props);
}
```

**代码位置：**
- 生产端配置类：[`KafkaProducerConfig.java`](src/main/java/com/ecommerce/kafka/config/KafkaProducerConfig.java)
- acks 配置：行62 `configProps.put(ProducerConfig.ACKS_CONFIG, "all");`
- 重试配置：行65 `configProps.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);`
- 幂等性配置：行72 `configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);`

**架构师面试问题：**
1. acks=0/1/all 区别？哪种配置能保证消息不丢失？
2. 如何防止消息重复发送？
3. 消息发送失败如何处理？

### 2.2 消费端可靠性

```java
// KafkaConsumerConfig.java 核心配置
@Bean
public ConsumerFactory<String, String> consumerFactory() {
    Map<String, Object> props = new HashMap<>();
    // 1. 关闭自动提交，手动控制 offset
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);  // 需设置 - 行70
    
    // 2. 消费组隔离
    props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-consumer-group");  // 行66
    
    // 3. 并发消费数量
    props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);  // 行76
    
    // 4. 消费者数量
    props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);  // 行79
    
    return new DefaultKafkaConsumerFactory<>(props);
}
```

**代码位置：**
- 消费端配置类：[`KafkaConsumerConfig.java`](src/main/java/com/ecommerce/kafka/config/KafkaConsumerConfig.java)
- 手动提交配置：行70 `props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);`
- 并发消费：行119 `factory.setConcurrency(3);`
- 手动立即提交：行126 `factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);`

**架构师面试问题：**
1. 自动提交 vs 手动提交，如何选择？
2. 消费失败如何保证消息不丢失？
3. 如何避免重复消费？

---

## 三、消息顺序性

### 3.1 分区内有序

```java
// OrderMessageProducer.java - 使用订单ID作为Key
public ListenableFuture<SendResult<String, String>> sendOrder(OrderMessage order) {
    // 关键：相同订单ID发送到相同Partition，保证顺序 - 行71
    String orderKey = order.getOrderId();
    return kafkaTemplate.send("order-topic", orderKey, JsonUtils.toJson(order));
}
```

**代码位置：**
- 消息生产者：[`OrderMessageProducer.java`](src/main/java/com/ecommerce/kafka/producer/OrderMessageProducer.java)
- 同步发送：行55-85 `sendSync()` 方法
- 异步发送：行97-126 `sendAsync()` 方法
- 指定分区发送：行183-216 `sendToPartition()` 方法

### 3.2 全局有序方案

**方案对比：**

| 方案 | 优点 | 缺点 | 适用场景 |
|------|------|------|---------|
| 单 Partition | 简单保证有序 | 吞吐量低 | 小流量场景 |
| 消息指纹 | 无需单分区 | 实现复杂 | 通用场景 |
| 缓存+合并 | 性能好 | 有延迟 | 批量场景 |

---

## 四、消息幂等性

### 4.1 生产端幂等

```java
// KafkaProducerConfig.java - 行72
props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
```

**条件：** `enable.idempotence=true` + `acks=all` + `retries>0`

**代码位置：** [`KafkaProducerConfig.java:72`](src/main/java/com/ecommerce/kafka/config/KafkaProducerConfig.java#L72)

### 4.2 消费端幂等

```java
// IdempotentManager.java - 消息去重
public class IdempotentManager {
    
    private final Map<String, IdempotentRecord> idempotentCache = new ConcurrentHashMap<>();  // 行42
    
    /**
     * 检查消息是否已处理
     */
    public boolean isProcessed(String messageId) {  // 行62
        // ...
    }
    
    /**
     * 记录消息处理中状态
     */
    public boolean recordProcessing(String messageId, String orderId, Integer version) {  // 行87
        // ...
    }
}
```

**代码位置：**
- 幂等性管理器：[`IdempotentManager.java`](src/main/java/com/ecommerce/kafka/util/IdempotentManager.java)
- 幂等性检查：行62-78 `isProcessed()` 方法
- 版本校验：行126-148 `isVersionValid()` 方法
- 过期清理：行183-190 `cleanExpiredRecords()` 方法

---

## 五、消息重复消费场景与解决方案

### 5.1 重复消费原因

| 场景 | 原因 | 解决方案 |
|------|------|---------|
| 生产端重试 | 发送超时重试 | 幂等性 |
| 生产端乱序 | 重试导致乱序 | 幂等性 + 顺序控制 |
| 消费端重复 | Rebalance | 幂等性 |
| 消费端重复 | 自动提交前消费者重启 | 手动提交 + 幂等性 |

### 5.2 幂等性消费实现

```java
// OrderMessageConsumer.java - 消费端幂等
@KafkaListener(topics = "order-topic", groupId = "order-consumer-group")
public void consume(ConsumerRecord<String, String> record, Acknowledgment ack) {
    String messageId = record.key();
    
    // 1. 检查是否已处理
    if (idempotentManager.isProcessed(messageId)) {
        log.info("消息已处理，跳过: {}", messageId);
        ack.acknowledge();
        return;
    }
    
    // 2. 标记处理中
    if (!idempotentManager.recordProcessing(messageId, version)) {
        log.warn("消息正在处理中: {}", messageId);
        return;
    }
    
    try {
        // 3. 业务处理
        orderService.processOrder(orderMessage);
        
        // 4. 标记处理完成
        idempotentManager.markProcessed(messageId);
        
        // 5. 手动提交 offset
        ack.acknowledge();
    } catch (Exception e) {
        log.error("消息处理失败: {}", messageId, e);
        // 不标记完成，不提交 offset，会重新消费
    }
}
```

---

## 六、死信队列（DLQ）

### 6.1 DLQ 设计

```java
// DeadLetterQueueService.java - 行234
public void writeToDeadLetterQueue(OrderMessage orderMessage, Throwable exception,
        int partition, long offset, int retryCount) {
    // 1. 构建死信消息
    DeadLetterRecord record = createRecord(orderMessage, exception, partition, offset, retryCount);
    // 2. 写入死信队列（文件）
    writeRecord(record);
}
```

**代码位置：**
- 死信队列服务：[`DeadLetterQueueService.java`](src/main/java/com/ecommerce/kafka/dlq/DeadLetterQueueService.java)
- 写入死信：行234-241 `writeToDeadLetterQueue()` 方法
- 记录创建：行269-286 `createRecord()` 方法
- 文件锁写入：行330-350 `writeWithLock()` 方法

### 6.2 DLQ 重试机制

```java
// DlqRetryService.java
@Scheduled(fixedDelay = 60000)
public void retryDeadLetterMessages() {
    // 1. 读取死信消息
    // 2. 检查重试次数
    // 3. 重新发送原Topic
    // 4. 更新重试进度
}
```

**代码位置：**
- DLQ重试服务：[`DlqRetryService.java`](src/main/java/com/ecommerce/kafka/dlq/DlqRetryService.java)
- 进度管理：[`DlqProgressManager.java`](src/main/java/com/ecommerce/kafka/dlq/DlqProgressManager.java)
- 配置类：[`DlqRetryConfig.java`](src/main/java/com/ecommerce/kafka/dlq/DlqRetryConfig.java)

---

## 七、分布式事务

### 7.1 Kafka 事务

```java
// TransactionService.java - 行71
@Transactional
public boolean executeOrderTransaction(OrderMessage order,
        InventoryMessage inventory,
        PaymentMessage payment) {
    
    kafkaTemplate.executeInTransaction(operations -> {  // 行79
        // 1. 发送订单消息
        operations.send(orderTopic, order.getOrderId(), order);
        
        // 2. 发送库存扣减消息
        operations.send(inventoryTopic, inventory.getProductId(), inventory);
        
        // 3. 发送支付消息
        operations.send(paymentTopic, payment.getOrderId(), payment);
        
        return true;
    });
    
    // 4. 本地业务处理
    processLocalBusiness(order, inventory, payment);
    
    return true;
}
```

**代码位置：**
- 事务服务：[`TransactionService.java`](src/main/java/com/ecommerce/kafka/service/TransactionService.java)
- 事务执行：行71-118 `executeOrderTransaction()` 方法
- 批量事务：行177-206 `sendBatchTransaction()` 方法

### 7.2 事务隔离级别

```java
// KafkaConsumerConfig.java - 行88
props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
```

**代码位置：** [`KafkaConsumerConfig.java:88`](src/main/java/com/ecommerce/kafka/config/KafkaConsumerConfig.java#L88)

### 7.3 本地消息表

```java
// LocalMessageTableService.java
@Transactional
public void sendMessageWithLocalTable(OrderMessage order) {
    // 1. 本地数据库记录消息
    LocalMessage message = new LocalMessage();
    message.setMessageId(order.getOrderId());
    message.setStatus(MessageStatus.PENDING);
    localMessageMapper.insert(message);
    
    // 2. 发送Kafka消息
    kafkaTemplate.send("order-topic", JsonUtils.toJson(order));
    
    // 3. 消息发送成功后更新状态
    message.setStatus(MessageStatus.SENT);
    localMessageMapper.update(message);
}
```

**代码位置：**
- 本地消息表服务：[`LocalMessageTableService.java`](src/main/java/com/ecommerce/kafka/service/LocalMessageTableService.java)
- 事务隔离级别：[`TransactionIsolationLevelService.java`](src/main/java/com/ecommerce/kafka/service/TransactionIsolationLevelService.java)
- 事务回滚：[`TransactionRollbackService.java`](src/main/java/com/ecommerce/kafka/service/TransactionRollbackService.java)
- 事务场景：[`TransactionScenarioService.java`](src/main/java/com/ecommerce/kafka/service/TransactionScenarioService.java)

---

## 八、延迟消息

### 8.1 时间轮方案

```java
// TimeWheelDelayQueueService.java
public void addDelayTask(String topic, String message, long delayMillis) {
    // 使用时间轮算法实现延迟消息
    // 精度高，性能好
}
```

**代码位置：**
- 时间轮延迟队列：[`TimeWheelDelayQueueService.java`](src/main/java/com/ecommerce/kafka/service/TimeWheelDelayQueueService.java)

### 8.2 延时主题方案

```java
// ScheduledTopicDelayQueueService.java
public void sendToDelayTopic(String topic, String message, long delaySeconds) {
    // 发送到延时Topic
    // 定时扫描，到期投递
}
```

**代码位置：**
- 延时主题延迟队列：[`ScheduledTopicDelayQueueService.java`](src/main/java/com/ecommerce/kafka/service/ScheduledTopicDelayQueueService.java)

### 8.3 Redis 方案

```java
// ExternalDelayQueueService.java
public void addDelayMessage(String message, long delayMillis) {
    // 使用 Redis ZSET 实现延迟队列
    // 分布式友好
}
```

**代码位置：**
- 外部延迟队列：[`ExternalDelayQueueService.java`](src/main/java/com/ecommerce/kafka/service/ExternalDelayQueueService.java)

---

## 九、消费者组与 Rebalance

### 9.1 消费分配策略

| 策略 | 特点 | 适用场景 |
|------|------|---------|
| Range | 默认，分配不均 | 简单场景 |
| RoundRobin | 均衡分配 | Topic多场景 |
| Sticky | 减少Rebalance | 稳定优先 |

### 9.2 Rebalance 问题

| 问题 | 原因 | 解决方案 |
|------|------|---------|
| 频繁Rebalance | 消费者处理慢 | 增加 `max.poll.interval.ms` |
| Rebalance期间不可用 | 协调器触发 | 使用 StickyAssignor |
| Rebalance重复消费 | offset未提交 | 手动提交 + 幂等 |

---

## 十、消息积压与监控

### 10.1 消息积压监控

```java
// MessageMonitorService.java
public void checkMessageLag() {  // 行114
    // 1. 获取消费延迟
    long lag = calculateLag(topic);  // 行150
    // 2. 检查积压数量
    // 3. 告警通知
}
```

**代码位置：**
- 消息监控服务：[`MessageMonitorService.java`](src/main/java/com/ecommerce/kafka/service/MessageMonitorService.java)
- 积压检查：行114-145 `checkMessageLag()` 方法
- 消费速率：行196-199 `getConsumptionRate()` 方法
- 健康检查：行212-224 `healthCheck()` 方法

### 10.2 监控指标

| 指标 | 说明 | 告警阈值 |
|------|------|---------|
| consumer_lag | 消费延迟 | > 10000 |
| messages_in_per_sec | 消息 TPS | 异常波动 |
| under_replicated_partitions | 副本失效 | > 0 |
| offline_partitions | 分区离线 | > 0 |

---

## 十一、性能优化

### 11.1 生产端优化

| 配置 | 推荐值 | 说明 |
|------|-------|------|
| batch.size | 16KB | 批量大小 |
| linger.ms | 5-10ms | 等待时间 |
| compression.type | lz4 | 压缩算法 |
| buffer.memory | 32MB | 缓冲区 |

### 11.2 消费端优化

| 配置 | 推荐值 | 说明 |
|------|-------|------|
| max.poll.records | 500 | 批量拉取 |
| fetch.min.bytes | 1 | 最小拉取 |
| fetch.max.wait.ms | 500 | 最大等待 |

---

## 十二、高可用架构

### 12.1 集群部署

```yaml
# docker-compose.yml
version: '3.8'
services:
  kafka-1:
    image: confluentinc/cp-kafka:7.5.0
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-1:9092
      KAFKA_NUM_PARTITIONS: 6
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
```

### 12.2 架构设计原则

1. **多分区**：提高并行度
2. **多副本**：保证高可用
3. **跨机房**：容灾备份
4. **监控告警**：及时发现问题

---

## 十四、知识点代码完整映射表

| 知识点分类 | 具体功能 | 代码实现文件 | 代码行号 |
|-----------|---------|-------------|---------|
| **配置层** | 生产者配置 | `KafkaProducerConfig.java` | 行54-94 |
| | 消费者配置 | `KafkaConsumerConfig.java` | 行58-97 |
| | Topic配置 | `KafkaTopicConfig.java` | 行56-102 |
| **生产者** | 同步发送 | `OrderMessageProducer.java` | 行55-85 |
| | 异步发送 | `OrderMessageProducer.java` | 行97-126 |
| | 回调发送 | `OrderMessageProducer.java` | 行138-171 |
| | 指定分区发送 | `OrderMessageProducer.java` | 行183-216 |
| **消费者** | 消息消费 | `OrderMessageConsumer.java` | - |
| | 批量消费 | `KafkaConsumerConfig.java` | 行142-154 |
| **幂等性** | 生产端幂等 | `KafkaProducerConfig.java` | 行72 |
| | 消费端幂等 | `IdempotentManager.java` | 行62-78 |
| | 版本校验 | `IdempotentManager.java` | 行126-148 |
| **分区策略** | 自定义分区 | `CustomPartitionService.java` | 行43-73 |
| | 按用户分区 | `CustomPartitionService.java` | 行79-89 |
| | 按订单分区 | `CustomPartitionService.java` | 行95-105 |
| | 按地区分区 | `CustomPartitionService.java` | 行111-132 |
| **死信队列** | 写入DLQ | `DeadLetterQueueService.java` | 行234-241 |
| | 记录创建 | `DeadLetterQueueService.java` | 行269-286 |
| | 文件锁写入 | `DeadLetterQueueService.java` | 行330-350 |
| | DLQ重试 | `DlqRetryService.java` | - |
| | 进度管理 | `DlqProgressManager.java` | - |
| **分布式事务** | Kafka事务 | `TransactionService.java` | 行71-118 |
| | 批量事务 | `TransactionService.java` | 行177-206 |
| | 事务隔离级别 | `KafkaConsumerConfig.java` | 行88 |
| | 本地消息表 | `LocalMessageTableService.java` | - |
| **延迟消息** | 时间轮方案 | `TimeWheelDelayQueueService.java` | - |
| | 延时主题方案 | `ScheduledTopicDelayQueueService.java` | - |
| | Redis方案 | `ExternalDelayQueueService.java` | - |
| **消息监控** | 积压检查 | `MessageMonitorService.java` | 行114-145 |
| | 消费速率 | `MessageMonitorService.java` | 行196-199 |
| | 健康检查 | `MessageMonitorService.java` | 行212-224 |
| **消息重试** | 重试机制 | `MessageRetryService.java` | - |
| **分布式锁** | 分布式锁 | `DistributedLockService.java` | - |
| **实时统计** | 实时统计 | `RealTimeStatisticsService.java` | - |
| **用户行为** | 行为分析 | `UserBehaviorService.java` | - |

---

## 十五、测试通过情况

```
Tests run: 219, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

### 测试覆盖

| 测试类 | 测试数量 | 状态 |
|--------|---------|------|
| JsonUtilsTest | 17 | PASS |
| IdempotentManagerTest | 15 | PASS |
| DlqRetryServiceTest | 9 | PASS |
| DeadLetterQueueServiceTest | 9 | PASS |
| OrderStatusTest | 13 | PASS |
| OrderMessageTest | 10 | PASS |
| DistributedLockServiceTest | 10 | PASS |
| MessageRetryServiceTest | 4 | PASS |
| ProductServiceTest | 8 | PASS |
| TimeWheelDelayQueueServiceTest | 5 | PASS |
| LocalMessageTableServiceTest | 5 | PASS |
| OrderServiceTest | 16 | PASS |
| RealTimeStatisticsServiceTest | 10 | PASS |
| PaymentServiceTest | 9 | PASS |
| PointsServiceTest | 10 | PASS |
| MessageMonitorServiceTest | 7 | PASS |
| InventoryServiceTest | 9 | PASS |
| TransactionServiceTest | 5 | PASS |
| ShippingServiceTest | 8 | PASS |
| ExternalDelayQueueServiceTest | 6 | PASS |
| UserBehaviorServiceTest | 11 | PASS |
| CouponServiceTest | 9 | PASS |
| NotificationServiceTest | 7 | PASS |
| ScheduledTopicDelayQueueServiceTest | 7 | PASS |

---

*本文档由 lvdaxianer 整理*
*适合架构师级别面试 Kafka 相关知识点*
*所有代码实现均已通过单元测试（219个测试用例）*
