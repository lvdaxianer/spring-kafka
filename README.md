# Spring Kafka 电商消息系统

基于 Spring Boot 3.2 + Spring Kafka 3.1 的电商场景消息系统，提供完整的订单消息生产与消费流程。

## 技术栈

| 组件 | 版本 |
|------|------|
| Java | 17+ |
| Spring Boot | 3.2.0 |
| Spring Kafka | 3.1.0 |
| Apache Kafka | 3.6 |

## 核心功能

### 1. 完整的生产者-消费者流程
- **生产者**：支持同步/异步/回调三种发送模式
- **消费者**：单条消费 + 手动提交offset
- **Topic管理**：自动创建订单Topic和死信队列

### 2. 全链路消息不丢失
```
生产端                          消费端
┌─────────┐                    ┌─────────┐
│acks=all │ ──────────────────▶│手动提交  │
│无限重试  │                    │offset   │
└─────────┘                    └─────────┘
```

### 3. 消息幂等性保证
- **生产端**：`enable.idempotence=true`，Broker自动去重
- **消费端**：`IdempotentManager`记录已处理消息ID

### 4. 高并发订单状态有序性
- 分区Key = 订单ID，同一订单消息进入同一分区
- 版本号乐观锁，防止乱序消费
- 状态机校验，非法状态转换直接拒绝

### 5. 死信队列（DLQ）
消费失败的消息写入本地文件，便于后续人工处理或重试：
```
logs/dlq/
├── dlq-2024-01-01.log
├── dlq-2024-01-02.log
└── dlq-2024-01-03.log
```

**特点**：
- 顺序追加写入，只添加不删除
- 文件锁保护，多线程安全
- 按天滚动，便于管理
- JSON格式，包含完整异常信息

## 满足电商高并发场景的关键设计

### 1. 消息可靠性（不丢失）
| 配置项 | 值 | 作用 |
|--------|-----|------|
| `acks` | all | 所有ISR副本确认才算成功 |
| `retries` | Integer.MAX_VALUE | 无限重试直到成功 |
| `enable.idempotence` | true | 幂等生产者，防止重复 |
| `enable.auto.commit` | false | 手动提交，处理成功才提交 |

### 2. 顺序性保证
```java
// 订单ID作为分区Key，保证同一订单消息有序
kafkaTemplate.send(topic, orderId, orderMessage);

// 版本号校验，跳过过期消息
if (!idempotentManager.isVersionValid(orderId, version)) {
    acknowledgment.acknowledge(); // 跳过不处理
    return;
}
```

### 3. 幂等性设计
```
消息ID = {orderId}_{version}_{timestamp}

┌─────────────────────────────────────────┐
│           IdempotentManager             │
├─────────────────────────────────────────┤
│ isProcessed(messageId) → 检查是否已处理  │
│ recordProcessing()     → 记录处理结果    │
│ isVersionValid()       → 校验版本连续性  │
└─────────────────────────────────────────┘
```

### 4. 并发处理能力
- 3个分区 × 3个消费者线程 = 9倍并发提升
- 同一订单的消息串行处理，不同订单并行处理
- ConcurrentHashMap保证线程安全

## 项目结构

```
src/main/java/com/ecommerce/kafka/
├── config/                      # Kafka配置
│   ├── KafkaTopicConfig         # Topic配置
│   ├── KafkaProducerConfig      # 生产者配置
│   └── KafkaConsumerConfig      # 消费者配置
├── consumer/
│   └── OrderMessageConsumer     # 消息消费（幂等+顺序+DLQ）
├── dlq/
│   └── DeadLetterQueueService   # 死信队列服务（文件追加写入）
├── exception/
│   ├── OrderException           # 业务异常
│   └── GlobalExceptionHandler   # 全局异常处理
├── model/
│   ├── OrderMessage             # 订单消息
│   ├── OrderStatus              # 订单状态枚举
│   └── IdempotentRecord         # 幂等性记录
├── producer/
│   └── OrderMessageProducer     # 消息生产（同步/异步/回调）
├── service/
│   ├── OrderService             # 订单服务接口
│   └── OrderServiceImpl         # 订单服务实现
└── util/
    ├── JsonUtils                # JSON工具类
    └── IdempotentManager        # 幂等性管理器
```

## 快速开始

### 1. 启动Kafka集群
```bash
cd deploy
docker-compose up -d
```

### 2. 运行测试
```bash
mvn test
```

### 3. 启动应用
```bash
mvn spring-boot:run
```

## 可取之处

### 1. 配置即文档
所有Kafka配置项都有详细注释，说明用途和注意事项：
```yaml
# acks=all: Leader和所有ISR副本都确认后才认为发送成功，保证消息不丢失
acks: all
```

### 2. 防御性编程
- 参数非空校验
- 状态转换合法性校验
- 版本号连续性校验
- 异常统一处理

### 3. 可观测性
- 关键操作日志记录
- 消息发送/消费结果追踪
- 错误场景详细日志

### 4. 测试覆盖完整
- 单元测试：Model、Util、Service、DLQ层
- 集成测试：完整Kafka生产消费流程
- 88个测试用例全部通过

### 5. 遵循规范
- 阿里巴巴Java开发规范
- 使用commons-lang3/collections4/io工具包
- 完整的类/方法注释

## 不足之处

### 1. 幂等性存储
**现状**：基于内存的ConcurrentHashMap
**问题**：单机有效，重启丢失
**改进**：生产环境应使用Redis或数据库

```java
// TODO: 改为Redis实现
@Service
public class RedisIdempotentManager implements IdempotentManager {
    @Autowired
    private RedisTemplate<String, String> redisTemplate;
}
```

### 2. 死信队列处理
**现状**：失败消息写入本地文件
**问题**：文件管理需人工介入
**改进**：添加DLQ消息重试机制和管理界面

### 3. 分布式事务
**现状**：没有实现分布式事务
**问题**：消息发送和业务操作不在同一事务
**改进**：使用Kafka事务或本地消息表

### 4. 监控告警
**现状**：只有日志
**问题**：无法实时监控和告警
**改进**：集成Prometheus + Grafana

### 5. 消费者组管理
**现状**：固定消费者组
**问题**：不支持动态扩展
**改进**：支持消费者组动态配置

### 6. 消息追踪
**现状**：日志中记录关键信息
**问题**：无法端到端追踪
**改进**：集成分布式追踪（如SkyWalking）

## 订单状态流转

```
                    ┌─────────┐
                    │ PENDING │ (待支付)
                    └────┬────┘
                         │
            ┌────────────┼────────────┐
            ▼            │            ▼
       ┌────────┐        │       ┌──────────┐
       │  PAID  │        │       │CANCELLED │
       │(已支付)│        │       │ (已取消)  │
       └────┬───┘        │       └──────────┘
            │            │
            ▼            │
       ┌─────────┐       │
       │ SHIPPED │       │
       │(已发货) │       │
       └────┬────┘       │
            │            │
            ▼            │
       ┌──────────┐      │
       │ DELIVERED│      │
       │ (已送达) │      │
       └────┬─────┘      │
            │            │
            ▼            │
       ┌──────────┐      │
       │COMPLETED │      │
       │ (已完成) │      │
       └──────────┘      │
                         │
```

## 测试结果

```
Tests run: 97, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

| 测试类 | 测试数 |
|--------|--------|
| OrderStatusTest | 13 |
| OrderMessageTest | 10 |
| JsonUtilsTest | 17 |
| IdempotentManagerTest | 15 |
| OrderServiceTest | 16 |
| DeadLetterQueueServiceTest | 9 |
| DlqRetryServiceTest | 9 |
| KafkaIntegrationTest | 8 |

## 死信队列重试机制

### 文件结构
```
logs/dlq/
├── dlq-2024-01-01.log           # 死信队列文件（按天滚动）
├── dlq-2024-01-02.log
├── progress/                    # 进度文件目录
│   └── dlq-2024-01-01.log.progress.json
└── exhausted/                   # 终极失败文件目录
    └── exhausted-2024-01-01.log
```

### 重试配置
```yaml
app:
  kafka:
    dlq:
      retry:
        enabled: true                # 启用定时重试
        cron: "0 0/5 * * * ?"        # 每5分钟执行一次
        max-count: 3                 # 最大重试次数
        batch-size: 100              # 每次处理批量大小
```

### 进度记录格式
```json
{
  "fileName": "dlq-2024-01-01.log",
  "lastProcessedLine": 5,
  "totalLines": 10,
  "records": {
    "0": {"status": "SUCCESS", "retryCount": 1},
    "1": {"status": "FAILED", "retryCount": 3},
    "2": {"status": "PENDING", "retryCount": 0}
  }
}
```

## 作者

lvdaxianer

---

# Kafka 场景面试题（20个）

本文档整理了20个Kafka常见面试场景，每个场景包含面试问题、详细解答和对应的代码实现。

## 面试题1：如何保证消息的顺序性？

### 面试问题
Kafka中如何保证消息的顺序性？如果需要保证同一订单的消息按顺序处理，应该如何设计？

### 解答要点
1. **生产者端**：使用相同的Key发送到同一分区
2. **消费者端**：同一分区内消息按offset顺序消费
3. **订单场景**：使用订单ID作为Key，保证同一订单的消息进入同一分区

### 代码实现

```java
/**
 * 使用订单ID作为分区Key，保证同一订单的消息有序
 * 
 * @param orderMessage 订单消息
 * @return 发送结果
 */
public SendResult<String, OrderMessage> sendInOrder(OrderMessage orderMessage) {
    // 订单ID作为Key，同一订单的消息会发送到同一分区
    String orderId = orderMessage.getOrderId();
    
    // KafkaTemplate.send(topic, key, value) - 相同key进入相同分区
    CompletableFuture<SendResult<String, OrderMessage>> future = 
            kafkaTemplate.send(orderTopic, orderId, orderMessage);
    
    return future.get();
}

/**
 * 消费者端：同一分区内消息顺序消费
 * 由于同一订单消息在同一分区，消费者按offset顺序消费，自然保证顺序
 */
@KafkaListener(topics = "${app.kafka.topic.order}", groupId = "order-group")
public void consume(ConsumerRecord<String, OrderMessage> record) {
    // 同一订单的消息会按发送顺序被消费
    log.info("消费消息: orderId={}, offset={}", record.key(), record.offset());
}
```

---

## 面试题2：如何实现消息幂等性？

### 面试问题
什么是消息幂等性？如何防止消息重复消费导致的数据重复处理？

### 解答要点
1. **生产端幂等**：配置`enable.idempotence=true`
2. **消费端幂等**：使用唯一消息ID进行去重
3. **业务层面**：业务ID + 版本号双重校验

### 代码实现

```java
/**
 * 幂等性管理器 - 消费端去重
 */
@Component
public class IdempotentManager {
    
    private final Map<String, IdempotentRecord> idempotentMap = new ConcurrentHashMap<>();
    
    /**
     * 检查消息是否已处理
     * 
     * @param messageId 消息ID（唯一标识）
     * @return true表示已处理，false表示未处理
     */
    public boolean isProcessed(String messageId) {
        return idempotentMap.containsKey(messageId);
    }
    
    /**
     * 记录消息处理结果
     * 
     * @param messageId 消息ID
     * @param orderId   订单ID
     * @param version   版本号
     */
    public void recordProcessing(String messageId, String orderId, Long version) {
        IdempotentRecord record = new IdempotentRecord();
        record.setMessageId(messageId);
        record.setOrderId(orderId);
        record.setVersion(version);
        record.setProcessTime(System.currentTimeMillis());
        idempotentMap.put(messageId, record);
    }
    
    /**
     * 校验版本号 - 防止消息乱序
     * 
     * @param orderId 订单ID
     * @param version 消息版本号
     * @return true表示版本有效，false表示是过期消息
     */
    public boolean isVersionValid(String orderId, Long version) {
        // 获取该订单最新处理的版本号
        IdempotentRecord existing = idempotentMap.values().stream()
                .filter(r -> orderId.equals(r.getOrderId()))
                .max(Comparator.comparingLong(IdempotentRecord::getVersion))
                .orElse(null);
        
        if (existing == null) {
            return true; // 首次处理，版本有效
        }
        
        // 只有新版本才能处理
        return version > existing.getVersion();
    }
}

/**
 * 消费者使用幂等性检查
 */
@KafkaListener(topics = "${app.kafka.topic.order}")
public void consume(ConsumerRecord<String, OrderMessage> record) {
    String messageId = record.value().getMessageId();
    
    // 1. 检查是否已处理
    if (idempotentManager.isProcessed(messageId)) {
        log.warn("消息已处理，跳过: {}", messageId);
        return;
    }
    
    // 2. 处理业务逻辑
    processOrder(record.value());
    
    // 3. 记录处理结果
    idempotentManager.recordProcessing(messageId, 
            record.value().getOrderId(), 
            record.value().getVersion());
}
```

---

## 面试题3：如何保证消息不丢失？

### 面试问题
Kafka中消息丢失的场景有哪些？如何配置才能保证消息不丢失？

### 解答要点
1. **生产者配置**：acks=all, retries=Integer.MAX_VALUE, enable.idempotence=true
2. **Broker配置**：replication.factor >= 3, min.insync.replicas >= 2
3. **消费者配置**：enable.auto.commit=false, 手动提交offset

### 代码实现

```java
/**
 * Kafka生产者配置 - 保证消息不丢失
 */
@Configuration
public class KafkaProducerConfig {
    
    @Bean
    public ProducerFactory<String, OrderMessage> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        
        // 1. 服务器地址
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        
        // 2. 序列化器
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        
        // 3. acks配置 - all表示所有ISR副本确认
        // 只有Leader和所有ISR副本都确认，才认为发送成功
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // 4. 重试次数 - 无限重试直到成功
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        
        // 5. 幂等性保证 - 防止消息重复
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        // 6. 发送超时
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        
        // 7. 批次大小和等待时间 - 批量发送提高吞吐量
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        
        // 8. 缓冲区大小
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        
        return new DefaultKafkaProducerFactory<>(props);
    }
}

/**
 * Kafka消费者配置 - 手动提交offset
 */
@Configuration
public class KafkaConsumerConfig {
    
    @Bean
    public ConsumerFactory<String, OrderMessage> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        
        // 1. 服务器地址
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        
        // 2. 消费者组
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-group");
        
        // 3. 序列化器
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        
        // 4. 关闭自动提交 - 手动提交确保消息处理后才提交
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        // 5. 消费者.poll()返回的最大记录数
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        
        // 6. 消费者心跳超时
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);
        
        // 7. 消费者会话超时
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30000);
        
        return new DefaultKafkaConsumerFactory<>(props);
    }
    
    @Bean
    public KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<String, OrderMessage>> 
            kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, OrderMessage> factory = 
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        // 手动确认模式
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }
}
```

---

## 面试题4：如何处理消息重复消费？

### 面试问题
什么情况下会导致消息重复消费？如何处理？

### 解答要点
1. **重复原因**：消费者处理成功但未提交offset就崩溃；生产者重试导致重复
2. **解决方案**：消费端幂等性设计（见面试题2）
3. **最佳实践**：业务ID + 版本号双重去重

### 代码实现

```java
/**
 * 消息重复消费处理策略
 */
@Component
public class DuplicateMessageHandler {
    
    private final IdempotentManager idempotentManager;
    
    /**
     * 处理消息（带幂等性保护）
     * 
     * @param record Kafka记录
     * @param ack    确认对象
     */
    public void handleMessage(ConsumerRecord<String, OrderMessage> record, 
            Acknowledgment ack) {
        OrderMessage message = record.value();
        String messageId = message.getMessageId();
        
        try {
            // 幂等性检查
            if (idempotentManager.isProcessed(messageId)) {
                log.info("消息已处理过，直接提交offset: {}", messageId);
                ack.acknowledge();
                return;
            }
            
            // 业务处理
            processMessage(message);
            
            // 记录处理结果
            idempotentManager.recordProcessing(messageId, 
                    message.getOrderId(), message.getVersion());
            
            // 手动提交offset
            ack.acknowledge();
            
        } catch (Exception e) {
            log.error("消息处理失败: {}", messageId, e);
            // 不提交offset，消息会被重新投递
        }
    }
    
    private void processMessage(OrderMessage message) {
        // 业务处理逻辑
    }
}
```

---

## 面试题5：消费者组与分区分配策略

### 面试问题
什么是消费者组？分区是如何分配给消费者的？

### 解答要点
1. **消费者组**：同一消费者组内的消费者共同消费主题消息
2. **分区分配**：一个分区只能被同一消费者组的一个消费者消费
3. **分配策略**：RangeAssignor、RoundRobinAssignor、StickyAssignor

### 代码实现

```java
/**
 * 消费者组配置示例
 */
@Configuration
public class ConsumerGroupConfig {
    
    /**
     * 消费者组1 - 处理订单消息
     */
    @Bean
    public KafkaListenerContainerFactory<?> orderListenerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, OrderMessage> factory = 
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(orderConsumerFactory());
        factory.setConcurrency(3); // 3个消费者线程
        return factory;
    }
    
    /**
     * 消费者组2 - 处理通知消息（不同消费者组独立消费）
     */
    @Bean
    public KafkaListenerContainerFactory<?> notificationListenerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, NotificationMessage> factory = 
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(notificationConsumerFactory());
        factory.setConcurrency(3);
        return factory;
    }
}

/**
 * 不同消费者组监听同一主题
 */
@Component
public class OrderMessageConsumer {
    
    // 消费者组1
    @KafkaListener(topics = "order-topic", groupId = "order-processor-group")
    public void consumeOrder(ConsumerRecord<String, OrderMessage> record) {
        log.info("订单处理组消费: {}", record.value());
    }
}

@Component
public class OrderAnalyticsConsumer {
    
    // 消费者组2 - 同一主题，独立消费
    @KafkaListener(topics = "order-topic", groupId = "order-analytics-group")
    public void consumeForAnalytics(ConsumerRecord<String, OrderMessage> record) {
        log.info("订单分析组消费: {}", record.value());
    }
}

/**
 * 自定义分区分配策略
 */
@Component
public class CustomPartitionAssignor implements PartitionAssignor {
    
    @Override
    public Subscription subscription(Set<String> topics) {
        return new Subscription(new ArrayList<>(topics));
    }
    
    @Override
    public Map<String, List<TopicPartition>> assign(List<Metadata.TopicPartition> partitions, 
            List<Subscription> subscriptions) {
        // 自定义分配逻辑：例如按用户ID哈希分配
        Map<String, List<TopicPartition>> assignment = new HashMap<>();
        
        for (Subscription sub : subscriptions) {
            List<TopicPartition> assigned = new ArrayList<>();
            for (Metadata.TopicPartition tp : partitions) {
                // 自定义分配逻辑
                if (shouldAssign(sub.userData(), tp)) {
                    assigned.add(tp);
                }
            }
            assignment.put(sub.memberId(), assigned);
        }
        
        return assignment;
    }
}
```

---

## 面试题6：分区再均衡（Rebalance）

### 面试问题
什么是分区再均衡？什么情况下会触发再均衡？如何减少再均衡对业务的影响？

### 解答要点
1. **触发条件**：消费者加入/离开、订阅主题变化、分区数变化
2. **影响**：再均衡期间停止消费
3. **优化**：设置合理的session.timeout.ms、heartbeat.interval.ms

### 代码实现

```java
/**
 * 分区再均衡监听器
 */
@Component
public class RebalanceListener implements ConsumerRebalanceListener {
    
    private static final Logger log = LoggerFactory.getLogger(RebalanceListener.class);
    
    /**
     * 再均衡开始前的回调
     * 保存当前处理进度，避免消息丢失
     */
    @Override
    public void onPartitionsRevokedBeforeCommitRebalance(Collection<TopicPartition> partitions) {
        log.info("分区即将被回收，准备提交offset: {}", partitions);
        
        // 保存处理进度到数据库
        saveProgressToDatabase();
        
        // 或者提交当前处理的offset
        // kafkaTemplate.commitOffsets();
    }
    
    /**
     * 再均衡完成后的回调
     */
    @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
        log.warn("分区丢失（消费者崩溃）: {}", partitions);
    }
    
    /**
     * 再均衡完成后，重新分配分区
     */
    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        log.info("分区重新分配完成: {}", partitions);
        
        // 可以从数据库恢复处理进度
        restoreProgressFromDatabase(partitions);
    }
    
    private void saveProgressToDatabase() {
        // 保存处理进度
    }
    
    private void restoreProgressFromDatabase(Collection<TopicPartition> partitions) {
        // 恢复处理进度
    }
}

/**
 * 使用再均衡监听器的消费者
 */
@KafkaListener(topics = "${app.kafka.topic.order}", groupId = "order-group")
public void consumeWithRebalance(ConsumerRecord<String, OrderMessage> record,
        Acknowledgment ack, Consumer<String, OrderMessage> consumer) {
    
    // 设置再均衡监听器
    consumer.subscribe(Arrays.asList("order-topic"), new RebalanceListener());
    
    // 处理消息
    processMessage(record.value());
    ack.acknowledge();
}
```

---

## 面试题7：死信队列（DLQ）设计

### 面试问题
如何设计死信队列处理消费失败的消息？

### 解答要点
1. **失败消息处理**：重试次数超过阈值后进入死信队列
2. **死信队列用途**：人工处理、后续重试、数据分析
3. **实现方式**：本地文件或Kafka独立主题

### 代码实现

```java
/**
 * 死信队列服务 - 文件实现
 */
@Component
public class DeadLetterQueueService {
    
    private final String dlqDirectory = "./logs/dlq";
    
    /**
     * 写入死信队列
     */
    public void writeToDeadLetterQueue(OrderMessage message, Exception e,
            int partition, long offset, int retryCount) {
        
        DeadLetterRecord record = new DeadLetterRecord();
        record.setMessageId(message.getMessageId());
        record.setOrderId(message.getOrderId());
        record.setExceptionMessage(e.getMessage());
        record.setRetryCount(retryCount);
        record.setPartition(partition);
        record.setOffset(offset);
        record.setTimestamp(LocalDateTime.now());
        
        // 写入文件
        String fileName = String.format("dlq-%s.log", 
                LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE));
        Path filePath = Paths.get(dlqDirectory, fileName);
        
        try {
            Files.createDirectories(filePath.getParent());
            String json = new ObjectMapper().writeValueAsString(record);
            Files.write(filePath, (json + "\n").getBytes(), 
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException ex) {
            log.error("写入DLQ失败", ex);
        }
    }
}

/**
 * 死信队列消费者
 */
@Component
public class DeadLetterConsumer {
    
    @KafkaListener(topics = "${app.kafka.dlq.topic}", groupId = "dlq-consumer-group")
    public void consume(ConsumerRecord<String, String> record) {
        try {
            // 解析死信消息
            DeadLetterRecord dlqRecord = new ObjectMapper()
                    .readValue(record.value(), DeadLetterRecord.class);
            
            log.error("处理死信消息: orderId={}, error={}", 
                    dlqRecord.getOrderId(), dlqRecord.getExceptionMessage());
            
            // 处理策略：
            // 1. 人工处理 - 记录告警
            // 2. 修复后重试 - 重新发送到原主题
            // 3. 跳过 - 直接丢弃
            
        } catch (Exception e) {
            log.error("处理死信消息失败", e);
        }
    }
}
```

---

## 面试题8：消息积压处理

### 面试问题
如果消息出现积压（积压了上百万条消息），应该如何处理？

### 解答要点
1. **临时扩容**：增加消费者实例
2. **跳过积压**：跳过历史消息，从最新开始消费
3. **清理积压**：清理不重要消息
4. **限流**：生产者端限流

### 代码实现

```java
/**
 * 消息积压处理策略
 */
@Component
public class MessageBacklogHandler {
    
    /**
     * 策略1：跳到最新位置消费
     * 适用于历史消息不需要处理的场景
     */
    public void skipToLatest(Consumer<String, OrderMessage> consumer, String topic) {
        // 跳过所有积压消息，从最新开始消费
        consumer.seekToEnd(consumer.assignment());
    }
    
    /**
     * 策略2：跳到指定时间点
     * 适用于只需要处理某时间点之后的消息
     */
    public void skipToTimestamp(Consumer<String, OrderMessage> consumer, 
            String topic, long timestamp) {
        
        Map<TopicPartition, Long> timestampsToSearch = new HashMap<>();
        
        for (TopicPartition partition : consumer.assignment()) {
            timestampsToSearch.put(partition, timestamp);
        }
        
        Map<TopicPartition, OffsetAndTimestamp> offsets = 
                consumer.offsetsForTimes(timestampsToSearch);
        
        for (Map.Entry<TopicPartition, OffsetAndTimestamp> entry : offsets.entrySet()) {
            if (entry.getValue() != null) {
                consumer.seek(entry.getKey(), entry.getValue().offset());
            }
        }
    }
    
    /**
     * 策略3：动态调整消费者并发
     * 根据积压量动态调整处理能力
     */
    @Component
    public static class DynamicConsumerScaler {
        
        @Autowired
        private KafkaListenerEndpointRegistry registry;
        
        public void scaleConsumer(String listenerId, int targetConcurrency) {
            MessageListenerContainer container = registry.getListenerContainer(listenerId);
            if (container instanceof ConcurrentMessageListenerContainer) {
                ((ConcurrentMessageListenerContainer) container)
                        .setConcurrency(targetConcurrency);
            }
        }
    }
    
    /**
     * 监控积压量并自动扩容
     */
    @Scheduled(fixedDelay = 60000)
    public void monitorAndScale() {
        // 获取积压量
        Map<String, Map<Integer, Long>> lag = getConsumerLag();
        
        for (Map.Entry<String, Map<Integer, Long>> topicEntry : lag.entrySet()) {
            long totalLag = topicEntry.getValue().values().stream()
                    .mapToLong(Long::longValue).sum();
            
            // 积压超过100万条，自动扩容
            if (totalLag > 1_000_000) {
                log.warn("消息积压严重: topic={}, lag={}", topicEntry.getKey(), totalLag);
                // 触发告警
                sendAlert(topicEntry.getKey(), totalLag);
            }
        }
    }
    
    private Map<String, Map<Integer, Long>> getConsumerLag() {
        // 通过AdminClient获取消费者积压量
        return new HashMap<>();
    }
    
    private void sendAlert(String topic, long lag) {
        // 发送告警通知
    }
}
```

---

## 面试题9：高吞吐量设计

### 面试问题
如何设计Kafka系统以支持高吞吐量（每秒百万级消息）？

### 解答要点
1. **生产者**：批量发送、压缩、同步改异步
2. **Broker**：增加分区数、提高副本因子
3. **消费者**：增加消费者数量、提高并发

### 代码实现

```java
/**
 * 高吞吐量生产者配置
 */
@Configuration
public class HighThroughputProducerConfig {
    
    @Bean
    public ProducerFactory<String, OrderMessage> highThroughputProducerFactory() {
        Map<String, Object> props = new HashMap<>();
        
        // 1. 批量发送配置
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);  // 32KB
        props.put(ProducerConfig.LINGER_MS_CONFIG, 20);     // 等待20ms批量发送
        
        // 2. 压缩配置 - 推荐使用LZ4或ZSTD
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        
        // 3. 缓冲区大小
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 67108864); // 64MB
        
        // 4. 并发请求数
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        
        // 5. 顺序保证（高吞吐场景可关闭）
        // props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        
        return new DefaultKafkaProducerFactory<>(props);
    }
}

/**
 * 批量消息生产者
 */
@Component
public class BatchMessageProducer {
    
    private final KafkaTemplate<String, OrderMessage> kafkaTemplate;
    private final List<ProducerRecord<String, OrderMessage>> buffer = new ArrayList<>();
    
    /**
     * 异步批量发送
     */
    public void sendBatch(List<OrderMessage> messages) {
        List<CompletableFuture<SendResult<String, OrderMessage>>> futures = new ArrayList<>();
        
        for (OrderMessage message : messages) {
            ProducerRecord<String, OrderMessage> record = new ProducerRecord<>(
                    "order-topic", message.getOrderId(), message);
            futures.add(kafkaTemplate.send(record));
        }
        
        // 等待所有消息发送完成
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("批量发送失败", ex);
                    } else {
                        log.info("批量发送成功: count={}", messages.size());
                    }
                });
    }
    
    /**
     * 使用ProducerInterceptor批量发送
     */
    @Component
    public static class BatchProducerInterceptor implements ProducerInterceptor<String, OrderMessage> {
        
        private static final int BATCH_SIZE = 100;
        private final List<ProducerRecord<String, OrderMessage>> batch = new ArrayList<>();
        
        @Override
        public ProducerRecord<String, OrderMessage> onSend(ProducerRecord<String, OrderMessage> record) {
            batch.add(record);
            
            if (batch.size() >= BATCH_SIZE) {
                // 触发批量发送
                flushBatch();
            }
            
            return record;
        }
        
        private void flushBatch() {
            // 批量发送到Kafka
            batch.clear();
        }
    }
}

/**
 * 高并发消费者配置
 */
@Configuration
public class HighThroughputConsumerConfig {
    
    @Bean
    public ConsumerFactory<String, OrderMessage> highThroughputConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        
        // 1. 增加每次poll的记录数
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1000);
        
        // 2. 减少poll间隔
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);
        
        // 3. 增加fetch.min.bytes，减少网络往返
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024 * 1024);
        
        // 4. 增加fetch.max.wait.ms
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
        
        return new DefaultKafkaConsumerFactory<>(props);
    }
}
```

---

## 面试题10：Kafka事务消息

### 面试问题
Kafka事务是什么？如何使用Kafka事务保证消息发送和业务操作的原子性？

### 解答要点
1. **事务API**：KafkaProducer + 事务ID
2. **事务语义**：多消息发送的原子性
3. **隔离级别**：read_committed, read_uncommitted
4. **使用场景**：跨分区的消息一致性

### 代码实现

```java
/**
 * Kafka事务配置
 */
@Configuration
public class KafkaTransactionConfig {
    
    @Bean
    public ProducerFactory<String, OrderMessage> transactionProducerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        
        // 事务ID，同一应用内必须唯一
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "order-transaction-1");
        
        // 幂等性必须开启
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        return new DefaultKafkaProducerFactory<>(props);
    }
    
    @Bean
    public KafkaTemplate<String, OrderMessage> transactionKafkaTemplate() {
        return new KafkaTemplate<>(transactionProducerFactory());
    }
}

/**
 * 事务消息生产者
 */
@Component
public class TransactionalMessageProducer {
    
    private final KafkaTemplate<String, OrderMessage> kafkaTemplate;
    
    /**
     * 发送事务消息
     * 订单创建 + 库存扣减在同一事务中
     */
    @Transactional(rollbackFor = Exception.class)
    public void sendTransactionMessage(OrderMessage orderMessage, 
            InventoryOperation inventoryOp) {
        
        // 初始化事务
        kafkaTemplate.initTransactions();
        
        // 开启事务
        kafkaTemplate.executeInTransaction(operations -> {
            
            // 1. 发送订单消息
            operations.send("order-topic", orderMessage.getOrderId(), orderMessage);
            
            // 2. 发送库存扣减消息
            operations.send("inventory-topic", 
                    inventoryOp.getProductId(), inventoryOp);
            
            // 3. 发送通知消息
            operations.send("notification-topic", 
                    orderMessage.getUserId(), buildNotification(orderMessage));
            
            return true;
        });
    }
    
    /**
     * 批量事务发送
     */
    public void sendBatchTransaction(List<OrderMessage> orders) {
        kafkaTemplate.executeInTransaction(operations -> {
            for (OrderMessage order : orders) {
                operations.send("order-topic", order.getOrderId(), order);
            }
            return true;
        });
    }
}

/**
 * 事务消费者
 */
@Component
public class TransactionalConsumer {
    
    /**
     * 读取已提交的事务消息
     */
    @KafkaListener(topics = "order-topic", groupId = "order-group",
            properties = {"isolation.level=read_committed"})
    public void consumeCommitted(ConsumerRecord<String, OrderMessage> record) {
        // 只读取已提交的事务消息
        log.info("消费事务消息: {}", record.value());
    }
    
    /**
     * 读取所有消息（包括未提交的）
     */
    @KafkaListener(topics = "order-topic", groupId = "order-group-uncommitted",
            properties = {"isolation.level=read_uncommitted"})
    public void consumeUncommitted(ConsumerRecord<String, OrderMessage> record) {
        log.info("消费所有消息: {}", record.value());
    }
}
```

---

## 面试题11：延迟消息

### 面试问题
如何在Kafka中实现延迟消息（例如订单30分钟后自动取消）？

### 解答要点
1. **方案1**：时间轮算法
2. **方案2**：单独延时主题 + 定时扫描
3. **方案3**：使用外部延迟队列

### 代码实现

```java
/**
 * 延迟消息服务 - 基于时间轮算法
 */
@Component
public class DelayedMessageService {
    
    private final KafkaTemplate<String, OrderMessage> kafkaTemplate;
    private final DelayWheel<OrderMessage> delayWheel;
    
    /**
     * 发送延迟消息
     * 
     * @param message   消息
     * @param delayMs   延迟毫秒数
     */
    public void sendDelayedMessage(OrderMessage message, long delayMs) {
        // 计算执行时间
        long executeTime = System.currentTimeMillis() + delayMs;
        
        // 添加到时间轮
        delayWheel.addTimerTask(message, executeTime, () -> {
            // 延迟到期后发送到Kafka
            kafkaTemplate.send("order-topic", message.getOrderId(), message);
        });
    }
    
    /**
     * 订单延迟取消场景
     */
    public void scheduleOrderCancel(String orderId, long delayMinutes) {
        OrderMessage cancelMessage = new OrderMessage();
        cancelMessage.setOrderId(orderId);
        cancelMessage.setStatus(OrderStatus.CANCELLED);
        
        // 30分钟后自动取消
        sendDelayedMessage(cancelMessage, delayMinutes * 60 * 1000);
    }
}

/**
 * 简单时间轮实现
 */
public class DelayWheel<T> {
    
    private final long tickMs;
    private final int wheelSize;
    private final Map<Long, List<TimerTask<T>>> timerTaskMap = new ConcurrentHashMap<>();
    private final Function<T, Runnable> taskExecutor;
    
    public DelayWheel(long tickMs, int wheelSize, Function<T, Runnable> taskExecutor) {
        this.tickMs = tickMs;
        this.wheelSize = wheelSize;
        this.taskExecutor = taskExecutor;
    }
    
    public void addTimerTask(T task, long executeTime, Runnable action) {
        long delay = executeTime - System.currentTimeMillis();
        if (delay <= 0) {
            action.run();
            return;
        }
        
        // 计算时间轮位置
        long slot = (executeTime / tickMs) % wheelSize;
        
        // 提交到调度器
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        executor.schedule(action, delay, TimeUnit.MILLISECONDS);
    }
}

/**
 * 延迟消息消费者
 */
@Component
public class DelayedMessageConsumer {
    
    @KafkaListener(topics = "order-delay-topic")
    public void consumeDelayMessage(ConsumerRecord<String, OrderMessage> record) {
        OrderMessage message = record.value();
        
        // 延迟消息处理逻辑
        if (message.getStatus() == OrderStatus.CANCELLED) {
            // 检查订单状态，如果未支付则取消
            log.info("处理延迟取消订单: {}", message.getOrderId());
        }
    }
}
```

---

## 面试题12：消息过滤

### 面试问题
如何在Kafka中实现消息过滤（例如按地区、按用户类型过滤）？

### 解答要点
1. **生产者端过滤**：发送时过滤
2. **消费者端过滤**：消费时过滤
3. **Broker端过滤**：使用Kafka Streams

### 代码实现

```java
/**
 * 消息过滤器
 */
@Component
public class MessageFilter {
    
    /**
     * 按地区过滤
     */
    public boolean filterByRegion(OrderMessage message, Set<String> allowedRegions) {
        if (allowedRegions == null || allowedRegions.isEmpty()) {
            return true;
        }
        return allowedRegions.contains(message.getRegion());
    }
    
    /**
     * 按用户类型过滤
     */
    public boolean filterByUserType(OrderMessage message, Set<String> allowedUserTypes) {
        if (allowedUserTypes == null || allowedUserTypes.isEmpty()) {
            return true;
        }
        return allowedUserTypes.contains(message.getUserType());
    }
    
    /**
     * 复合过滤条件
     */
    public boolean filter(OrderMessage message, FilterCriteria criteria) {
        if (criteria.getMinAmount() != null && 
                message.getAmount().compareTo(criteria.getMinAmount()) < 0) {
            return false;
        }
        
        if (criteria.getRegions() != null && 
                !criteria.getRegions().isEmpty() && 
                !criteria.getRegions().contains(message.getRegion())) {
            return false;
        }
        
        return true;
    }
}

/**
 * 带过滤的消费者
 */
@Component
public class FilteredConsumer {
    
    private final MessageFilter messageFilter;
    
    @KafkaListener(topics = "order-topic", groupId = "filtered-group")
    public void consume(ConsumerRecord<String, OrderMessage> record) {
        OrderMessage message = record.value();
        
        // 过滤条件：从配置或数据库获取
        FilterCriteria criteria = getFilterCriteria();
        
        // 执行过滤
        if (!messageFilter.filter(message, criteria)) {
            log.debug("消息被过滤: orderId={}", message.getOrderId());
            return;
        }
        
        // 处理符合条件的消息
        processMessage(message);
    }
    
    private FilterCriteria getFilterCriteria() {
        // 从配置或数据库获取过滤条件
        FilterCriteria criteria = new FilterCriteria();
        criteria.setRegions(Set.of("北京", "上海", "广州"));
        criteria.setMinAmount(new BigDecimal("100"));
        return criteria;
    }
    
    private void processMessage(OrderMessage message) {
        // 业务处理
    }
}

/**
 * 使用Kafka Streams进行消息过滤
 */
@Configuration
public class KafkaStreamsFilterConfig {
    
    @Bean
    public KStream<String, OrderMessage> kStream(StreamsBuilder streamsBuilder) {
        
        KStream<String, String> source = streamsBuilder.stream("order-topic");
        
        // 过滤
        KStream<String, String> filtered = source.filter(
                (key, value) -> {
                    try {
                        OrderMessage message = new ObjectMapper()
                                .readValue(value, OrderMessage.class);
                        return "VIP".equals(message.getUserType());
                    } catch (Exception e) {
                        return false;
                    }
                });
        
        // 发送到新主题
        filtered.to("order-vip-topic");
        
        return null;
    }
}
```

---

## 面试题13：多消费者监听

### 面试问题
如何在同一个应用中监听多个Kafka主题？

### 解答要点
1. **@KafkaListener**：支持多主题
2. **ConsumerFactory**：共享或独立
3. **并发配置**：每个监听器独立配置

### 代码实现

```java
/**
 * 多主题监听器
 */
@Component
public class MultiTopicConsumer {
    
    /**
     * 方式1：单个监听器监听多个主题
     */
    @KafkaListener(topics = {"order-topic", "payment-topic", "shipping-topic"},
            groupId = "multi-topic-group")
    public void consumeMultiTopics(ConsumerRecord<String, String> record) {
        String topic = record.topic();
        
        switch (topic) {
            case "order-topic":
                handleOrderMessage(record.value());
                break;
            case "payment-topic":
                handlePaymentMessage(record.value());
                break;
            case "shipping-topic":
                handleShippingMessage(record.value());
                break;
        }
    }
    
    /**
     * 方式2：每个主题单独监听器
     */
    @KafkaListener(topics = "order-topic", groupId = "order-group")
    public void consumeOrder(ConsumerRecord<String, OrderMessage> record) {
        handleOrderMessage(record.value());
    }
    
    @KafkaListener(topics = "payment-topic", groupId = "payment-group")
    public void consumePayment(ConsumerRecord<String, PaymentMessage> record) {
        handlePaymentMessage(record.value());
    }
    
    /**
     * 方式3：使用@KafkaHandler区分不同消息类型
     */
    @KafkaListener(topics = "business-topic", groupId = "handler-group")
    public void consume(ConsumerRecord<String, String> record, 
            Acknowledgment ack) {
        
        // 根据消息类型分发
        String json = record.value();
        
        try {
            JsonNode node = new ObjectMapper().readTree(json);
            String type = node.get("type").asText();
            
            switch (type) {
                case "ORDER":
                    handleOrderMessage(json);
                    break;
                case "PAYMENT":
                    handlePaymentMessage(json);
                    break;
                default:
                    log.warn("未知消息类型: {}", type);
            }
            
            ack.acknowledge();
            
        } catch (Exception e) {
            log.error("消息处理失败", e);
        }
    }
    
    private void handleOrderMessage(String json) {
        // 处理订单消息
    }
    
    private void handlePaymentMessage(String json) {
        // 处理支付消息
    }
    
    private void handleShippingMessage(String json) {
        // 处理物流消息
    }
}
```

---

## 面试题14：拦截器机制

### 面试问题
Kafka拦截器是什么？如何使用拦截器实现消息追踪和监控？

### 解答要点
1. **生产者拦截器**：发送前/发送后拦截
2. **消费者拦截器**：消费前/消费后拦截
3. **使用场景**：日志记录、监控、消息追踪

### 代码实现

```java
/**
 * 生产者拦截器 - 消息追踪
 */
public class TracingProducerInterceptor implements ProducerInterceptor<String, OrderMessage> {
    
    private static final Logger log = LoggerFactory.getLogger(TracingProducerInterceptor.class);
    private static final String TRACE_ID = "traceId";
    
    @Override
    public ProducerRecord<String, OrderMessage> onSend(ProducerRecord<String, OrderMessage> record) {
        // 添加追踪ID
        String traceId = UUID.randomUUID().toString();
        
        // 添加消息头
        record.headers().add(TRACE_ID, traceId.getBytes());
        
        log.info("消息发送拦截: traceId={}, topic={}, key={}", 
                traceId, record.topic(), record.key());
        
        return record;
    }
    
    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
        String traceId = new String(metadata.headers()
                .lastHeader(TRACE_ID).value());
        
        if (exception != null) {
            log.error("消息发送失败: traceId={}, error={}", traceId, exception.getMessage());
        } else {
            log.info("消息发送成功: traceId={}, partition={}, offset={}", 
                    traceId, metadata.partition(), metadata.offset());
        }
    }
    
    @Override
    public void close() {
        // 清理资源
    }
    
    @Override
    public void configure(Map<String, ?> configs) {
        // 配置
    }
}

/**
 * 消费者拦截器 - 消息追踪
 */
public class TracingConsumerInterceptor implements ConsumerInterceptor<String, OrderMessage> {
    
    private static final Logger log = LoggerFactory.getLogger(TracingConsumerInterceptor.class);
    private static final String TRACE_ID = "traceId";
    
    @Override
    public ConsumerRecord<String, OrderMessage> onConsume(ConsumerRecord<String, OrderMessage> record) {
        
        // 获取追踪ID
        Header traceHeader = record.headers().lastHeader(TRACE_ID);
        String traceId = traceHeader != null ? 
                new String(traceHeader.value()) : "unknown";
        
        long startTime = System.currentTimeMillis();
        
        // 添加处理时间指标
        record.headers().add("processStartTime", 
                String.valueOf(startTime).getBytes());
        
        log.info("消息消费拦截: traceId={}, topic={}, partition={}, offset={}", 
                traceId, record.topic(), record.partition(), record.offset());
        
        return record;
    }
    
    @Override
    public void onCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
            log.info("Offset提交: partition={}, offset={}", 
                    entry.getKey().partition(), entry.getValue().offset());
        }
    }
    
    @Override
    public void close() {
        // 清理资源
    }
    
    @Override
    public void configure(Map<String, ?> configs) {
        // 配置
    }
}

/**
 * 配置拦截器
 */
@Configuration
public class InterceptorConfig {
    
    @Bean
    public ProducerInterceptor<String, OrderMessage> tracingProducerInterceptor() {
        return new TracingProducerInterceptor();
    }
    
    @Bean
    public ConsumerInterceptor<String, OrderMessage> tracingConsumerInterceptor() {
        return new TracingConsumerInterceptor();
    }
}
```

---

## 面试题15：分区副本与ISR机制

### 面试问题
什么是ISR（In-Sync Replicas）？Leader选举是如何进行的？

### 解答要点
1. **ISR**：与Leader保持同步的副本集合
2. **Leader选举**：从ISR中选举新的Leader
3. **副本同步**：Follower从Leader拉取数据

### 代码实现

```java
/**
 * 分区和副本配置
 */
@Configuration
public class TopicReplicationConfig {
    
    @Autowired
    private KafkaAdmin kafkaAdmin;
    
    /**
     * 创建高可用主题
     */
    @PostConstruct
    public void createHighAvailabilityTopic() {
        
        // 订单主题配置
        NewTopic orderTopic = TopicBuilder.name("order-topic")
                .partitions(6)           // 6个分区
                .replicas(3)             // 3个副本
                .minInsyncReplicas(2)    // 最小ISR数量
                .compact()              // 日志压缩
                .build();
        
        // 创建主题
        kafkaAdmin.createOrModifyTopics(orderTopic);
        
        log.info("高可用主题创建完成: partitions=6, replicas=3, minISR=2");
    }
}

/**
 * 副本同步状态监控
 */
@Component
public class ReplicationMonitor {
    
    @Autowired
    private KafkaAdmin kafkaAdmin;
    
    /**
     * 监控ISR变化
     */
    public void monitorISR(String topic) {
        
        try (AdminClient adminClient = KafkaAdminClient.create(getProperties())) {
            
            // 获取主题描述
            DescribeTopicsResult result = adminClient.describeTopics(Collections.singletonList(topic));
            Map<String, TopicDescription> topicDescriptionMap = result.all().get();
            
            TopicDescription topicDescription = topicDescriptionMap.get(topic);
            
            for (TopicPartitionInfo partitionInfo : topicDescription.partitions()) {
                
                // 获取Leader
                Node leader = partitionInfo.leader();
                
                // 获取ISR列表
                List<Node> isr = partitionInfo.isr();
                
                // 获取所有副本
                List<Node> replicas = partitionInfo.replicas();
                
                log.info("分区{}: Leader={}, ISR={}, Replicas={}, 同步延迟={}", 
                        partitionInfo.partition(),
                        leader != null ? leader.id() : "none",
                        isr.stream().map(Node::id).collect(Collectors.toList()),
                        replicas.stream().map(Node::id).collect(Collectors.toList()),
                        calculateLag(partitionInfo));
            }
            
        } catch (Exception e) {
            log.error("监控ISR失败", e);
        }
    }
    
    private long calculateLag(TopicPartitionInfo partitionInfo) {
        // 计算副本与Leader的偏移量差距
        return 0;
    }
    
    private Map<String, Object> getProperties() {
        Map<String, Object> props = new HashMap<>();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        return props;
    }
}

/**
 * 手动触发Preferred Leader选举
 */
@Component
public class LeaderElectionService {
    
    /**
     * 执行Preferred Leader选举
     * 让每个分区的第一个副本成为Leader
     */
    public void electPreferredLeaders(String topic) {
        try (AdminClient adminClient = KafkaAdminClient.create(createProperties())) {
            
            // 创建选举请求
            Map<TopicPartition, Optional<NewLeaderAndIsr>> election = new HashMap<>();
            
            // 获取分区信息后设置选举
            // election.put(new TopicPartition(topic, 0), Optional.empty());
            
            // 执行选举
            adminClient.alterPartitionReassignments(election).all().get();
            
            log.info("Preferred Leader选举完成: topic={}", topic);
            
        } catch (Exception e) {
            log.error("选举失败", e);
        }
    }
}
```

---

## 面试题16：Controller选举

### 面试问题
Kafka Controller是什么？如何选举？Controller的作用是什么？

### 解答要点
1. **Controller**：Kafka集群的协调者
2. **选举机制**：ZooKeeper/KRaft模式
3. **职责**：Leader选举、分区管理、Broker上下线处理

### 代码实现

```java
/**
 * Controller相关配置
 */
@Configuration
public class ControllerConfig {
    
    /**
     * KRaft模式配置 - 不使用ZooKeeper
     */
    @Bean
    public KafkaServer kafkaServer() {
        // 配置Kafka服务器
        return null;
    }
}

/**
 * Controller状态监控
 */
@Component
public class ControllerMonitor {
    
    @Autowired
    private KafkaAdmin kafkaAdmin;
    
    /**
     * 获取当前Controller信息
     */
    public void getControllerInfo() {
        try (AdminClient adminClient = KafkaAdminClient.create(createProperties())) {
            
            // 获取集群元数据
            DescribeClusterResult clusterResult = adminClient.describeCluster();
            
            String controllerId = clusterResult.controller().get().idString();
            
            log.info("当前Controller: {}", controllerId);
            
        } catch (Exception e) {
            log.error("获取Controller信息失败", e);
        }
    }
    
    /**
     * 监听Controller变更
     */
    @PostConstruct
    public void watchControllerChanges() {
        // 监听ZooKeeper节点变化
        // /kafka/controller
    }
}
```

---

## 面试题17：日志压缩（Log Compaction）

### 面试问题
Kafka日志压缩是什么？适用于什么场景？如何配置？

### 解答要点
1. **日志压缩**：只保留每个Key的最新值
2. **使用场景**：数据库变更日志、配置变更
3. **配置**：cleanup.policy=compact

### 代码实现

```java
/**
 * 日志压缩配置
 */
@Configuration
public class LogCompactionConfig {
    
    @Autowired
    private KafkaAdmin kafkaAdmin;
    
    /**
     * 创建日志压缩主题
     */
    @PostConstruct
    public void createCompactedTopic() {
        
        // 用户配置主题 - 使用日志压缩
        NewTopic userConfigTopic = TopicBuilder.name("user-config-topic")
                .partitions(3)
                .replicas(3)
                .compact()  // 启用日志压缩
                .build();
        
        // 数据库变更日志主题
        NewTopic changeLogTopic = TopicBuilder.name("change-log-topic")
                .partitions(6)
                .replicas(3)
                .compact()
                .build();
        
        kafkaAdmin.createOrModifyTopics(userConfigTopic, changeLogTopic);
        
        log.info("日志压缩主题创建完成");
    }
}

/**
 * 日志压缩消费 - 获取最新配置
 */
@Component
public class CompactionConsumer {
    
    /**
     * 消费日志压缩主题 - seek到开始位置获取最新值
     */
    @KafkaListener(topics = "user-config-topic", groupId = "config-group")
    public void consumeLatestConfig(ConsumerRecord<String, String> record, 
            Consumer<String, String> consumer) {
        
        String key = record.key();
        String value = record.value();
        
        log.info("配置变更: key={}, value={}, offset={}", key, value, record.offset());
        
        // 注意：需要记录每个key的最新offset
        // 下次从最新offset开始消费
        seekToLatest(consumer, record.topic(), key);
    }
    
    private void seekToLatest(Consumer<String, String> consumer, String topic, String key) {
        // 记录每个key的最新offset
        // 实际实现需要维护key -> offset的映射
    }
}

/**
 * 手动触发日志压缩
 */
@Component
public class LogCompactionManager {
    
    /**
     * 手动执行日志压缩
     */
    public void triggerLogCompaction(String topic) {
        // 使用kafka-log-dirs脚本或AdminClient
        // bin/kafka-log-dirs.sh --bootstrap-server localhost:9092 
        //    --topic-list topicName --action execute
    }
}
```

---

## 面试题18：消费者位移管理

### 面试问题
如何管理消费者offset？earliest、latest策略是什么？如何实现自定义offset管理？

### 解答要点
1. **Offset策略**：earliest、latest、none
2. **自动提交**：enable.auto.commit
3. **手动提交**：acknowledge.acknowledge()
4. **自定义存储**：将offset存储到数据库

### 代码实现

```java
/**
 * Offset管理策略
 */
@Component
public class OffsetManagementStrategy {
    
    /**
     * 策略1：从最早位置开始消费
     * 适用于需要处理历史消息的场景
     */
    public void consumeFromEarliest(Consumer<String, OrderMessage> consumer, String topic) {
        consumer.subscribe(Collections.singletonList(topic));
        consumer.seekToBeginning(consumer.assignment());
    }
    
    /**
     * 策略2：从最新位置开始消费
     * 适用于只关心新消息的场景
     */
    public void consumeFromLatest(Consumer<String, OrderMessage> consumer, String topic) {
        consumer.subscribe(Collections.singletonList(topic));
        consumer.seekToEnd(consumer.assignment());
    }
    
    /**
     * 策略3：从指定时间开始消费
     */
    public void consumeFromTimestamp(Consumer<String, OrderMessage> consumer, 
            String topic, long timestamp) {
        
        consumer.subscribe(Collections.singletonList(topic));
        
        // 查找每个分区的offset
        Map<TopicPartition, Long> timestampsToSearch = new HashMap<>();
        for (TopicPartition partition : consumer.assignment()) {
            timestampsToSearch.put(partition, timestamp);
        }
        
        // 获取时间对应的offset
        Map<TopicPartition, OffsetAndTimestamp> offsets = 
                consumer.offsetsForTimes(timestampsToSearch);
        
        // 跳转到对应offset
        for (Map.Entry<TopicPartition, OffsetAndTimestamp> entry : offsets.entrySet()) {
            if (entry.getValue() != null) {
                consumer.seek(entry.getKey(), entry.getValue().offset());
            }
        }
    }
    
    /**
     * 策略4：从指定offset开始消费
     */
    public void consumeFromOffset(Consumer<String, OrderMessage> consumer, 
            String topic, Map<Integer, Long> partitionOffsetMap) {
        
        consumer.subscribe(Collections.singletonList(topic));
        
        // 等待分区分配完成
        while (consumer.assignment().isEmpty()) {
            consumer.poll(Duration.ofMillis(100));
        }
        
        // 跳转到指定offset
        for (Map.Entry<Integer, Long> entry : partitionOffsetMap.entrySet()) {
            TopicPartition partition = new TopicPartition(topic, entry.getKey());
            consumer.seek(partition, entry.getValue());
        }
    }
}

/**
 * 自定义Offset存储 - 存储到数据库
 */
@Component
public class CustomOffsetStorage {
    
    @Autowired
    private JdbcTemplate jdbcTemplate;
    
    /**
     * 保存消费者offset到数据库
     */
    public void saveOffset(String groupId, String topic, int partition, long offset) {
        
        String sql = "INSERT INTO consumer_offsets (group_id, topic, partition, offset, update_time) " +
                "VALUES (?, ?, ?, ?, NOW()) " +
                "ON CONFLICT (group_id, topic, partition) DO UPDATE SET offset = ?";
        
        jdbcTemplate.update(sql, groupId, topic, partition, offset, offset);
    }
    
    /**
     * 从数据库恢复offset
     */
    public void restoreOffset(Consumer<String, OrderMessage> consumer, 
            String groupId, String topic) {
        
        String sql = "SELECT partition, offset FROM consumer_offsets " +
                "WHERE group_id = ? AND topic = ?";
        
        List<Map<String, Object>> offsets = jdbcTemplate.queryForList(sql, groupId, topic);
        
        for (Map<String, Object> row : offsets) {
            int partition = (int) row.get("partition");
            long offset = (long) row.get("offset");
            
            TopicPartition topicPartition = new TopicPartition(topic, partition);
            consumer.seek(topicPartition, offset);
            
            log.info("恢复offset: groupId={}, partition={}, offset={}", 
                    groupId, partition, offset);
        }
    }
}
```

---

## 面试题19：Spring Kafka集成

### 面试问题
Spring Kafka如何使用？如何配置生产者和消费者？

### 解答要点
1. **依赖配置**：spring-kafka依赖
2. **自动配置**：application.yml配置
3. **注解驱动**：@KafkaListener

### 代码实现

```java
/**
 * Spring Kafka集成配置
 */
@Configuration
@EnableKafka
public class SpringKafkaConfig {
    
    /**
     * KafkaTemplate配置
     */
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(
            ProducerFactory<String, Object> producerFactory) {
        
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(producerFactory);
        
        // 设置默认主题
        template.setDefaultTopic("default-topic");
        
        // 设置事务ID前缀
        template.setTransactionIdPrefix("tx-");
        
        return template;
    }
    
    /**
     * 监听器容器工厂配置
     */
    @Bean
    public KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<String, Object>> 
            kafkaListenerContainerFactory(
                    ConsumerFactory<String, Object> consumerFactory) {
        
        ConcurrentKafkaListenerContainerFactory<String, Object> factory = 
                new ConcurrentKafkaListenerContainerFactory<>();
        
        // 消费者并发数
        factory.setConcurrency(3);
        
        // 批量消费
        factory.setBatchListener(true);
        
        // 手动提交
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        
        // 消息转换器
        factory.setMessageConverter(new JsonMessageConverter());
        
        return factory;
    }
}

/**
 * Spring Kafka监听器
 */
@Component
public class SpringKafkaListener {
    
    /**
     * 简单监听
     */
    @KafkaListener(topics = "order-topic", groupId = "order-group")
    public void listen(OrderMessage message) {
        log.info("收到消息: {}", message);
    }
    
    /**
     * 手动确认
     */
    @KafkaListener(topics = "order-topic", groupId = "manual-ack-group")
    public void listenWithManualAck(
            @Payload OrderMessage message,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment ack) {
        
        log.info("收到消息: offset={}, message={}", offset, message);
        
        try {
            // 业务处理
            process(message);
            
            // 手动提交
            ack.acknowledge();
            
        } catch (Exception e) {
            log.error("处理失败", e);
        }
    }
    
    /**
     * 批量监听
     */
    @KafkaListener(topics = "order-topic", groupId = "batch-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void listenBatch(List<ConsumerRecord<String, OrderMessage>> records) {
        
        log.info("批量收到消息: count={}", records.size());
        
        for (ConsumerRecord<String, OrderMessage> record : records) {
            process(record.value());
        }
    }
    
    /**
     * 监听多个主题
     */
    @KafkaListener(topics = {"order-topic", "payment-topic"}, 
            groupId = "multi-topic-group")
    public void listenMultiTopics(ConsumerRecord<String, String> record) {
        log.info("收到消息: topic={}, value={}", record.topic(), record.value());
    }
    
    private void process(OrderMessage message) {
        // 业务处理
    }
}

/**
 * application.yml配置示例
 */
```

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    
    producer:
      # 生产者配置
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      acks: all
      retries: 3
      batch-size: 16384
      buffer-memory: 33554432
      compression-type: lz4
    
    consumer:
      # 消费者配置
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      group-id: order-group
      auto-offset-reset: earliest
      enable-auto-commit: false
      max-poll-records: 500
    
    listener:
      # 监听器配置
      ack-mode: manual
      concurrency: 3
```

---

## 面试题20：性能优化

### 面试问题
Kafka性能优化的关键点有哪些？

### 解答要点
1. **生产者优化**：批量发送、压缩、连接池
2. **Broker优化**：分区数、副本数、JVM
3. **消费者优化**：并发、批量消费、缓存

### 代码实现

```java
/**
 * 生产者性能优化
 */
@Configuration
public class ProducerOptimizationConfig {
    
    @Bean
    public ProducerFactory<String, Object> optimizedProducerFactory() {
        Map<String, Object> props = new HashMap<>();
        
        // 1. 连接池配置
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        
        // 2. 批量发送优化
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);  // 32KB
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);     // 10ms
        
        // 3. 缓冲区优化
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 67108864);  // 64MB
        
        // 4. 压缩优化
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        
        // 5. 超时优化
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        
        // 6. 重试优化
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 100);
        
        return new DefaultKafkaProducerFactory<>(props);
    }
}

/**
 * 消费者性能优化
 */
@Configuration
public class ConsumerOptimizationConfig {
    
    @Bean
    public ConsumerFactory<String, Object> optimizedConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        
        // 1. 批量拉取优化
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024 * 1024);  // 1MB
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
        
        // 2. 并发配置 - 与分区数匹配
        // 建议：concurrency = 分区数 / 消费者数
        
        // 3. 偏移量提交优化
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 5000);
        
        // 4. 心跳优化
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30000);
        
        // 5. 拉取超时
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);
        
        return new DefaultKafkaConsumerFactory<>(props);
    }
}

/**
 * 性能监控指标
 */
@Component
public class PerformanceMonitor {
    
    private final MeterRegistry meterRegistry;
    
    @PostConstruct
    public void init() {
        // 监控消息发送速率
        Gauge.builder("kafka.send.rate", this, 
                m -> calculateSendRate()).register(meterRegistry);
        
        // 监控消费速率
        Gauge.builder("kafka.consume.rate", this, 
                m -> calculateConsumeRate()).register(meterRegistry);
        
        // 监控消费延迟
        Gauge.builder("kafka.consumer.lag", this, 
                m -> calculateLag()).register(meterRegistry);
    }
    
    private double calculateSendRate() {
        // 计算消息发送速率
        return 0;
    }
    
    private double calculateConsumeRate() {
        // 计算消息消费速率
        return 0;
    }
    
    private long calculateLag() {
        // 计算消息积压量
        return 0;
    }
}
```

---

## 总结

以上20个Kafka场景面试题涵盖了：

| 类别 | 面试题 |
|------|--------|
| 消息顺序性 | 1, 2, 4 |
| 消息可靠性 | 3, 4, 7 |
| 消费者模型 | 5, 6, 18 |
| 性能优化 | 8, 9, 20 |
| 高级特性 | 10, 11, 12, 13, 14 |
| 集群管理 | 15, 16, 17 |
| 框架集成 | 19 |
