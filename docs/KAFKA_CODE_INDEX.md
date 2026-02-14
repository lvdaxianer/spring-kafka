# Kafka 知识点代码索引

本文档整理了README.md中所有知识点对应的代码文件，方便快速定位和跳转。

---

## 一、核心架构

### 1.1 项目入口

| 知识点 | 文件路径 | 入口类/方法 | 说明 |
|--------|----------|-------------|------|
| 项目启动类 | `src/main/java/com/ecommerce/kafka/EcommerceKafkaApplication.java` | `main()` | Spring Boot 启动入口 |

### 1.2 配置层

| 知识点 | 文件路径 | 入口类/方法 | 说明 |
|--------|----------|-------------|------|
| Kafka生产者配置 | `src/main/java/com/ecommerce/kafka/config/KafkaProducerConfig.java` | `producerFactory()` | 生产者配置（acks、重试、幂等性） |
| Kafka消费者配置 | `src/main/java/com/ecommerce/kafka/config/KafkaConsumerConfig.java` | `consumerFactory()` | 消费者配置（手动提交、并发） |
| Topic配置 | `src/main/java/com/ecommerce/kafka/config/KafkaTopicConfig.java` | `orderTopic()` | Topic创建配置 |

### 1.3 生产者

| 知识点 | 文件路径 | 入口类/方法 | 说明 |
|--------|----------|-------------|------|
| 订单消息生产者 | `src/main/java/com/ecommerce/kafka/producer/OrderMessageProducer.java` | `sendOrder()` | 发送订单消息（同步/异步/回调） |

### 1.4 消费者

| 知识点 | 文件路径 | 入口类/方法 | 说明 |
|--------|----------|-------------|------|
| 订单消息消费者 | `src/main/java/com/ecommerce/kafka/consumer/OrderMessageConsumer.java` | `consume()` | 订单消息消费（幂等+顺序+DLQ） |
| 库存消息消费者 | `src/main/java/com/ecommerce/kafka/consumer/InventoryMessageConsumer.java` | `consume()` | 库存消息消费 |
| 支付消息消费者 | `src/main/java/com/ecommerce/kafka/consumer/PaymentMessageConsumer.java` | `consume()` | 支付消息消费 |
| 物流消息消费者 | `src/main/java/com/ecommerce/kafka/consumer/ShippingMessageConsumer.java` | `consume()` | 物流消息消费 |

### 1.5 模型层

| 知识点 | 文件路径 | 说明 |
|--------|----------|------|
| 订单消息 | `src/main/java/com/ecommerce/kafka/model/OrderMessage.java` | 订单消息模型 |
| 订单状态 | `src/main/java/com/ecommerce/kafka/model/OrderStatus.java` | 订单状态枚举 |
| 库存消息 | `src/main/java/com/ecommerce/kafka/model/InventoryMessage.java` | 库存消息模型 |
| 支付消息 | `src/main/java/com/ecommerce/kafka/model/PaymentMessage.java` | 支付消息模型 |
| 物流消息 | `src/main/java/com/ecommerce/kafka/model/ShippingMessage.java` | 物流消息模型 |
| 优惠券消息 | `src/main/java/com/ecommerce/kafka/model/CouponMessage.java` | 优惠券消息模型 |
| 积分消息 | `src/main/java/com/ecommerce/kafka/model/PointsMessage.java` | 积分消息模型 |
| 通知消息 | `src/main/java/com/ecommerce/kafka/model/NotificationMessage.java` | 通知消息模型 |
| 商品消息 | `src/main/java/com/ecommerce/kafka/model/ProductMessage.java` | 商品消息模型 |
| 用户行为日志 | `src/main/java/com/ecommerce/kafka/model/UserBehaviorLog.java` | 用户行为日志模型 |
| 幂等记录 | `src/main/java/com/ecommerce/kafka/model/IdempotentRecord.java` | 幂等性记录模型 |

### 1.6 工具类

| 知识点 | 文件路径 | 入口类/方法 | 说明 |
|--------|----------|-------------|------|
| JSON工具 | `src/main/java/com/ecommerce/kafka/util/JsonUtils.java` | `toJson()` / `fromJson()` | JSON序列化/反序列化 |
| 幂等性管理器 | `src/main/java/com/ecommerce/kafka/util/IdempotentManager.java` | `isProcessed()` / `recordProcessing()` | 消费端幂等性保证 |

### 1.7 异常处理

| 知识点 | 文件路径 | 说明 |
|--------|----------|------|
| 订单异常 | `src/main/java/com/ecommerce/kafka/exception/OrderException.java` | 自定义业务异常 |
| 全局异常处理器 | `src/main/java/com/ecommerce/kafka/exception/GlobalExceptionHandler.java` | 全局异常统一处理 |

---

## 二、死信队列（DLQ）

| 知识点 | 文件路径 | 入口类/方法 | 说明 |
|--------|----------|-------------|------|
| 死信队列服务 | `src/main/java/com/ecommerce/kafka/dlq/DeadLetterQueueService.java` | `writeToDeadLetterQueue()` | 失败消息写入文件 |
| 死信重试服务 | `src/main/java/com/ecommerce/kafka/dlq/DlqRetryService.java` | `retryDeadLetterMessages()` | 定时重试失败消息 |
| 进度管理器 | `src/main/java/com/ecommerce/kafka/dlq/DlqProgressManager.java` | `saveProgress()` | 重试进度管理 |
| DLQ配置 | `src/main/java/com/ecommerce/kafka/dlq/DlqRetryConfig.java` | DLQ重试配置 | 重试次数、间隔等配置 |

---

## 三、服务层（业务逻辑）

| 知识点 | 文件路径 | 入口类/方法 | 说明 | 面试题 |
|--------|----------|-------------|------|--------|
| 订单服务 | `src/main/java/com/ecommerce/kafka/service/OrderServiceImpl.java` | `createOrder()` | 订单创建、处理 | - |
| 库存服务 | `src/main/java/com/ecommerce/kafka/service/InventoryService.java` | `deductInventory()` | 库存扣减（乐观锁防超卖） | 面试题2 |
| 支付服务 | `src/main/java/com/ecommerce/kafka/service/PaymentService.java` | `processPaymentCallback()` | 支付回调（幂等性） | 面试题3 |
| 物流服务 | `src/main/java/com/ecommerce/kafka/service/ShippingService.java` | `processShippingUpdate()` | 物流状态通知 | 面试题4 |
| 优惠券服务 | `src/main/java/com/ecommerce/kafka/service/CouponService.java` | `issueCoupon()` | 优惠券发放 | 面试题5 |
| 积分服务 | `src/main/java/com/ecommerce/kafka/service/PointsService.java` | `processPointsMessage()` | 会员积分计算 | 面试题6 |
| 通知服务 | `src/main/java/com/ecommerce/kafka/service/NotificationService.java` | `sendNotification()` | 多渠道消息通知 | 面试题7 |
| 商品服务 | `src/main/java/com/ecommerce/kafka/service/ProductService.java` | `processProductMessage()` | 商品数据同步 | 面试题10 |
| 用户行为分析 | `src/main/java/com/ecommerce/kafka/service/UserBehaviorService.java` | `processUserBehavior()` | 用户行为分析 | 面试题13 |
| 实时统计 | `src/main/java/com/ecommerce/kafka/service/RealTimeStatisticsService.java` | `recordOrder()` | 实时统计计算 | 面试题15 |
| 分布式锁 | `src/main/java/com/ecommerce/kafka/service/DistributedLockService.java` | `tryLock()` | 分布式锁实现 | 面试题16 |
| 消息监控 | `src/main/java/com/ecommerce/kafka/service/MessageMonitorService.java` | `checkMessageLag()` | 消息积压监控 | 面试题18 |
| 消息重试 | `src/main/java/com/ecommerce/kafka/service/MessageRetryService.java` | `addRetryTask()` | 消息重试机制 | 面试题20 |
| 自定义分区 | `src/main/java/com/ecommerce/kafka/service/CustomPartitionService.java` | `partition()` | 自定义分区策略 | 面试题19 |

---

## 四、分布式事务

| 知识点 | 文件路径 | 入口类/方法 | 说明 | 面试题 |
|--------|----------|-------------|------|--------|
| Kafka事务 | `src/main/java/com/ecommerce/kafka/service/TransactionService.java` | `executeOrderTransaction()` | Kafka事务实现分布式事务 | 面试题1 |
| 事务隔离级别 | `src/main/java/com/ecommerce/kafka/service/TransactionIsolationLevelService.java` | 事务隔离级别 | 事务隔离级别配置 |
| 事务回滚 | `src/main/java/com/ecommerce/kafka/service/TransactionRollbackService.java` | 事务回滚 | 事务回滚处理 |
| 事务场景 | `src/main/java/com/ecommerce/kafka/service/TransactionScenarioService.java` | 事务场景 | 多种事务场景 |

---

## 五、延迟消息（面试题11）

| 知识点 | 文件路径 | 入口类/方法 | 说明 |
|--------|----------|-------------|------|
| 时间轮延迟队列 | `src/main/java/com/ecommerce/kafka/service/TimeWheelDelayQueueService.java` | `addDelayTask()` | 时间轮算法实现（分布式版） |
| 延时主题延迟队列 | `src/main/java/com/ecommerce/kafka/service/ScheduledTopicDelayQueueService.java` | `sendToDelayTopic()` | 延时主题+定时扫描（分布式版） |
| 外部延迟队列 | `src/main/java/com/ecommerce/kafka/service/ExternalDelayQueueService.java` | `addDelayMessage()` | Redis ZSET实现（分布式版） |

---

## 六、测试用例

| 测试内容 | 文件路径 | 测试方法数 |
|---------|----------|-----------|
| 订单服务测试 | `src/test/java/com/ecommerce/kafka/service/OrderServiceTest.java` | 16 |
| 库存服务测试 | `src/test/java/com/ecommerce/kafka/service/InventoryServiceTest.java` | - |
| 支付服务测试 | `src/test/java/com/ecommerce/kafka/service/PaymentServiceTest.java` | - |
| 物流服务测试 | `src/test/java/com/ecommerce/kafka/service/ShippingServiceTest.java` | - |
| 优惠券服务测试 | `src/test/java/com/ecommerce/kafka/service/CouponServiceTest.java` | - |
| 积分服务测试 | `src/test/java/com/ecommerce/kafka/service/PointsServiceTest.java` | - |
| 通知服务测试 | `src/test/java/com/ecommerce/kafka/service/NotificationServiceTest.java` | - |
| 商品服务测试 | `src/test/java/com/ecommerce/kafka/service/ProductServiceTest.java` | - |
| 用户行为服务测试 | `src/test/java/com/ecommerce/kafka/service/UserBehaviorServiceTest.java` | - |
| 实时统计服务测试 | `src/test/java/com/ecommerce/kafka/service/RealTimeStatisticsServiceTest.java` | - |
| 分布式锁服务测试 | `src/test/java/com/ecommerce/kafka/service/DistributedLockServiceTest.java` | - |
| 消息监控服务测试 | `src/test/java/com/ecommerce/kafka/service/MessageMonitorServiceTest.java` | - |
| 消息重试服务测试 | `src/test/java/com/ecommerce/kafka/service/MessageRetryServiceTest.java` | - |
| 事务服务测试 | `src/test/java/com/ecommerce/kafka/service/TransactionServiceTest.java` | - |
| 时间轮延迟队列测试 | `src/test/java/com/ecommerce/kafka/service/TimeWheelDelayQueueServiceTest.java` | - |
| 延时主题延迟队列测试 | `src/test/java/com/ecommerce/kafka/service/ScheduledTopicDelayQueueServiceTest.java` | - |
| 外部延迟队列测试 | `src/test/java/com/ecommerce/kafka/service/ExternalDelayQueueServiceTest.java` | - |
| 本地消息表服务测试 | `src/test/java/com/ecommerce/kafka/service/LocalMessageTableServiceTest.java` | - |
| 死信队列服务测试 | `src/test/java/com/ecommerce/kafka/dlq/DeadLetterQueueServiceTest.java` | 9 |
| DLQ重试服务测试 | `src/test/java/com/ecommerce/kafka/dlq/DlqRetryServiceTest.java` | 9 |
| Kafka集成测试 | `src/test/java/com/ecommerce/kafka/integration/KafkaIntegrationTest.java` | 8 |
| 订单状态测试 | `src/test/java/com/ecommerce/kafka/model/OrderStatusTest.java` | 13 |
| 订单消息测试 | `src/test/java/com/ecommerce/kafka/model/OrderMessageTest.java` | 10 |
| JSON工具测试 | `src/test/java/com/ecommerce/kafka/util/JsonUtilsTest.java` | 17 |
| 幂等性管理器测试 | `src/test/java/com/ecommerce/kafka/util/IdempotentManagerTest.java` | 15 |

---

## 七、核心知识点快速跳转

### 消息不丢失
- 生产端配置：[KafkaProducerConfig.java](src/main/java/com/ecommerce/kafka/config/KafkaProducerConfig.java) - `acks=all`, `retries=Integer.MAX_VALUE`
- 消费端配置：[KafkaConsumerConfig.java](src/main/java/com/ecommerce/kafka/config/KafkaConsumerConfig.java) - `enable.auto.commit=false`

### 消息幂等性
- 生产端幂等：[KafkaProducerConfig.java](src/main/java/com/ecommerce/kafka/config/KafkaProducerConfig.java) - `enable.idempotence=true`
- 消费端幂等：[IdempotentManager.java](src/main/java/com/ecommerce/kafka/util/IdempotentManager.java) - 消息ID去重

### 消息顺序性
- 分区Key：[OrderMessageProducer.java](src/main/java/com/ecommerce/kafka/producer/OrderMessageProducer.java) - 订单ID作为Key
- 版本号校验：[IdempotentManager.java](src/main/java/com/ecommerce/kafka/util/IdempotentManager.java) - `isVersionValid()`

### 死信队列
- 写入：[DeadLetterQueueService.java](src/main/java/com/ecommerce/kafka/dlq/DeadLetterQueueService.java)
- 重试：[DlqRetryService.java](src/main/java/com/ecommerce/kafka/dlq/DlqRetryService.java)
- 进度管理：[DlqProgressManager.java](src/main/java/com/ecommerce/kafka/dlq/DlqProgressManager.java)

### 分布式事务
- Kafka事务：[TransactionService.java](src/main/java/com/ecommerce/kafka/service/TransactionService.java)
- 事务配置：[KafkaProducerConfig.java](src/main/java/com/ecommerce/kafka/config/KafkaProducerConfig.java)

### 延迟消息
- 时间轮方案：[TimeWheelDelayQueueService.java](src/main/java/com/ecommerce/kafka/service/TimeWheelDelayQueueService.java)
- 延时主题方案：[ScheduledTopicDelayQueueService.java](src/main/java/com/ecommerce/kafka/service/ScheduledTopicDelayQueueService.java)
- Redis方案：[ExternalDelayQueueService.java](src/main/java/com/ecommerce/kafka/service/ExternalDelayQueueService.java)

---

## 八、按面试题索引

| 面试题 | 核心代码位置 | 快速跳转 |
|--------|-------------|----------|
| 面试题1：Kafka事务 | [TransactionService.java](src/main/java/com/ecommerce/kafka/service/TransactionService.java) | [跳转](#分布式事务) |
| 面试题2：库存扣减 | [InventoryService.java](src/main/java/com/ecommerce/kafka/service/InventoryService.java) | [跳转](#服务层业务逻辑) |
| 面试题3：支付回调 | [PaymentService.java](src/main/java/com/ecommerce/kafka/service/PaymentService.java) | [跳转](#服务层业务逻辑) |
| 面试题4：物流通知 | [ShippingService.java](src/main/java/com/ecommerce/kafka/service/ShippingService.java) | [跳转](#服务层业务逻辑) |
| 面试题5：优惠券发放 | [CouponService.java](src/main/java/com/ecommerce/kafka/service/CouponService.java) | [跳转](#服务层业务逻辑) |
| 面试题6：会员积分 | [PointsService.java](src/main/java/com/ecommerce/kafka/service/PointsService.java) | [跳转](#服务层业务逻辑) |
| 面试题7：消息通知 | [NotificationService.java](src/main/java/com/ecommerce/kafka/service/NotificationService.java) | [跳转](#服务层业务逻辑) |
| 面试题8：消息积压 | [MessageMonitorService.java](src/main/java/com/ecommerce/kafka/service/MessageMonitorService.java) | [跳转](#服务层业务逻辑) |
| 面试题10：商品同步 | [ProductService.java](src/main/java/com/ecommerce/kafka/service/ProductService.java) | [跳转](#服务层业务逻辑) |
| 面试题11：延迟消息 | [TimeWheelDelayQueueService.java](src/main/java/com/ecommerce/kafka/service/TimeWheelDelayQueueService.java) | [跳转](#延迟消息面试题11) |
| 面试题13：用户行为分析 | [UserBehaviorService.java](src/main/java/com/ecommerce/kafka/service/UserBehaviorService.java) | [跳转](#服务层业务逻辑) |
| 面试题15：实时统计 | [RealTimeStatisticsService.java](src/main/java/com/ecommerce/kafka/service/RealTimeStatisticsService.java) | [跳转](#服务层业务逻辑) |
| 面试题16：分布式锁 | [DistributedLockService.java](src/main/java/com/ecommerce/kafka/service/DistributedLockService.java) | [跳转](#服务层业务逻辑) |
| 面试题18：消息监控 | [MessageMonitorService.java](src/main/java/com/ecommerce/kafka/service/MessageMonitorService.java) | [跳转](#服务层业务逻辑) |
| 面试题19：自定义分区 | [CustomPartitionService.java](src/main/java/com/ecommerce/kafka/service/CustomPartitionService.java) | [跳转](#服务层业务逻辑) |
| 面试题20：消息重试 | [MessageRetryService.java](src/main/java/com/ecommerce/kafka/service/MessageRetryService.java) | [跳转](#服务层业务逻辑) |

---

## 九、项目配置

| 知识点 | 文件路径 | 说明 |
|--------|----------|------|
| 应用配置 | `src/main/resources/application.yml` | Kafka连接配置、DLQ配置等 |
| Maven依赖 | `pom.xml` | Spring Boot、Spring Kafka依赖 |
| Docker部署 | `deploy/docker-compose.yml` | Kafka集群部署配置 |

---

*本文档由 lvdaxianer 自动生成*
