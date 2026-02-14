任务清单：
---
# task1

- 基于springboot 以及 kafka 模拟一个电商场景。
- 要求包含如下内容：
    - 有完整的 生产者 以及 消费者的全流程。
    - 要保证全链路消息不丢失。
    - 要保证消息幂等性。
    - 高并发下 处理订单状态不混乱。

- 需要有完整的测试case。
- 能保证所有的测试case都能通过。
- 连接地址是：localhost:19092,localhost:19093,localhost:19094 

# task2

完成情况：
---

# answer1

√ 完成。基于Spring Boot 3.2 + Spring Kafka 3.1 实现电商场景的完整消息系统。

## 拆分子任务
- [x] 创建 pom.xml - Maven依赖配置
- [x] 创建 application.yml - Kafka连接配置（localhost:19092,localhost:19093,localhost:19094）
- [x] 创建主启动类 EcommerceKafkaApplication
- [x] 创建 model 层 - 订单消息模型、状态枚举
- [x] 创建 config 层 - Kafka生产者/消费者/Topic配置
- [x] 创建 exception 层 - 自定义异常、全局异常处理
- [x] 创建 util 层 - JSON工具类、幂等性管理器
- [x] 创建 producer 层 - 订单消息生产者
- [x] 创建 consumer 层 - 订单消息消费者
- [x] 创建 service 层 - 订单服务模拟
- [x] 创建 dlq 层 - 死信队列服务（文件追加写入）
- [x] 创建 dlq 层 - 死信队列定时重试（进度记录、终极失败转移）
- [x] 创建测试case - 97个测试全部通过

## 核心实现

### 1. 全链路消息不丢失
```yaml
# 生产端配置
acks: all                    # 所有ISR副本都确认
retries: 2147483647          # 无限重试
enable-idempotence: true     # 开启幂等性

# 消费端配置
enable-auto-commit: false    # 手动提交offset
ack-mode: manual_immediate   # 立即手动提交
```

### 2. 消息幂等性
- 生产端：`enable.idempotence=true`，Broker端自动去重
- 消费端：`IdempotentManager` 记录已处理消息ID，重复消息自动跳过

### 3. 高并发下订单状态不混乱
- **分区Key**：订单ID作为Kafka消息Key，同一订单消息发送到同一分区
- **版本号乐观锁**：消息携带版本号，消费端校验版本号连续性
- **状态转换规则**：`OrderStatus.canTransitionTo()` 定义合法状态转换

```java
// 版本校验逻辑
if (!idempotentManager.isVersionValid(orderId, messageVersion)) {
    log.warn("消息版本无效，跳过");
    acknowledgment.acknowledge();
    return;
}
```

### 4. 死信队列（DLQ）
消费失败的消息写入本地文件，特点：
- 顺序追加写入，只添加不删除和编辑
- 文件锁保护，多线程安全
- 按天滚动（dlq-yyyy-MM-dd.log）
- JSON格式，包含完整异常信息

```java
// 死信队列写入
deadLetterQueueService.writeToDeadLetterQueue(
    orderMessage, exception, partition, offset, retryCount);
```

### 5. 死信队列定时重试
- **定时任务**：每5分钟自动重试死信队列中的消息
- **进度记录**：记录每条消息的处理状态和重试次数
- **终极失败转移**：超过最大重试次数的消息转移到exhausted目录
- **消费坐标追踪**：通过进度文件记录处理到哪一行

```
logs/dlq/
├── dlq-2024-01-01.log           # 死信队列文件
├── progress/                    # 进度文件目录
│   └── dlq-2024-01-01.log.progress.json
└── exhausted/                   # 终极失败文件目录
    └── exhausted-2024-01-01.log
```
- 按天滚动（dlq-yyyy-MM-dd.log）
- JSON格式，包含完整异常信息

```java
// 死信队列写入
deadLetterQueueService.writeToDeadLetterQueue(
    orderMessage, exception, partition, offset, retryCount);
```

## 修改了哪些地方
- 技术栈：Spring Boot 3.2.0, Spring Kafka 3.1.0, Java 17
- 连接地址：`localhost:19092,localhost:19093,localhost:19094`
- 测试：使用EmbeddedKafka进行集成测试
- DLQ：文件追加写入，按天滚动
- DLQ重试：定时任务重试，进度记录，终极失败转移

## 代码规范
- 使用 commons-lang3, commons-collections4, commons-io 工具包
- 所有类和方法有完整注释，作者：lvdaxianer
- 遵循阿里巴巴Java开发规范

## 测试覆盖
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
| **总计** | **97** |

## 核心关键字
- Kafka消息不丢失：acks=all, 手动提交offset
- 消息幂等性：enable.idempotence, 消息ID去重
- 消息顺序性：分区Key, 版本号乐观锁
- 状态机：OrderStatus状态转换
- 死信队列：文件追加写入, 文件锁, 按天滚动
- 死信队列重试：定时任务, 进度记录, 终极失败转移, 消费坐标追踪

## 后续建议
1. 幂等性存储改用Redis，支持分布式环境
2. DLQ管理界面（查看进度、手动触发重试、删除记录）
3. 集成分布式事务（Kafka事务或本地消息表）
4. 添加Prometheus监控和告警
5. 集成分布式追踪（SkyWalking）

## 值得学习的地方
1. 配置即文档：所有Kafka配置都有详细注释
2. 防御性编程：参数校验、状态校验、版本校验
3. 完整测试覆盖：97个测试用例，覆盖全流程
4. 状态机设计：订单状态转换规则清晰
5. 死信队列设计：文件追加写入，进度持久化，终极失败转移

# answer2

√ 完成。所有97个测试case全部通过。

```bash
[INFO] Tests run: 97, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

测试覆盖：
- Model层测试：状态转换、equals/hashCode
- Util层测试：JSON序列化、幂等性管理
- Service层测试：订单CRUD、状态流转
- DLQ层测试：文件写入、定时重试、进度持久化、终极失败转移
- Integration层测试：Kafka完整流程（生产/消费）
