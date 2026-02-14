# Kafka 三节点集群部署文档

## 一、部署架构

本方案采用 Docker Compose 部署三节点 Kafka 集群（KRaft 模式，无需 Zookeeper），架构如下：

```
┌─────────────────────────────────────────────────────────────┐
│                      Docker Network                          │
│                         kafka-net                            │
│                                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │
│  │   Kafka-1    │  │   Kafka-2    │  │   Kafka-3    │      │
│  │ Port:19092   │  │ Port:19093   │  │ Port:19094   │      │
│  │ Broker:1     │  │ Broker:2     │  │ Broker:3     │      │
│  │ Controller:1 │  │ Controller:2 │  │ Controller:3 │      │
│  └──────────────┘  └──────────────┘  └──────────────┘      │
│         │                  │                  │              │
│         └──────────────────┼──────────────────┘              │
│                            │                                 │
│                    ┌───────────────┐                        │
│                    │   Kafka UI    │                        │
│                    │   Port:8080   │                        │
│                    └───────────────┘                        │
└─────────────────────────────────────────────────────────────┘
```

### 集群组成

| 组件      | 容器名称  | 端口映射        | 说明               |
|-----------|-----------|-----------------|--------------------|
| Kafka-1   | kafka-1   | 19092:9092, 9091:9091 | Kafka Broker 1 + Controller |
| Kafka-2   | kafka-2   | 19093:9092, 9092:9091 | Kafka Broker 2 + Controller |
| Kafka-3   | kafka-3   | 19094:9092, 9093:9091 | Kafka Broker 3 + Controller |
| Kafka UI  | kafka-ui  | 8080:8080       | 可视化管理界面     |

### docker-compose.yml 属性说明

#### 顶层配置

| 属性 | 说明 |
|------|------|
| `version: '3.8'` | Docker Compose 文件版本号，指定兼容的 Compose 规范版本 |
| `services:` | 定义所有需要启动的服务容器 |
| `networks:` | 定义容器网络配置 |
| `volumes:` | 定义数据持久化卷 |

#### 服务通用配置

| 属性 | 说明 |
|------|------|
| `image:` | 使用的 Docker 镜像名称和标签 |
| `container_name:` | 容器的自定义名称 |
| `hostname:` | 容器内的主机名，用于网络通信标识 |
| `ports:` | 端口映射，格式为 `宿主机端口:容器端口` |
| `environment:` | 环境变量配置，传递给容器的参数 |
| `volumes:` | 数据卷挂载，将宿主机目录/卷挂载到容器内 |
| `networks:` | 指定容器加入的网络 |
| `depends_on:` | 定义服务依赖关系 |

#### Kafka 服务配置详解

| 环境变量 | 值示例 | 说明 |
|----------|--------|------|
| `KAFKA_NODE_ID` | 1 | Kafka 节点唯一标识符，每个节点必须不同 |
| `KAFKA_PROCESS_ROLES` | broker,controller | 节点角色：`broker` 处理客户端请求，`controller` 负责集群元数据管理 |
| `KAFKA_LISTENERS` | PLAINTEXT://:9092,CONTROLLER://:9091 | 监听器配置，定义服务绑定的接口和端口 |
| `KAFKA_ADVERTISED_LISTENERS` | localhost:19092 | 客户端连接时通告的地址，用于跨网络通信 |
| `KAFKA_CONTROLLER_LISTENER_NAMES` | CONTROLLER | Controller 监听器名称 |
| `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` | CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT | 监听器与安全协议的映射 |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | 1@kafka-1:9091,2@kafka-2:9091,3@kafka-3:9091 | Controller 选举投票者列表，格式为 `节点ID@主机名:端口` |
| `KAFKA_INTER_BROKER_LISTENER_NAME` | PLAINTEXT | Broker 间通信使用的监听器名称 |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | 3 | `__consumer_offsets` 主题的副本数 |
| `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR` | 2 | 事务日志最小 ISR（In-Sync Replicas）副本数 |
| `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR` | 3 | 事务日志的副本数 |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | 0 | Consumer Group 初始重平衡延迟时间（毫秒） |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | "true" | 是否自动创建不存在的 Topic |
| `KAFKA_LOG_RETENTION_HOURS` | 168 | 日志保留时间（小时），7天 |
| `KAFKA_LOG_SEGMENT_BYTES` | 1073741824 | 日志分段大小，1GB |
| `KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS` | 300000 | 日志清理检查间隔（毫秒），5分钟 |
| `KAFKA_NUM_PARTITIONS` | 3 | 新建 Topic 的默认分区数 |
| `KAFKA_DEFAULT_REPLICATION_FACTOR` | 3 | 新建 Topic 的默认副本数 |
| `KAFKA_MIN_INSYNC_REPLICAS` | 2 | 最小同步副本数，用于保证数据可靠性 |
| `KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE` | "false" | 是否允许非同步副本成为 Leader，false 表示禁止 |
| `CLUSTER_ID` | MkU3OEVBNTcwNTJENDM2Qk | Kafka 集群唯一标识符（Base64 编码） |

#### Kafka-UI 配置详解

| 环境变量 | 说明 |
|----------|------|
| `KAFKA_CLUSTERS_0_NAME` | UI 中显示的集群名称 |
| `KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS` | 集群引导服务器地址，逗号分隔多个 |

#### 网络配置

| 属性 | 值 | 说明 |
|------|-----|------|
| `driver` | bridge | 网络驱动类型，bridge 模式允许容器间通信 |

## 二、环境要求

### 2.1 软件要求

| 软件          | 版本要求    | 说明                        |
|---------------|-------------|-----------------------------|
| Docker        | 20.10+      | 容器运行环境                |
| Docker Compose| 2.0+        | 容器编排工具                |

### 2.2 硬件要求

| 资源   | 最低要求 | 推荐配置 |
|--------|----------|----------|
| CPU    | 4核      | 8核      |
| 内存   | 8GB      | 16GB     |
| 磁盘   | 20GB     | 50GB     |

## 三、部署步骤

### 3.1 检查环境

```bash
# 检查 Docker 版本
docker --version

# 检查 Docker Compose 版本
docker-compose --version
```

### 3.2 启动集群

```bash
# 进入部署目录
cd deploy

# 启动所有服务（后台运行）
docker-compose up -d

# 查看服务状态
docker-compose ps
```

### 3.3 查看日志

```bash
# 查看所有服务日志
docker-compose logs -f

# 查看单个服务日志
docker-compose logs -f kafka-1
```

### 3.4 停止集群

```bash
# 停止所有服务
docker-compose down

# 停止并删除数据卷
docker-compose down -v
```

## 四、集群验证

### 4.1 检查服务状态

```bash
# 查看所有容器状态
docker-compose ps

# 预期输出：所有服务状态为 Up
```

### 4.2 验证 Kafka 集群

```bash
# 进入 Kafka 容器
docker exec -it kafka-1 bash

# 查看 Broker 元数据（KRaft 模式）
kafka-metadata-quorum --bootstrap-server kafka-1:9092 describe --status

# 查看 Topic 列表
kafka-topics --bootstrap-server kafka-1:9092 --list

# 创建测试 Topic（3分区，3副本）
kafka-topics --bootstrap-server kafka-1:9092 \
  --create \
  --topic test-topic \
  --partitions 3 \
  --replication-factor 3

# 查看 Topic 详情
kafka-topics --bootstrap-server kafka-1:9092 \
  --describe \
  --topic test-topic

# 发送测试消息
kafka-console-producer --bootstrap-server kafka-1:9092 --topic test-topic
# 输入消息后按 Ctrl+C 退出

# 消费测试消息
kafka-console-consumer --bootstrap-server kafka-1:9092 \
  --topic test-topic \
  --from-beginning
```

### 4.3 验证集群高可用

```bash
# 查看 Topic 分区分布
kafka-topics --bootstrap-server kafka-1:9092 \
  --describe \
  --topic test-topic

# 模拟节点故障（停止 Kafka-1）
docker-compose stop kafka-1

# 再次查看 Topic（Leader 会自动切换到其他节点）
kafka-topics --bootstrap-server kafka-2:9092 \
  --describe \
  --topic test-topic

# 恢复节点
docker-compose start kafka-1
```

### 4.4 访问 Kafka UI

打开浏览器访问：http://localhost:8080

可以查看：
- Brokers 信息
- Topics 列表和详情
- 消息内容
- Consumer Groups

## 五、Spring Boot 连接配置

### 5.1 application.yml 配置

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:19092,localhost:19093,localhost:19094
    producer:
      acks: all
      retries: 3
      batch-size: 16384
      buffer-memory: 33554432
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
      properties:
        enable.idempotence: true
        max.in.flight.requests.per.connection: 5
    consumer:
      group-id: spring-kafka-group
      auto-offset-reset: earliest
      enable-auto-commit: false
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      max-poll-records: 100
    listener:
      ack-mode: manual
      concurrency: 3
```

### 5.2 生产环境配置建议

```yaml
spring:
  kafka:
    bootstrap-servers: kafka-1:9092,kafka-2:9092,kafka-3:9092
    producer:
      acks: all
      retries: 3
      properties:
        enable.idempotence: true
        max.in.flight.requests.per.connection: 1
        delivery.timeout.ms: 120000
        request.timeout.ms: 30000
    consumer:
      group-id: ${spring.application.name}
      auto-offset-reset: earliest
      enable-auto-commit: false
      max-poll-records: 50
      properties:
        max.poll.interval.ms: 300000
        session.timeout.ms: 30000
        heartbeat.interval.ms: 10000
    listener:
      ack-mode: manual
      concurrency: 3
      missing-topics-fatal: false
```

## 六、关键配置说明

### 6.1 Kafka 核心参数

| 参数                              | 值   | 说明                                      |
|-----------------------------------|------|-------------------------------------------|
| KAFKA_NUM_PARTITIONS              | 3    | 默认分区数                                |
| KAFKA_DEFAULT_REPLICATION_FACTOR  | 3    | 默认副本数                                |
| KAFKA_MIN_INSYNC_REPLICAS         | 2    | 最小同步副本数（保证数据不丢失）          |
| KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR | 3 | __consumer_offsets 主题副本数        |
| KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE | false | 禁止非同步副本成为 Leader             |
| KAFKA_TRANSACTION_STATE_LOG_MIN_ISR | 2   | 事务日志最小 ISR 副本数                  |
| KAFKA_AUTO_CREATE_TOPICS_ENABLE   | true | 是否自动创建 Topic                       |

### 6.2 KRaft 模式说明

本集群采用 Kafka 3.4+ 引入的 KRaft 模式，相比传统 Zookeeper 模式：
- **无需 Zookeeper**：Controller 功能内置在 Kafka Broker 中
- **简化部署**：配置更简单，减少组件依赖
- **更好性能**：减少网络跳转，降低延迟

### 6.3 高可用保证

1. **数据不丢失**
   - `acks=all`：生产者等待所有 ISR 副本确认
   - `min.insync.replicas=2`：至少 2 个副本同步
   - `enable.idempotence=true`：开启幂等性

2. **高可用性**
   - 3 个 Kafka 节点组成集群，每个节点既是 Broker 也是 Controller
   - Controller 使用 Raft 协议进行选举
   - 自动 Leader 选举和故障转移

3. **消息顺序性**
   - `max.in.flight.requests.per.connection=1` 或使用幂等生产者
   - 保证同一分区消息顺序

## 七、常见问题

### 7.1 容器启动失败

```bash
# 查看容器日志
docker-compose logs kafka-1

# 检查端口占用
lsof -i :19092
lsof -i :9091

# 清理并重新启动
docker-compose down -v
docker-compose up -d
```

### 7.2 无法连接到 Kafka

```bash
# 检查网络
docker network ls
docker network inspect deploy_kafka-net

# 确认容器在同一网络
docker inspect kafka-1 | grep NetworkMode

# 测试容器间网络连通性
docker exec kafka-1 ping kafka-2
```

### 7.3 Topic 创建失败

```bash
# 检查 Kafka Broker 状态
kafka-broker-api-versions --bootstrap-server kafka-1:9092

# 检查集群元数据
kafka-metadata-quorum --bootstrap-server kafka-1:9092 describe
```

### 7.4 消费者组问题

```bash
# 查看消费者组列表
kafka-consumer-groups --bootstrap-server kafka-1:9092 --list

# 查看消费者组详情
kafka-consumer-groups --bootstrap-server kafka-1:9092 \
  --describe \
  --group spring-kafka-group

# 重置消费者组 offset
kafka-consumer-groups --bootstrap-server kafka-1:9092 \
  --group spring-kafka-group \
  --topic test-topic \
  --reset-offsets \
  --to-earliest \
  --execute
```

## 八、运维命令

### 8.1 Topic 管理

```bash
# 创建 Topic
kafka-topics --bootstrap-server kafka-1:9092 \
  --create \
  --topic my-topic \
  --partitions 6 \
  --replication-factor 3

# 查看 Topic 列表
kafka-topics --bootstrap-server kafka-1:9092 --list

# 查看 Topic 详情
kafka-topics --bootstrap-server kafka-1:9092 \
  --describe \
  --topic my-topic

# 修改 Topic 分区数（只能增加）
kafka-topics --bootstrap-server kafka-1:9092 \
  --alter \
  --topic my-topic \
  --partitions 9

# 删除 Topic
kafka-topics --bootstrap-server kafka-1:9092 \
  --delete \
  --topic my-topic
```

### 8.2 消息操作

```bash
# 生产消息
kafka-console-producer --bootstrap-server kafka-1:9092 \
  --topic my-topic

# 消费消息
kafka-console-consumer --bootstrap-server kafka-1:9092 \
  --topic my-topic \
  --from-beginning

# 查看消息数量
kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list kafka-1:9092 \
  --topic my-topic

# 生产带 key 的消息
kafka-console-producer --bootstrap-server kafka-1:9092 \
  --topic my-topic \
  --property parse-key=true \
  --property key.separator=:
```

### 8.3 集群管理

```bash
# 查看集群元数据（KRaft 模式）
kafka-metadata-quorum --bootstrap-server kafka-1:9092 describe

# 查看 Broker 信息
kafka-broker-api-versions --bootstrap-server kafka-1:9092

# 查看集群配置
kafka-configs --bootstrap-server kafka-1:9092 \
  --entity-type brokers \
  --entity-default \
  --describe

# 查看控制器状态
kafka-metadata-quorum --bootstrap-server kafka-1:9092 describe --status
```

## 九、性能调优

### 9.1 JVM 调优

```yaml
environment:
  KAFKA_HEAP_OPTS: "-Xms2g -Xmx2g"
  KAFKA_JVM_PERFORMANCE_OPTS: "-XX:+UseG1GC -XX:MaxGCPauseMillis=20"
```

### 9.2 生产者调优

```yaml
spring:
  kafka:
    producer:
      batch-size: 32768
      buffer-memory: 67108864
      properties:
        linger.ms: 10
        compression.type: lz4
```

### 9.3 消费者调优

```yaml
spring:
  kafka:
    consumer:
      max-poll-records: 500
      fetch.min.bytes: 1048576
      fetch.max.wait.ms: 500
    listener:
      concurrency: 6
      type: batch
```

## 十、监控与告警

### 10.1 关键监控指标

| 指标                          | 说明                     | 告警阈值      |
|-------------------------------|--------------------------|---------------|
| UnderReplicatedPartitions     | 未同步分区数             | > 0           |
| OfflinePartitionsCount        | 离线分区数               | > 0           |
| ActiveControllerCount         | 活跃 Controller 数量     | = 1           |
| BytesInPerSec                 | 每秒写入字节数           | 视业务而定    |
| BytesOutPerSec                | 每秒读取字节数           | 视业务而定    |
| MessagesInPerSec              | 每秒消息数               | 视业务而定    |

### 10.2 使用 Kafka UI 监控

访问 http://localhost:8080 可以查看：
- Brokers 状态和指标
- Topics 消息速率
- Consumer Groups 消费延迟

---

**作者**：lvdaxianer
**创建时间**：2025-02-14
**适用版本**：Kafka 7.5.0 (Confluent Platform) / Kafka 3.4+ (KRaft 模式)
