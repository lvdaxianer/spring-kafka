# Spring Kafka 企业级应用模板

## 项目概述
本项目是一个基于 Spring Boot 3.x 的 Kafka 企业级应用模板，提供完整的消息生产者和消费者功能，
包含错误处理、重试机制、监控等企业级特性。

## 技术栈
- Java 17+
- Spring Boot 3.x
- Spring Kafka
- Apache Kafka

## 核心功能
1. **消息生产者**：支持同步/异步发送消息，支持消息回调
2. **消息消费者**：支持单条/批量消费，支持手动/自动提交 offset
3. **错误处理**：完善的异常处理机制，支持重试和死信队列
4. **监控**：集成健康检查和指标监控

## 项目结构
```
spring-kafka/
├── src/main/java/
│   ├── config/          # Kafka 配置类
│   ├── producer/        # 消息生产者
│   ├── consumer/        # 消息消费者
│   ├── model/           # 消息模型
│   ├── exception/       # 异常处理
│   └── util/            # 工具类
├── src/main/resources/
│   └── application.yml  # 配置文件
└── pom.xml              # Maven 依赖
```

## 开发规范
- 遵循阿里巴巴 Java 开发规范
- 使用 commons-lang3、commons-collections4、commons-io 等工具包
- 不使用 hutool 包
- 所有类和方法必须有完整的注释

## 作者信息
待补充
