package com.ecommerce.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Kafka Topic配置类
 * <p>
 * 负责创建和管理Kafka Topic，包括：
 * 1. 订单Topic：用于订单消息的生产和消费
 * 2. 死信队列Topic：用于存储处理失败的消息
 * </p>
 * <p>
 * Topic配置要点：
 * 1. 分区数：3个分区，支持并行消费，提高吞吐量
 * 2. 副本数：3个副本，保证数据可靠性（测试环境为1）
 * 3. 最小同步副本数：2个，保证至少2个副本写入成功才算成功（测试环境为1）
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${app.kafka.topic.order:ecommerce-order}")
    private String orderTopic;

    @Value("${app.kafka.topic.order-status:ecommerce-order-status}")
    private String orderStatusTopic;

    @Value("${app.kafka.topic.dead-letter:ecommerce-order-dlq}")
    private String deadLetterTopic;

    @Value("${app.kafka.topic.replicas:3}")
    private int replicas;

    @Value("${app.kafka.topic.min-insync-replicas:2}")
    private String minInsyncReplicas;

    /**
     * 创建订单Topic
     * <p>
     * Topic配置说明：
     * - name: Topic名称
     * - partitions: 分区数，3个分区支持3个消费者并行消费
     * - replicas: 副本数，默认3个副本，测试环境可配置为1
     * - minInSyncReplicas: 最小同步副本数，默认2个
     * </p>
     *
     * @return 订单Topic配置
     */
    @Bean
    public NewTopic orderTopic() {
        return TopicBuilder.name(orderTopic)
                .partitions(3)
                .replicas(replicas)
                .config("min.insync.replicas", minInsyncReplicas)
                .build();
    }

    /**
     * 创建订单状态变更Topic
     * <p>
     * 用于订单状态变更事件的发布和订阅
     * </p>
     *
     * @return 订单状态Topic配置
     */
    @Bean
    public NewTopic orderStatusTopic() {
        return TopicBuilder.name(orderStatusTopic)
                .partitions(3)
                .replicas(replicas)
                .config("min.insync.replicas", minInsyncReplicas)
                .build();
    }

    /**
     * 创建死信队列Topic
     * <p>
     * 用于存储处理失败的消息，便于后续人工处理或重试
     * 死信队列的特点：
     * 1. 分区数较少，因为失败消息数量通常较少
     * 2. 保留时间较长，便于问题排查
     * </p>
     *
     * @return 死信队列Topic配置
     */
    @Bean
    public NewTopic deadLetterTopic() {
        return TopicBuilder.name(deadLetterTopic)
                .partitions(1)
                .replicas(replicas)
                .config("min.insync.replicas", minInsyncReplicas)
                .config("retention.ms", "604800000")
                .build();
    }
}
