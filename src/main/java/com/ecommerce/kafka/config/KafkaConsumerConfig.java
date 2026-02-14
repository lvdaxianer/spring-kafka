package com.ecommerce.kafka.config;

import com.ecommerce.kafka.model.OrderMessage;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka消费者配置类
 * <p>
 * 负责配置Kafka消费者的各项参数，保证：
 * 1. 消息不丢失：通过手动提交offset
 * 2. 消息幂等性：配合业务层去重实现
 * 3. 消息顺序性：通过单线程消费同一分区实现
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@EnableKafka
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id:ecommerce-order-group}")
    private String groupId;

    /**
     * 创建消费者工厂
     * <p>
     * 关键配置说明：
     * - BOOTSTRAP_SERVERS_CONFIG: Kafka集群地址
     * - KEY_DESERIALIZER_CLASS_CONFIG: Key反序列化器
     * - VALUE_DESERIALIZER_CLASS_CONFIG: Value反序列化器
     * - GROUP_ID_CONFIG: 消费者组ID
     * - ENABLE_AUTO_COMMIT_CONFIG: 关闭自动提交，使用手动提交
     * - AUTO_OFFSET_RESET_CONFIG: 从最早的offset开始消费
     * - MAX_POLL_RECORDS_CONFIG: 单次拉取最大消息数
     * - ISOLATION_LEVEL_CONFIG: 隔离级别，read_committed只读取已提交的消息
     * </p>
     *
     * @return 消费者工厂
     */
    @Bean
    public ConsumerFactory<String, OrderMessage> consumerFactory() {
        Map<String, Object> props = new HashMap<>(16);
        
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        
        // 消费者组ID
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        
        // 关闭自动提交offset，使用手动提交
        // 原因：自动提交可能在消息处理失败前就提交了offset，导致消息丢失
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        // 当没有初始offset或offset无效时，从最早的记录开始消费
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        // 单次poll最大拉取消息数，控制消费速度
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        
        // poll间隔最大时间，超过此时间未poll会触发rebalance
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);
        
        // 心跳间隔，3秒
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);
        
        // 会话超时时间，10秒
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000);
        
        // 隔离级别，read_committed只读取已提交的事务消息
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        
        // JsonDeserializer信任所有包（仅开发环境，生产环境应指定具体包）
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        
        // 指定反序列化的目标类型
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderMessage.class.getName());
        
        return new DefaultKafkaConsumerFactory<>(props);
    }

    /**
     * 创建Kafka监听器容器工厂
     * <p>
     * 容器工厂配置说明：
     * - setConcurrency: 并发消费者数量，每个分区对应一个消费者线程
     * - ackMode: 手动立即提交模式，处理完成后立即提交offset
     * - missingTopicsFatal: 当Topic不存在时是否抛出异常
     * </p>
     *
     * @return 监听器容器工厂
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderMessage> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, OrderMessage> factory = 
                new ConcurrentKafkaListenerContainerFactory<>();
        
        factory.setConsumerFactory(consumerFactory());
        
        // 并发消费者数量，3个线程并行消费
        // 注意：如果分区数小于3，实际并发数等于分区数
        factory.setConcurrency(3);
        
        // 手动立即提交模式：处理完成后立即提交offset
        // MANUAL: 手动提交，但不一定是立即
        // MANUAL_IMMEDIATE: 手动立即提交
        // BATCH: 批量处理完成后自动提交
        // RECORD: 每条记录处理完成后自动提交
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        
        // 当Topic不存在时，不抛出异常，只是记录警告日志
        factory.getContainerProperties().setMissingTopicsFatal(false);
        
        return factory;
    }

    /**
     * 创建批量消费监听器容器工厂
     * <p>
     * 用于批量消费场景，提高消费吞吐量
     * </p>
     *
     * @return 批量消费监听器容器工厂
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderMessage> batchKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, OrderMessage> factory = 
                new ConcurrentKafkaListenerContainerFactory<>();
        
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.getContainerProperties().setMissingTopicsFatal(false);
        
        return factory;
    }
}
