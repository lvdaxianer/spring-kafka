package com.ecommerce.kafka.config;

import com.ecommerce.kafka.model.OrderMessage;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka生产者配置类
 * <p>
 * 负责配置Kafka生产者的各项参数，保证：
 * 1. 消息不丢失：通过acks=all和重试机制
 * 2. 消息幂等性：通过enable.idempotence=true
 * 3. 消息顺序性：通过max.in.flight.requests.per.connection控制
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    /**
     * 创建生产者工厂
     * <p>
     * 关键配置说明：
     * - BOOTSTRAP_SERVERS_CONFIG: Kafka集群地址
     * - KEY_SERIALIZER_CLASS_CONFIG: Key序列化器，使用StringSerializer
     * - VALUE_SERIALIZER_CLASS_CONFIG: Value序列化器，使用JsonSerializer
     * - ACKS_CONFIG: 确认机制，all表示所有ISR副本都确认
     * - RETRIES_CONFIG: 重试次数，Integer.MAX_VALUE表示无限重试
     * - ENABLE_IDEMPOTENCE_CONFIG: 开启幂等性，防止消息重复
     * - MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION: 最大并发请求数，配合幂等性使用
     * - BATCH_SIZE_CONFIG: 批量发送大小
     * - LINGER_MS_CONFIG: 批量发送等待时间
     * - BUFFER_MEMORY_CONFIG: 生产者缓冲区大小
     * </p>
     *
     * @return 生产者工厂
     */
    @Bean
    public ProducerFactory<String, OrderMessage> producerFactory() {
        Map<String, Object> configProps = new HashMap<>(16);
        
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        
        // 保证消息不丢失：acks=all，所有ISR副本都确认后才认为发送成功
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // 发送失败时无限重试，直到成功或超时
        configProps.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        
        // 重试间隔，100ms
        configProps.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 100L);
        
        // 开启幂等性生产者，防止网络重试导致消息重复
        // 幂等性生产者会为每条消息分配序列号，Broker端去重
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        // 最大并发请求数，配合enable.idempotence=true使用时，最大可设为5
        // 超过5会导致幂等性失效，但仍能保证顺序性（因为幂等性生产者会保证顺序）
        configProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        
        // 批量发送大小，16KB
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        
        // 批量发送等待时间，5ms
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 5L);
        
        // 生产者缓冲区大小，32MB
        configProps.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432L);
        
        // 请求超时时间，30秒
        configProps.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        
        // 交付超时时间，120秒（包括重试时间）
        configProps.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        
        return new DefaultKafkaProducerFactory<>(configProps);
    }

    /**
     * 创建KafkaTemplate
     * <p>
     * KafkaTemplate是Spring Kafka提供的生产者模板，封装了消息发送的常用操作：
     * 1. send(): 发送消息
     * 2. sendDefault(): 发送消息到默认Topic
     * 3. 回调机制：支持发送结果回调
     * </p>
     *
     * @return KafkaTemplate实例
     */
    @Bean
    public KafkaTemplate<String, OrderMessage> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
