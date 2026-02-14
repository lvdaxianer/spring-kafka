package com.ecommerce.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 电商Kafka应用主启动类
 * <p>
 * 本应用是基于Spring Boot和Spring Kafka的电商场景消息系统，提供：
 * 1. 完整的生产者和消费者全流程
 * 2. 全链路消息不丢失保证
 * 3. 消息幂等性保证
 * 4. 高并发下订单状态顺序处理
 * 5. 死信队列定时重试消费
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@SpringBootApplication
@EnableScheduling
public class EcommerceKafkaApplication {

    public static void main(String[] args) {
        SpringApplication.run(EcommerceKafkaApplication.class, args);
    }
}
