package com.ecommerce.kafka.service;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 消息监控服务
 * 实现面试题18：消息积压监控场景
 * 监控消息积压、消费延迟等
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class MessageMonitorService {

    private static final Logger log = LoggerFactory.getLogger(MessageMonitorService.class);

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final Map<String, TopicMetrics> topicMetrics = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);

    /**
     * 主题指标
     */
    static class TopicMetrics {
        private String topicName;
        private long messageCount;
        private long consumerLag;
        private long lastUpdateTime;
        private double messagesPerSecond;
        private final AtomicLong totalConsumed = new AtomicLong(0);

        public TopicMetrics(String topicName) {
            this.topicName = topicName;
            this.lastUpdateTime = System.currentTimeMillis();
        }

        public String getTopicName() {
            return topicName;
        }

        public long getMessageCount() {
            return messageCount;
        }

        public void setMessageCount(long messageCount) {
            this.messageCount = messageCount;
        }

        public long getConsumerLag() {
            return consumerLag;
        }

        public void setConsumerLag(long consumerLag) {
            this.consumerLag = consumerLag;
        }

        public long getLastUpdateTime() {
            return lastUpdateTime;
        }

        public void setLastUpdateTime(long lastUpdateTime) {
            this.lastUpdateTime = lastUpdateTime;
        }

        public double getMessagesPerSecond() {
            return messagesPerSecond;
        }

        public void setMessagesPerSecond(double messagesPerSecond) {
            this.messagesPerSecond = messagesPerSecond;
        }

        public AtomicLong getTotalConsumed() {
            return totalConsumed;
        }
    }

    /**
     * 初始化监控
     */
    public void initMonitoring() {
        
        scheduler.scheduleAtFixedRate(() -> {
            try {
                checkMessageLag();
            } catch (Exception e) {
                log.error("监控检查失败", e);
            }
        }, 0, 30, TimeUnit.SECONDS);
        
        log.info("消息监控服务已启动");
    }

    /**
     * 检查消息积压
     */
    public void checkMessageLag() {
        
        log.debug("开始检查消息积压");
        
        for (String topic : topicMetrics.keySet()) {
            try {
                TopicMetrics metrics = topicMetrics.get(topic);
                
                // 模拟获取积压量
                long lag = calculateLag(topic);
                metrics.setConsumerLag(lag);
                metrics.setLastUpdateTime(System.currentTimeMillis());
                
                // 计算消费速率
                long totalConsumed = metrics.getTotalConsumed().get();
                long timeDiff = (System.currentTimeMillis() - metrics.getLastUpdateTime()) / 1000;
                if (timeDiff > 0) {
                    double rate = totalConsumed / (double) timeDiff;
                    metrics.setMessagesPerSecond(rate);
                }
                
                // 告警检查
                if (lag > 100000) {
                    log.warn("消息积压严重: topic={}, lag={}", topic, lag);
                    sendAlert(topic, lag);
                }
                
            } catch (Exception e) {
                log.error("检查主题积压失败: topic={}", topic, e);
            }
        }
    }

    /**
     * 计算消费延迟
     */
    private long calculateLag(String topic) {
        // 实际实现应该通过AdminClient获取
        // 这里简化返回随机值
        return new Random().nextInt(10000);
    }

    /**
     * 记录消费进度
     */
    public void recordConsumption(String topic, long offset) {
        
        TopicMetrics metrics = topicMetrics.computeIfAbsent(topic, TopicMetrics::new);
        
        long currentOffset = metrics.getTotalConsumed().incrementAndGet();
        
        log.debug("记录消费进度: topic={}, offset={}, totalConsumed={}", 
                topic, offset, currentOffset);
    }

    /**
     * 获取主题指标
     */
    public TopicMetrics getTopicMetrics(String topic) {
        return topicMetrics.get(topic);
    }

    /**
     * 获取所有主题指标
     */
    public Map<String, TopicMetrics> getAllMetrics() {
        return new HashMap<>(topicMetrics);
    }

    /**
     * 发送告警
     */
    private void sendAlert(String topic, long lag) {
        
        log.error("发送告警: topic={}, lag={}", topic, lag);
        
        // 实际应该发送邮件、短信等
    }

    /**
     * 消费速率监控
     */
    public double getConsumptionRate(String topic) {
        TopicMetrics metrics = topicMetrics.get(topic);
        return metrics != null ? metrics.getMessagesPerSecond() : 0.0;
    }

    /**
     * 获取消费延迟
     */
    public long getConsumerLag(String topic) {
        TopicMetrics metrics = topicMetrics.get(topic);
        return metrics != null ? metrics.getConsumerLag() : 0;
    }

    /**
     * 健康检查
     */
    public boolean healthCheck() {
        
        try (AdminClient adminClient = AdminClient.create(getAdminProps())) {
            
            DescribeClusterResult result = adminClient.describeCluster();
            
            return result.controller().get() != null;
            
        } catch (Exception e) {
            log.error("健康检查失败", e);
            return false;
        }
    }

    /**
     * 获取AdminClient配置
     */
    private Properties getAdminProps() {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        return props;
    }

    /**
     * 关闭监控
     */
    public void shutdown() {
        
        scheduler.shutdown();
        
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
        }
        
        log.info("消息监控服务已关闭");
    }
}
