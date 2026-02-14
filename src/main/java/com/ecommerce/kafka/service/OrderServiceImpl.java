package com.ecommerce.kafka.service;

import com.ecommerce.kafka.exception.OrderException;
import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;
import com.ecommerce.kafka.util.IdempotentManager;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 订单服务实现类
 * <p>
 * 基于内存的订单服务实现，用于演示和测试。
 * 生产环境应使用数据库（如MySQL）进行持久化存储。
 * </p>
 * <p>
 * 使用ConcurrentHashMap保证线程安全，支持高并发场景。
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@Service
public class OrderServiceImpl implements OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderServiceImpl.class);

    /**
     * 订单存储，使用ConcurrentHashMap保证线程安全
     * Key: 订单ID
     * Value: 订单消息
     */
    private final Map<String, OrderMessage> orderStore = new ConcurrentHashMap<>();

    private final IdempotentManager idempotentManager;

    public OrderServiceImpl(IdempotentManager idempotentManager) {
        this.idempotentManager = idempotentManager;
    }

    /**
     * 创建订单
     * <p>
     * 创建订单的条件：
     * 1. 订单ID不能为空
     * 2. 订单不能已存在
     * 3. 订单状态必须为PENDING
     * 4. 版本号必须为1
     * </p>
     *
     * @param orderMessage 订单消息，不能为null
     * @return 创建成功返回true，否则返回false
     */
    @Override
    public boolean createOrder(OrderMessage orderMessage) {
        Objects.requireNonNull(orderMessage, "orderMessage不能为空");
        
        String orderId = orderMessage.getOrderId();
        if (StringUtils.isBlank(orderId)) {
            throw new IllegalArgumentException("订单ID不能为空");
        }
        
        // 检查订单是否已存在
        if (orderStore.containsKey(orderId)) {
            log.warn("订单已存在: orderId={}", orderId);
            return false;
        }
        
        // 检查订单状态
        if (orderMessage.getStatus() != OrderStatus.PENDING) {
            throw new OrderException("ORDER_STATUS_ERROR", 
                    "创建订单时状态必须为PENDING", orderId);
        }
        
        // 检查版本号
        if (orderMessage.getVersion() != 1) {
            throw OrderException.versionConflict(orderId, orderMessage.getVersion(), 1);
        }
        
        // 存储订单
        orderStore.put(orderId, orderMessage);
        
        log.info("订单创建成功: orderId={}, userId={}, productId={}", 
                orderId, orderMessage.getUserId(), orderMessage.getProductId());
        
        return true;
    }

    /**
     * 更新订单状态
     * <p>
     * 更新条件：
     * 1. 订单必须存在
     * 2. 状态转换必须合法
     * 3. 版本号必须正确（乐观锁）
     * </p>
     *
     * @param orderId   订单ID，不能为空
     * @param newStatus 新状态，不能为null
     * @param version   消息版本号，不能为null
     * @return 更新成功返回true，否则返回false
     */
    @Override
    public boolean updateOrderStatus(String orderId, OrderStatus newStatus, Integer version) {
        if (StringUtils.isBlank(orderId)) {
            throw new IllegalArgumentException("订单ID不能为空");
        }
        Objects.requireNonNull(newStatus, "newStatus不能为空");
        Objects.requireNonNull(version, "version不能为空");
        
        // 查询订单
        OrderMessage existingOrder = orderStore.get(orderId);
        if (existingOrder == null) {
            throw OrderException.notFound(orderId);
        }
        
        // 检查状态转换是否合法
        OrderStatus currentStatus = existingOrder.getStatus();
        if (!currentStatus.canTransitionTo(newStatus)) {
            throw OrderException.statusTransitionError(orderId, 
                    currentStatus.getDesc(), newStatus.getDesc());
        }
        
        // 检查版本号（乐观锁）
        int expectedVersion = existingOrder.getVersion() + 1;
        if (version != expectedVersion) {
            throw OrderException.versionConflict(orderId, version, expectedVersion);
        }
        
        // 更新订单状态
        existingOrder.setStatus(newStatus);
        existingOrder.incrementVersion();
        
        log.info("订单状态更新成功: orderId={}, oldStatus={}, newStatus={}, version={}", 
                orderId, currentStatus, newStatus, existingOrder.getVersion());
        
        return true;
    }

    /**
     * 取消订单
     *
     * @param orderId 订单ID，不能为空
     * @param version 消息版本号，不能为null
     * @return 取消成功返回true，否则返回false
     */
    @Override
    public boolean cancelOrder(String orderId, Integer version) {
        if (StringUtils.isBlank(orderId)) {
            throw new IllegalArgumentException("订单ID不能为空");
        }
        Objects.requireNonNull(version, "version不能为空");
        
        // 查询订单
        OrderMessage existingOrder = orderStore.get(orderId);
        if (existingOrder == null) {
            throw OrderException.notFound(orderId);
        }
        
        // 检查是否可以取消
        OrderStatus currentStatus = existingOrder.getStatus();
        if (!currentStatus.canTransitionTo(OrderStatus.CANCELLED)) {
            throw OrderException.statusTransitionError(orderId, 
                    currentStatus.getDesc(), OrderStatus.CANCELLED.getDesc());
        }
        
        // 检查版本号
        int expectedVersion = existingOrder.getVersion() + 1;
        if (version != expectedVersion) {
            throw OrderException.versionConflict(orderId, version, expectedVersion);
        }
        
        // 更新订单状态
        existingOrder.setStatus(OrderStatus.CANCELLED);
        existingOrder.incrementVersion();
        
        log.info("订单取消成功: orderId={}, version={}", orderId, existingOrder.getVersion());
        
        return true;
    }

    /**
     * 查询订单
     *
     * @param orderId 订单ID，不能为空
     * @return 订单消息，如果不存在返回null
     */
    @Override
    public OrderMessage getOrder(String orderId) {
        if (StringUtils.isBlank(orderId)) {
            return null;
        }
        return orderStore.get(orderId);
    }

    /**
     * 检查订单是否存在
     *
     * @param orderId 订单ID，不能为空
     * @return 存在返回true，不存在返回false
     */
    @Override
    public boolean existsOrder(String orderId) {
        if (StringUtils.isBlank(orderId)) {
            return false;
        }
        return orderStore.containsKey(orderId);
    }

    /**
     * 获取订单数量（用于测试）
     *
     * @return 订单数量
     */
    public int getOrderCount() {
        return orderStore.size();
    }

    /**
     * 清空所有订单（仅用于测试）
     */
    public void clear() {
        orderStore.clear();
        idempotentManager.clear();
        log.debug("清空所有订单");
    }
}
