package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.OrderMessage;
import com.ecommerce.kafka.model.OrderStatus;

/**
 * 订单服务接口
 * <p>
 * 定义订单相关的业务操作，包括：
 * 1. 创建订单
 * 2. 更新订单状态
 * 3. 取消订单
 * 4. 查询订单
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
public interface OrderService {

    /**
     * 创建订单
     *
     * @param orderMessage 订单消息，不能为null
     * @return 创建成功返回true，否则返回false
     */
    boolean createOrder(OrderMessage orderMessage);

    /**
     * 更新订单状态
     *
     * @param orderId   订单ID，不能为空
     * @param newStatus 新状态，不能为null
     * @param version   消息版本号，用于乐观锁校验，不能为null
     * @return 更新成功返回true，否则返回false
     */
    boolean updateOrderStatus(String orderId, OrderStatus newStatus, Integer version);

    /**
     * 取消订单
     *
     * @param orderId 订单ID，不能为空
     * @param version 消息版本号，用于乐观锁校验，不能为null
     * @return 取消成功返回true，否则返回false
     */
    boolean cancelOrder(String orderId, Integer version);

    /**
     * 查询订单
     *
     * @param orderId 订单ID，不能为空
     * @return 订单消息，如果不存在返回null
     */
    OrderMessage getOrder(String orderId);

    /**
     * 检查订单是否存在
     *
     * @param orderId 订单ID，不能为空
     * @return 存在返回true，不存在返回false
     */
    boolean existsOrder(String orderId);
}
