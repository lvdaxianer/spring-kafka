package com.ecommerce.kafka.model;

/**
 * 订单状态枚举
 * <p>
 * 定义电商订单的所有状态，状态流转顺序：
 * PENDING -> PAID -> SHIPPED -> DELIVERED -> COMPLETED
 * 任意状态可流转到 CANCELLED
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
public enum OrderStatus {

    /**
     * 待支付 - 订单已创建，等待用户支付
     */
    PENDING(1, "待支付"),

    /**
     * 已支付 - 用户完成支付，等待发货
     */
    PAID(2, "已支付"),

    /**
     * 已发货 - 商家已发货，等待收货
     */
    SHIPPED(3, "已发货"),

    /**
     * 已送达 - 商品已送达用户
     */
    DELIVERED(4, "已送达"),

    /**
     * 已完成 - 订单完成
     */
    COMPLETED(5, "已完成"),

    /**
     * 已取消 - 订单已取消
     */
    CANCELLED(99, "已取消");

    private final int code;
    private final String desc;

    OrderStatus(int code, String desc) {
        this.code = code;
        this.desc = desc;
    }

    public int getCode() {
        return code;
    }

    public String getDesc() {
        return desc;
    }

    /**
     * 根据状态码获取订单状态
     *
     * @param code 状态码，不能为null
     * @return 对应的订单状态，如果不存在则返回null
     */
    public static OrderStatus fromCode(int code) {
        for (OrderStatus status : values()) {
            if (status.code == code) {
                return status;
            }
        }
        return null;
    }

    /**
     * 判断是否可以转换到目标状态
     * <p>
     * 状态转换规则：
     * - PENDING 可转换到 PAID 或 CANCELLED
     * - PAID 可转换到 SHIPPED 或 CANCELLED
     * - SHIPPED 可转换到 DELIVERED
     * - DELIVERED 可转换到 COMPLETED
     * - CANCELLED 和 COMPLETED 为终态，不可转换
     * </p>
     *
     * @param targetStatus 目标状态，不能为null
     * @return true表示可以转换，false表示不能转换
     */
    public boolean canTransitionTo(OrderStatus targetStatus) {
        if (targetStatus == null) {
            return false;
        }
        
        if (this == CANCELLED || this == COMPLETED) {
            return false;
        }

        if (targetStatus == CANCELLED) {
            return this == PENDING || this == PAID;
        }

        return switch (this) {
            case PENDING -> targetStatus == PAID;
            case PAID -> targetStatus == SHIPPED;
            case SHIPPED -> targetStatus == DELIVERED;
            case DELIVERED -> targetStatus == COMPLETED;
            default -> false;
        };
    }
}
