package com.ecommerce.kafka.exception;

/**
 * 订单业务异常
 * <p>
 * 用于订单处理过程中的业务异常，包括：
 * 1. 订单状态转换异常
 * 2. 订单不存在异常
 * 3. 订单版本冲突异常
 * 4. 重复消息异常
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
public class OrderException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * 异常错误码
     */
    private final String errorCode;

    /**
     * 订单ID
     */
    private final String orderId;

    public OrderException(String message) {
        super(message);
        this.errorCode = "ORDER_ERROR";
        this.orderId = null;
    }

    public OrderException(String errorCode, String message) {
        super(message);
        this.errorCode = errorCode;
        this.orderId = null;
    }

    public OrderException(String errorCode, String message, String orderId) {
        super(message);
        this.errorCode = errorCode;
        this.orderId = orderId;
    }

    public OrderException(String errorCode, String message, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
        this.orderId = null;
    }

    public OrderException(String errorCode, String message, String orderId, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
        this.orderId = orderId;
    }

    public String getErrorCode() {
        return errorCode;
    }

    public String getOrderId() {
        return orderId;
    }

    /**
     * 创建订单状态转换异常
     *
     * @param orderId      订单ID
     * @param currentStatus 当前状态
     * @param targetStatus  目标状态
     * @return 订单状态转换异常
     */
    public static OrderException statusTransitionError(String orderId, String currentStatus, String targetStatus) {
        return new OrderException(
                "ORDER_STATUS_ERROR",
                String.format("订单[%s]状态转换失败：从%s转换到%s不被允许", orderId, currentStatus, targetStatus),
                orderId
        );
    }

    /**
     * 创建订单不存在异常
     *
     * @param orderId 订单ID
     * @return 订单不存在异常
     */
    public static OrderException notFound(String orderId) {
        return new OrderException(
                "ORDER_NOT_FOUND",
                String.format("订单[%s]不存在", orderId),
                orderId
        );
    }

    /**
     * 创建订单版本冲突异常
     *
     * @param orderId      订单ID
     * @param currentVersion 当前版本
     * @param expectedVersion 期望版本
     * @return 订单版本冲突异常
     */
    public static OrderException versionConflict(String orderId, int currentVersion, int expectedVersion) {
        return new OrderException(
                "ORDER_VERSION_CONFLICT",
                String.format("订单[%s]版本冲突：当前版本%d，期望版本%d", orderId, currentVersion, expectedVersion),
                orderId
        );
    }

    /**
     * 创建重复消息异常
     *
     * @param messageId 消息ID
     * @return 重复消息异常
     */
    public static OrderException duplicateMessage(String messageId) {
        return new OrderException(
                "DUPLICATE_MESSAGE",
                String.format("消息[%s]重复，已处理过", messageId)
        );
    }
}
