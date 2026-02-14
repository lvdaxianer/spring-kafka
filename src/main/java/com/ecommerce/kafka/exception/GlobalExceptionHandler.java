package com.ecommerce.kafka.exception;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

/**
 * 全局异常处理器
 * <p>
 * 统一处理应用中抛出的各种异常，返回标准格式的错误响应。
 * 处理的异常类型：
 * 1. OrderException: 订单业务异常
 * 2. IllegalArgumentException: 参数校验异常
 * 3. Exception: 其他未知异常
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    /**
     * 处理订单业务异常
     *
     * @param ex 订单异常，不能为null
     * @return 错误响应，包含错误码、错误消息、时间戳等信息
     */
    @ExceptionHandler(OrderException.class)
    public ResponseEntity<Map<String, Object>> handleOrderException(OrderException ex) {
        log.error("订单业务异常: errorCode={}, orderId={}, message={}", 
                ex.getErrorCode(), ex.getOrderId(), ex.getMessage(), ex);
        
        Map<String, Object> body = new HashMap<>(8);
        body.put("success", false);
        body.put("errorCode", ex.getErrorCode());
        body.put("errorMessage", ex.getMessage());
        body.put("orderId", ex.getOrderId());
        body.put("timestamp", LocalDateTime.now());
        
        HttpStatus status = determineHttpStatus(ex.getErrorCode());
        return new ResponseEntity<>(body, status);
    }

    /**
     * 处理参数校验异常
     *
     * @param ex 参数异常，不能为null
     * @return 错误响应
     */
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> handleIllegalArgumentException(IllegalArgumentException ex) {
        log.error("参数校验异常: message={}", ex.getMessage(), ex);
        
        Map<String, Object> body = new HashMap<>(8);
        body.put("success", false);
        body.put("errorCode", "INVALID_PARAMETER");
        body.put("errorMessage", ex.getMessage());
        body.put("timestamp", LocalDateTime.now());
        
        return new ResponseEntity<>(body, HttpStatus.BAD_REQUEST);
    }

    /**
     * 处理其他未知异常
     *
     * @param ex 异常，不能为null
     * @return 错误响应
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, Object>> handleException(Exception ex) {
        log.error("系统异常: message={}", ex.getMessage(), ex);
        
        Map<String, Object> body = new HashMap<>(8);
        body.put("success", false);
        body.put("errorCode", "SYSTEM_ERROR");
        body.put("errorMessage", "系统异常，请稍后重试");
        body.put("timestamp", LocalDateTime.now());
        
        return new ResponseEntity<>(body, HttpStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * 根据错误码确定HTTP状态码
     *
     * @param errorCode 错误码，不能为null
     * @return HTTP状态码
     */
    private HttpStatus determineHttpStatus(String errorCode) {
        // 根据错误码判断是客户端错误还是服务端错误
        if (errorCode == null) {
            return HttpStatus.INTERNAL_SERVER_ERROR;
        }
        
        // ORDER_NOT_FOUND、DUPLICATE_MESSAGE、ORDER_VERSION_CONFLICT、ORDER_STATUS_ERROR 属于客户端错误
        if ("ORDER_NOT_FOUND".equals(errorCode) || "DUPLICATE_MESSAGE".equals(errorCode)
                || "ORDER_VERSION_CONFLICT".equals(errorCode) || "ORDER_STATUS_ERROR".equals(errorCode)) {
            return HttpStatus.BAD_REQUEST;
        }
        
        // 其他错误码属于服务端错误
        return HttpStatus.INTERNAL_SERVER_ERROR;
    }
}
