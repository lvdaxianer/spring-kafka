package com.ecommerce.kafka.util;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Objects;
import java.util.TimeZone;

/**
 * JSON工具类
 * <p>
 * 基于Jackson封装的JSON序列化/反序列化工具类，提供：
 * 1. 对象转JSON字符串
 * 2. JSON字符串转对象
 * 3. JSON字符串转集合/Map
 * </p>
 * <p>
 * 使用Jackson而非手动拼接JSON的原因：
 * 1. Jackson是Spring Boot默认的JSON库，与Spring生态无缝集成
 * 2. 性能优秀，功能完善
 * 3. 支持复杂类型转换和泛型
 * 4. 支持Java 8日期时间API
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
public final class JsonUtils {

    private static final Logger log = LoggerFactory.getLogger(JsonUtils.class);

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    static {
        // 注册Java 8日期时间模块
        OBJECT_MAPPER.registerModule(new JavaTimeModule());
        // 禁用将日期写为时间戳
        OBJECT_MAPPER.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        // 忽略未知属性
        OBJECT_MAPPER.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        // 设置日期格式
        OBJECT_MAPPER.setDateFormat(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss"));
        // 设置时区
        OBJECT_MAPPER.setTimeZone(TimeZone.getTimeZone("Asia/Shanghai"));
    }

    private JsonUtils() {
    }

    /**
     * 对象转JSON字符串
     *
     * @param obj 待转换对象，可以为null
     * @return JSON字符串，如果obj为null则返回null
     */
    public static String toJson(Object obj) {
        if (obj == null) {
            return null;
        }
        try {
            return OBJECT_MAPPER.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            log.error("对象转JSON失败: {}", e.getMessage(), e);
            return null;
        }
    }

    /**
     * 对象转格式化的JSON字符串（带缩进）
     *
     * @param obj 待转换对象，可以为null
     * @return 格式化的JSON字符串，如果obj为null则返回null
     */
    public static String toPrettyJson(Object obj) {
        if (obj == null) {
            return null;
        }
        try {
            return OBJECT_MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            log.error("对象转格式化JSON失败: {}", e.getMessage(), e);
            return null;
        }
    }

    /**
     * JSON字符串转对象
     *
     * @param json  JSON字符串，不能为空
     * @param clazz 目标类型Class，不能为null
     * @param <T>   目标类型
     * @return 转换后的对象，如果json为空则返回null
     */
    public static <T> T fromJson(String json, Class<T> clazz) {
        if (StringUtils.isBlank(json) || clazz == null) {
            return null;
        }
        try {
            return OBJECT_MAPPER.readValue(json, clazz);
        } catch (IOException e) {
            log.error("JSON转对象失败: json={}, clazz={}, error={}", json, clazz.getName(), e.getMessage(), e);
            return null;
        }
    }

    /**
     * JSON字符串转复杂类型对象（如泛型集合）
     * <p>
     * 使用示例：
     * <pre>
     * List<User> users = JsonUtils.fromJson(json, new TypeReference<List<User>>() {});
     * Map<String, User> map = JsonUtils.fromJson(json, new TypeReference<Map<String, User>>() {});
     * </pre>
     * </p>
     *
     * @param json          JSON字符串，不能为空
     * @param typeReference 类型引用，不能为null
     * @param <T>           目标类型
     * @return 转换后的对象，如果json为空则返回null
     */
    public static <T> T fromJson(String json, TypeReference<T> typeReference) {
        if (StringUtils.isBlank(json) || typeReference == null) {
            return null;
        }
        try {
            return OBJECT_MAPPER.readValue(json, typeReference);
        } catch (IOException e) {
            log.error("JSON转复杂类型对象失败: json={}, error={}", json, e.getMessage(), e);
            return null;
        }
    }

    /**
     * 对象深拷贝
     * <p>
     * 通过JSON序列化/反序列化实现对象深拷贝
     * </p>
     *
     * @param obj   源对象，可以为null
     * @param clazz 目标类型Class，不能为null
     * @param <T>   目标类型
     * @return 深拷贝后的对象，如果obj为null则返回null
     */
    public static <T> T deepCopy(Object obj, Class<T> clazz) {
        if (obj == null || clazz == null) {
            return null;
        }
        return fromJson(toJson(obj), clazz);
    }

    /**
     * 判断字符串是否为有效的JSON格式
     *
     * @param json 待判断的字符串，可以为null
     * @return true表示是有效的JSON格式，false表示不是
     */
    public static boolean isValidJson(String json) {
        if (StringUtils.isBlank(json)) {
            return false;
        }
        try {
            OBJECT_MAPPER.readTree(json);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * 获取ObjectMapper实例
     * <p>
     * 提供直接访问ObjectMapper的能力，便于特殊场景使用
     * </p>
     *
     * @return ObjectMapper实例，永不为null
     */
    public static ObjectMapper getObjectMapper() {
        return OBJECT_MAPPER;
    }

    /**
     * 生成消息唯一ID
     * <p>
     * 格式：{orderId}_{version}_{timestamp}
     * </p>
     *
     * @param orderId 订单ID，不能为空
     * @param version 版本号，不能为null
     * @return 消息唯一ID
     */
    public static String generateMessageId(String orderId, Integer version) {
        Objects.requireNonNull(orderId, "orderId不能为空");
        Objects.requireNonNull(version, "version不能为空");
        return orderId + "_" + version + "_" + System.currentTimeMillis();
    }
}
