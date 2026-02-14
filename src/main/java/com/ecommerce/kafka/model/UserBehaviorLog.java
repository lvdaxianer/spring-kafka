package com.ecommerce.kafka.model;

import java.time.LocalDateTime;
import java.util.Map;

/**
 * 用户行为日志模型
 * 用于用户行为分析场景
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
public class UserBehaviorLog {

    private String messageId;
    private String userId;
    private String sessionId;
    private String eventType;
    private String pageUrl;
    private String elementId;
    private String action;
    private Map<String, Object> properties;
    private String deviceId;
    private String ipAddress;
    private String userAgent;
    private LocalDateTime eventTime;
    private Long version;

    public static final String EVENT_VIEW = "VIEW";
    public static final String EVENT_CLICK = "CLICK";
    public static final String EVENT_ADD_CART = "ADD_CART";
    public static final String EVENT_PURCHASE = "PURCHASE";
    public static final String EVENT_SEARCH = "SEARCH";
    public static final String EVENT_LOGIN = "LOGIN";
    public static final String EVENT_LOGOUT = "LOGOUT";

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getSessionId() {
        return sessionId;
    }

    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getPageUrl() {
        return pageUrl;
    }

    public void setPageUrl(String pageUrl) {
        this.pageUrl = pageUrl;
    }

    public String getElementId() {
        return elementId;
    }

    public void setElementId(String elementId) {
        this.elementId = elementId;
    }

    public String getAction() {
        return action;
    }

    public void setAction(String action) {
        this.action = action;
    }

    public Map<String, Object> getProperties() {
        return properties;
    }

    public void setProperties(Map<String, Object> properties) {
        this.properties = properties;
    }

    public String getDeviceId() {
        return deviceId;
    }

    public void setDeviceId(String deviceId) {
        this.deviceId = deviceId;
    }

    public String getIpAddress() {
        return ipAddress;
    }

    public void setIpAddress(String ipAddress) {
        this.ipAddress = ipAddress;
    }

    public String getUserAgent() {
        return userAgent;
    }

    public void setUserAgent(String userAgent) {
        this.userAgent = userAgent;
    }

    public LocalDateTime getEventTime() {
        return eventTime;
    }

    public void setEventTime(LocalDateTime eventTime) {
        this.eventTime = eventTime;
    }

    public Long getVersion() {
        return version;
    }

    public void setVersion(Long version) {
        this.version = version;
    }
}
