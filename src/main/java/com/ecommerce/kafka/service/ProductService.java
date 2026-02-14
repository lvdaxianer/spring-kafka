package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.ProductMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * 商品服务
 * 实现面试题10：商品上架场景
 * 使用Kafka同步商品数据到搜索、推荐等系统
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class ProductService {

    private static final Logger log = LoggerFactory.getLogger(ProductService.class);

    private final Map<String, ProductData> productStore = new ConcurrentHashMap<>();

    /**
     * 商品数据
     */
    static class ProductData {
        private String productId;
        private String productName;
        private String categoryId;
        private BigDecimal price;
        private Integer stock;
        private String status;
        private List<String> tags;
        private LocalDateTime createTime;
        private LocalDateTime updateTime;
        private Long version;

        public ProductData(String productId, String productName, String categoryId,
                BigDecimal price, Integer stock, String status, List<String> tags,
                LocalDateTime createTime, LocalDateTime updateTime, Long version) {
            this.productId = productId;
            this.productName = productName;
            this.categoryId = categoryId;
            this.price = price;
            this.stock = stock;
            this.status = status;
            this.tags = tags;
            this.createTime = createTime;
            this.updateTime = updateTime;
            this.version = version;
        }

        public String getProductId() {
            return productId;
        }

        public String getProductName() {
            return productName;
        }

        public String getCategoryId() {
            return categoryId;
        }

        public BigDecimal getPrice() {
            return price;
        }

        public Integer getStock() {
            return stock;
        }

        public void setStock(Integer stock) {
            this.stock = stock;
        }

        public String getStatus() {
            return status;
        }

        public void setStatus(String status) {
            this.status = status;
        }

        public List<String> getTags() {
            return tags;
        }

        public LocalDateTime getCreateTime() {
            return createTime;
        }

        public LocalDateTime getUpdateTime() {
            return updateTime;
        }

        public void setUpdateTime(LocalDateTime updateTime) {
            this.updateTime = updateTime;
        }

        public Long getVersion() {
            return version;
        }

        public void setVersion(Long version) {
            this.version = version;
        }
    }

    /**
     * 处理商品消息
     * 上架/下架/更新商品
     *
     * @param productMessage 商品消息
     * @return 处理结果
     */
    public boolean processProductMessage(ProductMessage productMessage) {
        
        String productId = productMessage.getProductId();
        String status = productMessage.getStatus();
        
        log.info("处理商品消息: productId={}, status={}", productId, status);

        switch (status) {
            case ProductMessage.STATUS_ONLINE:
                return createOrUpdateProduct(productMessage);
            case ProductMessage.STATUS_OFFLINE:
                return offlineProduct(productId);
            case ProductMessage.STATUS_DELETED:
                return deleteProduct(productId);
            default:
                log.error("未知的商品状态: status={}", status);
                return false;
        }
    }

    /**
     * 创建或更新商品
     */
    private boolean createOrUpdateProduct(ProductMessage productMessage) {
        
        String productId = productMessage.getProductId();
        ProductData existing = productStore.get(productId);
        
        // 版本检查，防止更新丢失
        if (existing != null && productMessage.getVersion() != null) {
            if (productMessage.getVersion() <= existing.getVersion()) {
                log.warn("商品版本过低，跳过更新: productId={}, messageVersion={}, storedVersion={}",
                        productId, productMessage.getVersion(), existing.getVersion());
                return true;
            }
        }

        ProductData product = new ProductData(
                productId,
                productMessage.getProductName(),
                productMessage.getCategoryId(),
                productMessage.getPrice(),
                productMessage.getStock(),
                productMessage.getStatus(),
                productMessage.getTags(),
                existing != null ? existing.getCreateTime() : LocalDateTime.now(),
                LocalDateTime.now(),
                productMessage.getVersion()
        );
        
        productStore.put(productId, product);
        
        log.info("商品创建/更新成功: productId={}, status={}", 
                productId, productMessage.getStatus());
        
        return true;
    }

    /**
     * 下架商品
     */
    private boolean offlineProduct(String productId) {
        
        ProductData product = productStore.get(productId);
        
        if (product == null) {
            log.error("商品不存在: productId={}", productId);
            return false;
        }

        product.setStatus(ProductMessage.STATUS_OFFLINE);
        product.setUpdateTime(LocalDateTime.now());
        
        productStore.put(productId, product);
        
        log.info("商品下架成功: productId={}", productId);
        
        return true;
    }

    /**
     * 删除商品
     */
    private boolean deleteProduct(String productId) {
        
        ProductData removed = productStore.remove(productId);
        
        if (removed == null) {
            log.error("商品不存在: productId={}", productId);
            return false;
        }
        
        log.info("商品删除成功: productId={}", productId);
        
        return true;
    }

    /**
     * 获取商品列表
     */
    public List<ProductData> getProductsByCategory(String categoryId) {
        return productStore.values().stream()
                .filter(p -> categoryId.equals(p.getCategoryId()))
                .filter(p -> ProductMessage.STATUS_ONLINE.equals(p.getStatus()))
                .collect(Collectors.toList());
    }

    /**
     * 搜索商品
     */
    public List<ProductData> searchProducts(String keyword) {
        return productStore.values().stream()
                .filter(p -> p.getProductName().contains(keyword))
                .filter(p -> ProductMessage.STATUS_ONLINE.equals(p.getStatus()))
                .collect(Collectors.toList());
    }

    /**
     * 更新库存
     */
    public boolean updateStock(String productId, Integer stock) {
        
        ProductData product = productStore.get(productId);
        
        if (product == null) {
            log.error("商品不存在: productId={}", productId);
            return false;
        }

        product.setStock(stock);
        product.setUpdateTime(LocalDateTime.now());
        
        log.info("库存更新成功: productId={}, stock={}", productId, stock);
        
        return true;
    }
}
