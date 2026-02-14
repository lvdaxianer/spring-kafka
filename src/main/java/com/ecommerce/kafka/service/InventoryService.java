package com.ecommerce.kafka.service;

import com.ecommerce.kafka.model.InventoryMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 库存服务
 * 实现面试题2：库存扣减场景
 * 使用乐观锁保证库存不超卖
 *
 * @author lvdaxianer
 * @date 2024-01-15
 */
@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final Map<String, InventoryData> inventoryStore = new ConcurrentHashMap<>();

    /**
     * 库存数据
     */
    static class InventoryData {
        private Integer stock;
        private Long version;

        public InventoryData(Integer stock, Long version) {
            this.stock = stock;
            this.version = version;
        }

        public Integer getStock() {
            return stock;
        }

        public void setStock(Integer stock) {
            this.stock = stock;
        }

        public Long getVersion() {
            return version;
        }

        public void setVersion(Long version) {
            this.version = version;
        }
    }

    /**
     * 扣减库存
     * 使用乐观锁保证库存不超卖
     *
     * @param productId  商品ID
     * @param quantity   扣减数量
     * @param orderId    订单ID
     * @param version    消息版本号
     * @return 扣减结果
     */
    public boolean deductInventory(String productId, Integer quantity, 
            String orderId, Long version) {
        
        log.info("开始扣减库存: productId={}, quantity={}, orderId={}, version={}", 
                productId, quantity, orderId, version);

        InventoryData current = inventoryStore.get(productId);
        
        if (current == null) {
            log.error("商品不存在: productId={}", productId);
            return false;
        }

        // 乐观锁检查版本
        if (version != null && !version.equals(current.getVersion())) {
            log.warn("版本不匹配，库存扣减失败: productId={}, expectedVersion={}, actualVersion={}", 
                    productId, version, current.getVersion());
            return false;
        }

        // 检查库存是否充足
        if (current.getStock() < quantity) {
            log.error("库存不足: productId={}, currentStock={}, required={}", 
                    productId, current.getStock(), quantity);
            return false;
        }

        // 扣减库存
        int newStock = current.getStock() - quantity;
        Long newVersion = current.getVersion() + 1;
        
        inventoryStore.put(productId, new InventoryData(newStock, newVersion));
        
        log.info("库存扣减成功: productId={}, newStock={}, newVersion={}", 
                productId, newStock, newVersion);
        
        return true;
    }

    /**
     * 回滚库存
     *
     * @param productId  商品ID
     * @param quantity   回滚数量
     * @param orderId    订单ID
     * @return 回滚结果
     */
    public boolean rollbackInventory(String productId, Integer quantity, String orderId) {
        
        log.info("回滚库存: productId={}, quantity={}, orderId={}", 
                productId, quantity, orderId);

        InventoryData current = inventoryStore.get(productId);
        
        if (current == null) {
            log.error("商品不存在: productId={}", productId);
            return false;
        }

        // 回滚库存
        int newStock = current.getStock() + quantity;
        Long newVersion = current.getVersion() + 1;
        
        inventoryStore.put(productId, new InventoryData(newStock, newVersion));
        
        log.info("库存回滚成功: productId={}, newStock={}", productId, newStock);
        
        return true;
    }

    /**
     * 锁定库存
     *
     * @param productId  商品ID
     * @param quantity   锁定数量
     * @param orderId    订单ID
     * @return 锁定结果
     */
    public boolean lockInventory(String productId, Integer quantity, String orderId) {
        log.info("锁定库存: productId={}, quantity={}, orderId={}", 
                productId, quantity, orderId);
        return deductInventory(productId, quantity, orderId, null);
    }

    /**
     * 解锁库存
     *
     * @param productId  商品ID
     * @param quantity   解锁数量
     * @param orderId    订单ID
     * @return 解锁结果
     */
    public boolean unlockInventory(String productId, Integer quantity, String orderId) {
        log.info("解锁库存: productId={}, quantity={}, orderId={}", 
                productId, quantity, orderId);
        return rollbackInventory(productId, quantity, orderId);
    }

    /**
     * 初始化商品库存
     */
    public void initInventory(String productId, Integer stock) {
        inventoryStore.put(productId, new InventoryData(stock, 0L));
    }

    /**
     * 获取库存
     */
    public Integer getStock(String productId) {
        InventoryData data = inventoryStore.get(productId);
        return data != null ? data.getStock() : 0;
    }
}
