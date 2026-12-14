package com.dynamic.sharding.starter.adapter;

import com.dynamic.sharding.core.spi.PhysicalDataSourceProvider;
import com.dynamic.sharding.core.spi.ShardingMetadataRefresher;
import lombok.extern.slf4j.Slf4j;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.apache.shardingsphere.infra.metadata.database.ShardingSphereDatabase;
import org.apache.shardingsphere.infra.metadata.database.resource.unit.StorageUnit;
import org.apache.shardingsphere.infra.metadata.database.schema.model.ShardingSphereTable;
import org.apache.shardingsphere.infra.rule.attribute.datanode.MutableDataNodeRuleAttribute;
import org.apache.shardingsphere.mode.manager.ContextManager;

import javax.sql.DataSource;
import java.lang.reflect.Field;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;

/**
 * ShardingSphere 5.x 零代码桥接适配器：
 * <ul>
 *     <li>自动从 {@link ShardingSphereDataSource} 解包底层物理连接池供 DDL / 元数据短事务复用；</li>
 *     <li>动态建表后自动向 {@link MutableDataNodeRuleAttribute} 注册新物理节点，
 *     并从逻辑表内存克隆 {@link ShardingSphereTable} 元数据实现毫秒级热刷新（失败时自动降级 reloadTable）。</li>
 * </ul>
 */
@Slf4j
public class ShardingSphereBridgeSupport implements PhysicalDataSourceProvider, ShardingMetadataRefresher {

    private final DataSource primaryDataSource;
    private volatile DataSource cachedPhysicalDataSource;

    public ShardingSphereBridgeSupport(DataSource primaryDataSource) {
        this.primaryDataSource = primaryDataSource;
    }

    @Override
    public DataSource getPhysicalDataSource() {
        if (cachedPhysicalDataSource != null) {
            return cachedPhysicalDataSource;
        }
        synchronized (this) {
            if (cachedPhysicalDataSource != null) {
                return cachedPhysicalDataSource;
            }
            if (!(primaryDataSource instanceof ShardingSphereDataSource ssds)) {
                cachedPhysicalDataSource = primaryDataSource;
                return cachedPhysicalDataSource;
            }
            ContextManager cm = extractContextManager(ssds);
            for (ShardingSphereDatabase db : cm.getMetaDataContexts().getMetaData().getAllDatabases()) {
                Map<String, StorageUnit> units = db.getResourceMetaData().getStorageUnits();
                if (units != null && !units.isEmpty()) {
                    StorageUnit firstUnit = units.values().iterator().next();
                    cachedPhysicalDataSource = firstUnit.getDataSource();
                    log.info("[DynamicSharding-SS] 自动解包 ShardingSphere 底层物理数据源成功 (db={}, unit={})",
                            db.getName(), firstUnit.getStorageNode().getName());
                    return cachedPhysicalDataSource;
                }
            }
            throw new IllegalStateException("未能从 ShardingSphereDataSource 中找到任何底层物理 StorageUnit");
        }
    }

    @Override
    public void registerAndReloadTable(String logicTableName, String physicalTableName) {
        if (!(primaryDataSource instanceof ShardingSphereDataSource ssds)) {
            return;
        }
        long start = System.currentTimeMillis();
        ContextManager cm = extractContextManager(ssds);
        Collection<ShardingSphereDatabase> databases = cm.getMetaDataContexts().getMetaData().getAllDatabases();
        for (ShardingSphereDatabase db : databases) {
            Map<String, StorageUnit> units = db.getResourceMetaData().getStorageUnits();
            if (units == null || units.isEmpty()) {
                continue;
            }
            String dataSourceName = units.keySet().iterator().next();
            for (var schema : db.getAllSchemas()) {
                String schemaName = schema.getName();
                Optional<MutableDataNodeRuleAttribute> mutableAttr = db.getRuleMetaData().findSingleRule(
                                org.apache.shardingsphere.single.rule.SingleRule.class)
                        .flatMap(r -> r.getAttributes().findAttribute(MutableDataNodeRuleAttribute.class));
                mutableAttr.ifPresent(attr -> attr.put(dataSourceName, schemaName, physicalTableName));

                ShardingSphereTable template = schema.getTable(logicTableName);
                if (template == null) {
                    template = schema.getTable(logicTableName.toLowerCase());
                }
                if (template != null) {
                    ShardingSphereTable cloned = new ShardingSphereTable(
                            physicalTableName,
                            template.getAllColumns(),
                            template.getAllIndexes(),
                            template.getAllConstraints(),
                            template.getType());
                    schema.putTable(cloned);
                    log.info("[DynamicSharding-SS] 毫秒级热刷新 ShardingSphere 元数据成功: {} -> {} ({}ms)",
                            logicTableName, physicalTableName, System.currentTimeMillis() - start);
                } else {
                    cm.reloadTable(db, schemaName, dataSourceName, physicalTableName);
                    log.info("[DynamicSharding-SS] 通过 reloadTable 刷新 ShardingSphere 元数据完成: {} ({}ms)",
                            physicalTableName, System.currentTimeMillis() - start);
                }
            }
        }
    }

    private ContextManager extractContextManager(ShardingSphereDataSource ssds) {
        try {
            Field field = ShardingSphereDataSource.class.getDeclaredField("contextManager");
            field.setAccessible(true);
            return (ContextManager) field.get(ssds);
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException("反射提取 ShardingSphereDataSource.contextManager 失败", ex);
        }
    }
}
