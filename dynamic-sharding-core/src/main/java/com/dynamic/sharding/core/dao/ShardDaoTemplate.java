package com.dynamic.sharding.core.dao;

import com.dynamic.sharding.core.context.ShardRouteContext;
import com.dynamic.sharding.core.model.ShardKey;
import com.dynamic.sharding.core.service.ShardDataWriter;
import com.dynamic.sharding.core.service.ShardRouteService;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * 基于 DAO/DO 反射的通用动态分表执行器（自动解析表名与单/多列分表键，零手写表名字符串与键提取代码）。
 *
 * <p>精准补齐“SQL 隐式提取”无法覆盖的 3 大高频场景：</p>
 * <ul>
 *     <li>混合多对象批量写入（{@link #saveBatch}）：自动从 DO 提取分表键分组、确保路由、触水位扩容与行数记账；</li>
 *     <li>按主键批量更新（{@link #updateBatchById}）：即便 SQL 只有 {@code WHERE ID = ?}，仍自动从内存 DO 提取分表键分组路由；</li>
 *     <li>跨多物理表聚合查询与安全删除（{@link #queryByKeys}、{@link #queryByKeyPrefix}、{@link #deleteByKeys}）。</li>
 * </ul>
 */
public class ShardDaoTemplate {

    private final ShardEntityMetadataResolver metadataResolver;
    private final ShardRouteService routeService;
    private final ShardDataWriter dataWriter;

    public ShardDaoTemplate(ShardEntityMetadataResolver metadataResolver,
                            ShardRouteService routeService,
                            ShardDataWriter dataWriter) {
        this.metadataResolver = metadataResolver;
        this.routeService = routeService;
        this.dataWriter = dataWriter;
    }

    /**
     * 批量保存实体列表：自动反射解析实体表名与单/多列分表键，按对象分组分配路由并写入。
     */
    public <D, T> void saveBatch(D dao, List<T> entities, BiConsumer<D, List<T>> batchSaver) {
        if (entities == null || entities.isEmpty()) {
            return;
        }
        ShardEntityMetadata meta = metadataResolver.resolveByEntityClass(entities.get(0).getClass());
        dataWriter.writeGrouped(meta.getLogicTableName(), entities, meta::extractKey,
                group -> batchSaver.accept(dao, group));
    }

    /**
     * 按主键批量更新（例如 MyBatis-Plus {@code updateBatchById}）：
     * 从内存实体 DO 自动提取分表键并按目标物理分表分组，逐表执行更新。
     */
    public <D, T> void updateBatchById(D dao, List<T> entities, BiConsumer<D, List<T>> batchUpdater) {
        if (entities == null || entities.isEmpty()) {
            return;
        }
        if (!routeService.isEnabled()) {
            batchUpdater.accept(dao, entities);
            return;
        }
        ShardEntityMetadata meta = metadataResolver.resolveByEntityClass(entities.get(0).getClass());
        String logicTable = meta.getLogicTableName();

        Map<String, List<T>> byTable = new LinkedHashMap<>();
        for (T entity : entities) {
            ShardKey key = meta.extractKey(entity);
            String physicalTable = routeService.findExistingTable(logicTable, key)
                    .orElseThrow(() -> new IllegalStateException(
                            "updateBatchById 失败：对象 " + logicTable + "[" + key + "] 不存在路由记录"));
            byTable.computeIfAbsent(physicalTable, k -> new ArrayList<>()).add(entity);
        }

        for (Map.Entry<String, List<T>> entry : byTable.entrySet()) {
            try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(logicTable, entry.getKey())) {
                batchUpdater.accept(dao, entry.getValue());
            }
        }
    }

    /**
     * 单实体写入或更新（如 {@code insertOrUpdate}）：自动从实体提取分表键并确保路由就绪。
     */
    public <D, T> void insertOrUpdate(D dao, T entity, BiConsumer<D, T> upsertAction) {
        if (entity == null) {
            return;
        }
        if (!routeService.isEnabled()) {
            upsertAction.accept(dao, entity);
            return;
        }
        ShardEntityMetadata meta = metadataResolver.resolveByEntityClass(entity.getClass());
        ShardKey key = meta.extractKey(entity);
        String physicalTable = routeService.resolveOrCreateTable(meta.getLogicTableName(), key, 1L);
        try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(meta.getLogicTableName(), physicalTable)) {
            upsertAction.accept(dao, entity);
        }
    }

    /**
     * 单对象查询：自动通过 DAO 反射拿到逻辑表名并路由查询（路由不存在时直接返回空列表）。
     */
    public <D, R> List<R> queryByKey(D dao, ShardKey key, Function<D, List<R>> queryFn) {
        ShardEntityMetadata meta = metadataResolver.resolveByDao(dao);
        return routeService.queryListWithExistingRoute(meta.getLogicTableName(), key, () -> queryFn.apply(dao));
    }

    /**
     * 多对象跨物理表聚合查询：自动按物理分表分组，逐表查询并合并结果列表。
     */
    public <D, R> List<R> queryByKeys(D dao, Collection<ShardKey> keys,
                                      BiFunction<D, List<ShardKey>, List<R>> queryFn) {
        if (keys == null || keys.isEmpty()) {
            return Collections.emptyList();
        }
        ShardEntityMetadata meta = metadataResolver.resolveByDao(dao);
        String logicTable = meta.getLogicTableName();
        if (!routeService.isEnabled()) {
            return queryFn.apply(dao, new ArrayList<>(keys));
        }

        Map<String, List<ShardKey>> grouped = routeService.groupExistingKeysByTable(logicTable, keys);
        if (grouped.isEmpty()) {
            return Collections.emptyList();
        }
        List<R> merged = new ArrayList<>();
        for (Map.Entry<String, List<ShardKey>> entry : grouped.entrySet()) {
            try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(logicTable, entry.getKey())) {
                List<R> part = queryFn.apply(dao, entry.getValue());
                if (part != null && !part.isEmpty()) {
                    merged.addAll(part);
                }
            }
        }
        return merged;
    }

    /**
     * 多列联合分表键的前缀范围聚合查询（例如 3 列分表键只传前 2 列）：
     * 自动反查命中的物理分表集合，逐表执行并合并结果，避免全库扫描。
     */
    public <D, R> List<R> queryByKeyPrefix(D dao, List<?> prefixValues, Function<D, List<R>> queryFn) {
        ShardEntityMetadata meta = metadataResolver.resolveByDao(dao);
        String logicTable = meta.getLogicTableName();
        if (!routeService.isEnabled()) {
            return queryFn.apply(dao);
        }
        Set<String> tables = routeService.resolvePhysicalTablesByKeyPrefix(logicTable, prefixValues);
        if (tables.isEmpty()) {
            return Collections.emptyList();
        }
        List<R> merged = new ArrayList<>();
        for (String physicalTable : tables) {
            try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(logicTable, physicalTable)) {
                List<R> part = queryFn.apply(dao);
                if (part != null && !part.isEmpty()) {
                    merged.addAll(part);
                }
            }
        }
        return merged;
    }

    /**
     * 多对象安全删除闭环：自动执行 {@code markReleasing -> 按物理表分组删除 -> markRetired}。
     *
     * @param deleteFn 接收 {@code (dao, 当前物理表内的 keys)} 并返回实际删除行数
     * @return 总删除行数
     */
    public <D> long deleteByKeys(D dao, Collection<ShardKey> keys,
                                 BiFunction<D, List<ShardKey>, Long> deleteFn) {
        if (keys == null || keys.isEmpty()) {
            return 0L;
        }
        ShardEntityMetadata meta = metadataResolver.resolveByDao(dao);
        String logicTable = meta.getLogicTableName();
        if (!routeService.isEnabled()) {
            Long deleted = deleteFn.apply(dao, new ArrayList<>(keys));
            return deleted == null ? 0L : deleted;
        }

        Map<String, List<ShardKey>> grouped = routeService.groupExistingKeysByTable(logicTable, keys);
        if (grouped.isEmpty()) {
            return 0L;
        }
        List<ShardKey> allRoutedKeys = grouped.values().stream().flatMap(Collection::stream).toList();
        routeService.markReleasing(logicTable, allRoutedKeys);

        long totalDeleted = 0L;
        for (Map.Entry<String, List<ShardKey>> entry : grouped.entrySet()) {
            String physicalTable = entry.getKey();
            List<ShardKey> tableKeys = entry.getValue();
            long tableDeleted;
            try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(logicTable, physicalTable)) {
                Long res = deleteFn.apply(dao, tableKeys);
                tableDeleted = res == null ? 0L : res;
            }
            routeService.markRetired(logicTable, physicalTable, tableKeys, tableDeleted);
            totalDeleted += tableDeleted;
        }
        return totalDeleted;
    }

    public String resolveLogicTable(Object dao) {
        return metadataResolver.resolveByDao(dao).getLogicTableName();
    }

    public Optional<ShardKey> extractKey(Object entity) {
        if (entity == null) {
            return Optional.empty();
        }
        return Optional.of(metadataResolver.resolveByEntityClass(entity.getClass()).extractKey(entity));
    }
}
