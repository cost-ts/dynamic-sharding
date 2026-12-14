package com.dynamic.sharding.core.service;

import com.dynamic.sharding.core.context.ShardRouteContext;
import com.dynamic.sharding.core.ddl.ShardTableDdlExecutor;
import com.dynamic.sharding.core.metadata.ShardMetadataRepository;
import com.dynamic.sharding.core.model.ShardKey;
import com.dynamic.sharding.core.model.ShardObjectRouteRecord;
import com.dynamic.sharding.core.model.ShardRouteStatus;
import com.dynamic.sharding.core.model.ShardTableRegistryRecord;
import com.dynamic.sharding.core.model.ShardTableRule;
import com.dynamic.sharding.core.model.ShardTableStatus;
import com.dynamic.sharding.core.registry.ShardRuleRegistry;
import com.dynamic.sharding.core.spi.ShardLockProvider;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * 动态分表路由、自动水位封表扩容、安全删除与空表空间回收核心服务。
 *
 * <p>同时支持单列分表键与多列联合分表键，以及多列分表键的前缀范围反查。</p>
 */
@Slf4j
public class ShardRouteService {

    private final ShardRuleRegistry ruleRegistry;
    private final ShardMetadataRepository metadataRepository;
    private final ShardTableDdlExecutor ddlExecutor;
    private final ShardLockProvider lockProvider;
    private final BooleanSupplier enabledSupplier;

    private final ConcurrentHashMap<String, String> routeCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ShardTableRegistryRecord> activeTableCache = new ConcurrentHashMap<>();

    public ShardRouteService(ShardRuleRegistry ruleRegistry,
                             ShardMetadataRepository metadataRepository,
                             ShardTableDdlExecutor ddlExecutor,
                             ShardLockProvider lockProvider,
                             BooleanSupplier enabledSupplier) {
        this.ruleRegistry = ruleRegistry;
        this.metadataRepository = metadataRepository;
        this.ddlExecutor = ddlExecutor;
        this.lockProvider = lockProvider;
        this.enabledSupplier = enabledSupplier;
    }

    public boolean isEnabled() {
        return enabledSupplier.getAsBoolean();
    }

    public Optional<String> findExistingTable(String logicTableName, ShardKey shardKey) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        rule.validateKeyDimension(shardKey);
        if (!isEnabled()) {
            return Optional.empty();
        }
        String cacheKey = buildCacheKey(rule.getLogicTableName(), shardKey.getEncoded());
        String cached = routeCache.get(cacheKey);
        if (cached != null) {
            return Optional.of(cached);
        }
        Optional<ShardObjectRouteRecord> routeOpt = metadataRepository.findRoute(rule.getLogicTableName(), shardKey.getEncoded());
        if (routeOpt.isPresent()) {
            ShardObjectRouteRecord rec = routeOpt.get();
            if (rec.getStatus() == ShardRouteStatus.ACTIVE) {
                routeCache.put(cacheKey, rec.getTableName());
            }
            return Optional.of(rec.getTableName());
        }
        return Optional.empty();
    }

    /**
     * 写前确保分表键已绑定物理表；若首次出现则分配当前 ACTIVE 表并在触及水位时自动封表扩容。
     */
    public String resolveOrCreateTable(String logicTableName, ShardKey shardKey, long incomingRows) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        rule.validateKeyDimension(shardKey);
        if (!isEnabled()) {
            return rule.getLogicTableName();
        }
        String cacheKey = buildCacheKey(rule.getLogicTableName(), shardKey.getEncoded());
        String cached = routeCache.get(cacheKey);
        if (cached != null) {
            return cached;
        }
        return lockProvider.executeWithLock("dynamic-sharding:alloc:" + rule.getLogicTableName(), () -> {
            String doubleChecked = routeCache.get(cacheKey);
            if (doubleChecked != null) {
                return doubleChecked;
            }
            Optional<ShardObjectRouteRecord> existing = metadataRepository.findRoute(rule.getLogicTableName(), shardKey.getEncoded());
            if (existing.isPresent()) {
                ShardObjectRouteRecord rec = existing.get();
                if (rec.getStatus() == ShardRouteStatus.ACTIVE) {
                    routeCache.put(cacheKey, rec.getTableName());
                    return rec.getTableName();
                }
                throw new IllegalStateException("对象 " + rule.getLogicTableName() + "[" + shardKey
                        + "] 当前路由状态为 " + rec.getStatus() + "，禁止重新写入");
            }

            ShardTableRegistryRecord active = ensureAvailableActiveTable(rule, incomingRows);
            metadataRepository.insertRoute(
                    rule.getLogicTableName(), shardKey.getEncoded(), active.getShardNo(), active.getTableName(), 0L);
            metadataRepository.incrementTableCounters(rule.getLogicTableName(), active.getTableName(), 0L, 1);
            active.setObjectCount(active.getObjectCount() + 1);
            routeCache.put(cacheKey, active.getTableName());
            log.info("[DynamicSharding] 新对象路由分配: {}[{}] -> {}",
                    rule.getLogicTableName(), shardKey, active.getTableName());
            return active.getTableName();
        });
    }

    /**
     * 批量解析多个分表键，按目标物理分表分组（用于跨多对象读取或聚合）。
     */
    public Map<String, List<ShardKey>> groupExistingKeysByTable(String logicTableName, Collection<ShardKey> keys) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        if (keys == null || keys.isEmpty()) {
            return Collections.emptyMap();
        }
        if (!isEnabled()) {
            return Map.of(rule.getLogicTableName(), new ArrayList<>(keys));
        }

        Map<String, List<ShardKey>> grouped = new LinkedHashMap<>();
        List<ShardKey> misses = new ArrayList<>();
        Map<String, ShardKey> encodedToKey = new LinkedHashMap<>();

        for (ShardKey key : keys) {
            rule.validateKeyDimension(key);
            String cached = routeCache.get(buildCacheKey(rule.getLogicTableName(), key.getEncoded()));
            if (cached != null) {
                grouped.computeIfAbsent(cached, k -> new ArrayList<>()).add(key);
            } else {
                misses.add(key);
                encodedToKey.put(key.getEncoded(), key);
            }
        }

        if (!misses.isEmpty()) {
            List<ShardObjectRouteRecord> routes = metadataRepository.findRoutesByObjectIds(
                    rule.getLogicTableName(), encodedToKey.keySet());
            for (ShardObjectRouteRecord rec : routes) {
                if (rec.getStatus() == ShardRouteStatus.ACTIVE) {
                    routeCache.put(buildCacheKey(rule.getLogicTableName(), rec.getObjectId()), rec.getTableName());
                    ShardKey key = encodedToKey.get(rec.getObjectId());
                    if (key != null) {
                        grouped.computeIfAbsent(rec.getTableName(), k -> new ArrayList<>()).add(key);
                    }
                }
            }
        }
        return grouped;
    }

    /**
     * 多列联合分表键只提供前 M 列（M &lt; N）时，通过前缀反查命中的所有物理分表集合，避免全库盲扫。
     */
    public Set<String> resolvePhysicalTablesByKeyPrefix(String logicTableName, List<?> prefixKeyValues) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        if (!isEnabled()) {
            return Set.of(rule.getLogicTableName());
        }
        if (prefixKeyValues == null || prefixKeyValues.isEmpty() || prefixKeyValues.size() >= rule.getShardingColumns().size()) {
            throw new IllegalArgumentException("前缀查询要求 1 <= prefixSize < shardingColumns.size("
                    + rule.getShardingColumns().size() + ")");
        }
        String encodedPrefix = ShardKey.encodePrefix(prefixKeyValues);
        List<ShardObjectRouteRecord> routes = metadataRepository.findActiveRoutesByKeyPrefix(
                rule.getLogicTableName(), encodedPrefix);
        Set<String> tables = new LinkedHashSet<>();
        for (ShardObjectRouteRecord r : routes) {
            tables.add(r.getTableName());
        }
        return tables;
    }

    /**
     * 数据成功写入后累加物理分表与对象路由的行数统计，并按需触发水位封表。
     */
    public void recordRowsWritten(String logicTableName, ShardKey shardKey, String physicalTableName, long writtenRows) {
        if (!isEnabled() || writtenRows <= 0L) {
            return;
        }
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        metadataRepository.incrementRouteEstimatedRows(rule.getLogicTableName(), shardKey.getEncoded(), writtenRows);
        metadataRepository.incrementTableCounters(rule.getLogicTableName(), physicalTableName, writtenRows, 0);

        ShardTableRegistryRecord active = activeTableCache.get(rule.getLogicTableName());
        if (active != null && active.getTableName().equals(physicalTableName)) {
            active.setRowCount(active.getRowCount() + writtenRows);
            if (active.getRowCount() >= rule.getRowThreshold()) {
                lockProvider.runWithLock("dynamic-sharding:alloc:" + rule.getLogicTableName(),
                        () -> checkAndSealIfFull(rule, active));
            }
        }
    }

    /**
     * 删除对象前标记路由为 {@code RELEASING} 并失效本地缓存。
     */
    public void markReleasing(String logicTableName, Collection<ShardKey> keys) {
        if (!isEnabled() || keys == null || keys.isEmpty()) {
            return;
        }
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        List<String> encodedIds = keys.stream().map(ShardKey::getEncoded).toList();
        metadataRepository.updateRouteStatus(rule.getLogicTableName(), encodedIds, ShardRouteStatus.RELEASING);
        for (String id : encodedIds) {
            routeCache.remove(buildCacheKey(rule.getLogicTableName(), id));
        }
    }

    /**
     * 物理明细全部删除完毕后标记路由为 {@code RETIRED} 并扣减表计数。
     */
    public void markRetired(String logicTableName, String physicalTableName,
                            Collection<ShardKey> keys, long deletedRows) {
        if (!isEnabled() || keys == null || keys.isEmpty()) {
            return;
        }
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        List<String> encodedIds = keys.stream().map(ShardKey::getEncoded).toList();
        metadataRepository.updateRouteStatus(rule.getLogicTableName(), encodedIds, ShardRouteStatus.RETIRED);
        metadataRepository.incrementTableCounters(
                rule.getLogicTableName(), physicalTableName, -Math.max(deletedRows, 0L), -encodedIds.size());
        for (String id : encodedIds) {
            routeCache.remove(buildCacheKey(rule.getLogicTableName(), id));
        }
    }

    /**
     * 在既有路由上执行查询；若路由不存在直接返回空集合（零 SQL 穿透旧表）。
     */
    public <T> List<T> queryListWithExistingRoute(String logicTableName, ShardKey shardKey, Supplier<List<T>> action) {
        if (!isEnabled()) {
            return action.get();
        }
        Optional<String> tableOpt = findExistingTable(logicTableName, shardKey);
        if (tableOpt.isEmpty()) {
            return Collections.emptyList();
        }
        try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(logicTableName, tableOpt.get())) {
            return action.get();
        }
    }

    /**
     * 在既有路由上执行自定义操作；路由不存在返回默认值。
     */
    public <T> T executeWithExistingRoute(String logicTableName, ShardKey shardKey, T defaultValue, Supplier<T> action) {
        if (!isEnabled()) {
            return action.get();
        }
        Optional<String> tableOpt = findExistingTable(logicTableName, shardKey);
        if (tableOpt.isEmpty()) {
            return defaultValue;
        }
        try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(logicTableName, tableOpt.get())) {
            return action.get();
        }
    }

    /**
     * 在确保存在的物理分表上执行写入或读写操作（首次出现时自动分配并扩容）。
     */
    public <T> T executeWithEnsuredRoute(String logicTableName, ShardKey shardKey,
                                         long incomingRows, Supplier<T> action) {
        if (!isEnabled()) {
            return action.get();
        }
        String physicalTable = resolveOrCreateTable(logicTableName, shardKey, incomingRows);
        try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(logicTableName, physicalTable)) {
            return action.get();
        }
    }

    /**
     * 手动或定时同步指定逻辑表所有 ACTIVE / SEALED 分表的真实空间占用，并在达标时提前封表。
     */
    public void syncTableMetrics(String logicTableName) {
        if (!isEnabled() || !metadataRepository.isMetadataInitialized()) {
            return;
        }
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        List<ShardTableRegistryRecord> tables = metadataRepository.findTablesByStatuses(
                rule.getLogicTableName(), List.of(ShardTableStatus.ACTIVE, ShardTableStatus.SEALED));
        for (ShardTableRegistryRecord table : tables) {
            long usedBytes = ddlExecutor.queryTableUsedBytes(table.getTableName());
            table.setDataBytes(usedBytes);
            metadataRepository.updateTableDataBytes(rule.getLogicTableName(), table.getTableName(), usedBytes);
            if (table.getStatus() == ShardTableStatus.ACTIVE && table.exceedsWatermark()) {
                lockProvider.runWithLock("dynamic-sharding:alloc:" + rule.getLogicTableName(),
                        () -> checkAndSealIfFull(rule, table));
            }
        }
    }

    /**
     * 物理回收已封存（{@code SEALED}）且内部全部对象均已 {@code RETIRED} 且行数为 0 的空分表，释放底层表空间。
     *
     * @return 本次成功物理回收并置为 {@code RETIRED} 的分表名列表
     */
    public List<String> reclaimEmptySealedTables(String logicTableName) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        return lockProvider.executeWithLock("dynamic-sharding:reclaim:" + rule.getLogicTableName(), () -> {
            List<ShardTableRegistryRecord> sealedTables = metadataRepository.findTablesByStatuses(
                    rule.getLogicTableName(), List.of(ShardTableStatus.SEALED));
            List<String> reclaimed = new ArrayList<>();
            for (ShardTableRegistryRecord table : sealedTables) {
                long nonRetiredObjects = metadataRepository.countNonRetiredObjectsInTable(
                        rule.getLogicTableName(), table.getTableName());
                if (nonRetiredObjects > 0L) {
                    continue;
                }
                if (ddlExecutor.physicalTableExists(table.getTableName())) {
                    long actualRows = ddlExecutor.queryTableRowCount(rule, table.getTableName());
                    if (actualRows > 0L) {
                        log.warn("[DynamicSharding] 跳过回收分表 {}：路由均已 RETIRED 但物理表仍有 {} 行",
                                table.getTableName(), actualRows);
                        continue;
                    }
                    ddlExecutor.dropEmptyPhysicalTable(rule, table.getTableName());
                }
                metadataRepository.updateTableStatus(table.getId(), ShardTableStatus.RETIRED, null);
                metadataRepository.updateTableExactMetrics(rule.getLogicTableName(), table.getTableName(), 0L, 0L, 0);
                reclaimed.add(table.getTableName());
            }
            return reclaimed;
        });
    }

    /**
     * 获取当前活动物理分表名（若存在），供隐式 SQL 路由在查无对象路由时安全落到带索引空分区（避免误扫旧表并正确返回 COUNT=0）。
     */
    public Optional<String> findCurrentActiveTableName(String logicTableName) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        if (!isEnabled()) {
            return Optional.empty();
        }
        ShardTableRegistryRecord cached = activeTableCache.get(rule.getLogicTableName());
        if (cached != null && cached.getStatus() == ShardTableStatus.ACTIVE) {
            return Optional.of(cached.getTableName());
        }
        Optional<ShardTableRegistryRecord> active = metadataRepository.findActiveTable(rule.getLogicTableName());
        active.ifPresent(r -> activeTableCache.put(rule.getLogicTableName(), r));
        return active.map(ShardTableRegistryRecord::getTableName);
    }

    public ShardTableRegistryRecord createNewActiveTable(String logicTableName) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        return lockProvider.executeWithLock("dynamic-sharding:alloc:" + rule.getLogicTableName(),
                () -> doCreateNewActiveTable(rule));
    }

    public void evictCaches() {
        routeCache.clear();
        activeTableCache.clear();
    }

    private ShardTableRegistryRecord ensureAvailableActiveTable(ShardTableRule rule, long incomingRows) {
        ShardTableRegistryRecord active = metadataRepository.findActiveTable(rule.getLogicTableName()).orElse(null);
        if (active == null) {
            return doCreateNewActiveTable(rule);
        }
        long usedBytes = ddlExecutor.queryTableUsedBytes(active.getTableName());
        active.setDataBytes(usedBytes);
        metadataRepository.updateTableDataBytes(rule.getLogicTableName(), active.getTableName(), usedBytes);

        boolean willOverflowRows = active.getRowCount() > 0
                && (active.getRowCount() >= rule.getRowThreshold()
                || (incomingRows > 0 && active.getRowCount() + incomingRows > rule.getRowThreshold()));
        boolean overBytes = usedBytes >= rule.getByteThreshold();
        if (willOverflowRows || overBytes) {
            metadataRepository.sealActiveTable(active.getId());
            log.info("[DynamicSharding] 物理表 {} 触及水位已封存 (rows={}/{}, bytes={}/{}), 准备自动创建新表",
                    active.getTableName(), active.getRowCount(), rule.getRowThreshold(),
                    usedBytes, rule.getByteThreshold());
            return doCreateNewActiveTable(rule);
        }
        activeTableCache.put(rule.getLogicTableName(), active);
        return active;
    }

    private void checkAndSealIfFull(ShardTableRule rule, ShardTableRegistryRecord table) {
        long usedBytes = ddlExecutor.queryTableUsedBytes(table.getTableName());
        table.setDataBytes(usedBytes);
        metadataRepository.updateTableDataBytes(rule.getLogicTableName(), table.getTableName(), usedBytes);
        if (table.exceedsWatermark()) {
            int updated = metadataRepository.sealActiveTable(table.getId());
            if (updated > 0) {
                log.info("[DynamicSharding] 物理表 {} 写入后达水位封存，提前预建下一张 ACTIVE 表", table.getTableName());
                doCreateNewActiveTable(rule);
            }
        }
    }

    private ShardTableRegistryRecord doCreateNewActiveTable(ShardTableRule rule) {
        int nextShardNo = metadataRepository.findNextShardNo(rule.getLogicTableName());
        String tableName = rule.formatPhysicalTableName(nextShardNo);
        ShardTableRegistryRecord preparing = metadataRepository.insertPreparingTable(
                rule.getLogicTableName(), nextShardNo, tableName, rule.getRowThreshold(), rule.getByteThreshold());
        try {
            ddlExecutor.createPhysicalTableAndIndexes(rule, tableName);
            metadataRepository.updateTableStatus(preparing.getId(), ShardTableStatus.ACTIVE, null);
            preparing.setStatus(ShardTableStatus.ACTIVE);
            activeTableCache.put(rule.getLogicTableName(), preparing);
            return preparing;
        } catch (RuntimeException ex) {
            metadataRepository.updateTableStatus(preparing.getId(), ShardTableStatus.FAILED, ex.getMessage());
            throw ex;
        }
    }

    private static String buildCacheKey(String logicTableName, String encodedKey) {
        return logicTableName.toUpperCase(Locale.ROOT) + "::" + encodedKey;
    }
}
