package com.dynamic.sharding.core.service;

import com.dynamic.sharding.core.ddl.ShardTableDdlExecutor;
import com.dynamic.sharding.core.metadata.ShardMetadataRepository;
import com.dynamic.sharding.core.model.ShardKey;
import com.dynamic.sharding.core.model.ShardMigrationReport;
import com.dynamic.sharding.core.model.ShardObjectRouteRecord;
import com.dynamic.sharding.core.model.ShardRouteStatus;
import com.dynamic.sharding.core.model.ShardTableRegistryRecord;
import com.dynamic.sharding.core.model.ShardTableRule;
import com.dynamic.sharding.core.model.ShardTableStatus;
import com.dynamic.sharding.core.registry.ShardRuleRegistry;
import com.dynamic.sharding.core.spi.PhysicalDataSourceProvider;
import com.dynamic.sharding.core.spi.ShardDatabaseDialect;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 通用历史数据 FFD 装箱迁移、逐对象一致性核对与 {@code RELEASING} 残留补偿服务。
 *
 * <p>原生支持单列分表键与多列联合分表键、可选主表孤儿过滤、按桶批量元组 {@code IN} 复制（分片 500 组规避上限）、
 * 断点续迁以及目标表索引级逐对象核对。</p>
 */
@Slf4j
public class ShardMigrationService {

    private static final int CLEANUP_BATCH_SIZE = 2_000;
    private static final int IN_TUPLE_CHUNK_SIZE = 500;

    private final ShardRuleRegistry ruleRegistry;
    private final PhysicalDataSourceProvider dataSourceProvider;
    private final ShardMetadataRepository metadataRepository;
    private final ShardTableDdlExecutor ddlExecutor;
    private final ShardRouteService routeService;

    public ShardMigrationService(ShardRuleRegistry ruleRegistry,
                                 PhysicalDataSourceProvider dataSourceProvider,
                                 ShardMetadataRepository metadataRepository,
                                 ShardTableDdlExecutor ddlExecutor,
                                 ShardRouteService routeService) {
        this.ruleRegistry = ruleRegistry;
        this.dataSourceProvider = dataSourceProvider;
        this.metadataRepository = metadataRepository;
        this.ddlExecutor = ddlExecutor;
        this.routeService = routeService;
    }

    public ShardMigrationReport queryStatus(String logicTableName) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        ShardMigrationReport report = new ShardMigrationReport();
        report.setEntityType(rule.getLogicTableName());
        report.setDryRun(true);
        List<ShardTableRegistryRecord> tables = metadataRepository.findAllTables(rule.getLogicTableName());
        for (ShardTableRegistryRecord table : tables) {
            if (table.getStatus() == ShardTableStatus.ACTIVE || table.getStatus() == ShardTableStatus.SEALED) {
                long bytes = ddlExecutor.queryTableUsedBytes(table.getTableName());
                table.setDataBytes(bytes);
                metadataRepository.updateTableDataBytes(rule.getLogicTableName(), table.getTableName(), bytes);
            }
        }
        report.setTables(tables);
        return report;
    }

    public ShardMigrationReport migrate(String logicTableName, boolean dryRun) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        String schema = ddlExecutor.resolveSchemaName();
        ShardMigrationReport report = new ShardMigrationReport();
        report.setEntityType(rule.getLogicTableName());
        report.setDryRun(dryRun);

        List<ObjectVolume> allObjects = loadAllObjectVolumes(schema, rule);
        List<ObjectVolume> validObjects = allObjects.stream().filter(v -> !v.orphan()).toList();
        List<ObjectVolume> orphanObjects = allObjects.stream().filter(ObjectVolume::orphan).toList();
        report.setValidObjectCount(validObjects.size());
        report.setOrphanObjectCount(orphanObjects.size());
        report.setOrphanRowCount(orphanObjects.stream().mapToLong(ObjectVolume::rowCount).sum());
        report.setOrphanObjectIds(orphanObjects.stream().map(v -> v.key().getEncoded()).toList());

        Set<String> existingRoutedIds = metadataRepository.findRoutesByObjectIds(
                        rule.getLogicTableName(), validObjects.stream().map(v -> v.key().getEncoded()).toList())
                .stream()
                .map(ShardObjectRouteRecord::getObjectId)
                .collect(Collectors.toSet());
        List<ObjectVolume> pending = validObjects.stream()
                .filter(v -> !existingRoutedIds.contains(v.key().getEncoded()))
                .toList();
        report.setSkippedAlreadyRoutedCount(validObjects.size() - pending.size());

        List<BinPlan> bins = buildFfdBins(rule, pending);
        Map<String, Long> plan = new LinkedHashMap<>();
        for (BinPlan bin : bins) {
            plan.put(bin.tableName, bin.totalRows);
        }
        report.setTableRowPlan(plan);

        if (dryRun) {
            report.setTables(metadataRepository.findAllTables(rule.getLogicTableName()));
            return report;
        }

        long totalMigratedRows = 0L;
        int migratedObjects = 0;
        for (int i = 0; i < bins.size(); i++) {
            BinPlan bin = bins.get(i);
            boolean isLast = (i == bins.size() - 1);
            ShardTableRegistryRecord tableRec = ensureRegistryTableForMigration(rule, bin.shardNo, bin.tableName);

            long binRows = copyBinObjectsAndVerify(schema, rule, bin);
            for (ObjectVolume obj : bin.objects) {
                metadataRepository.insertRoute(
                        rule.getLogicTableName(), obj.key().getEncoded(), bin.shardNo, bin.tableName, obj.rowCount());
            }
            totalMigratedRows += binRows;
            migratedObjects += bin.objects.size();

            long usedBytes = ddlExecutor.queryTableUsedBytes(bin.tableName);
            metadataRepository.updateTableExactMetrics(
                    rule.getLogicTableName(), bin.tableName, binRows, usedBytes, bin.objects.size());

            boolean shouldSeal = !isLast || binRows >= rule.getRowThreshold() || usedBytes >= rule.getByteThreshold();
            ShardTableStatus finalStatus = shouldSeal ? ShardTableStatus.SEALED : ShardTableStatus.ACTIVE;
            metadataRepository.updateTableStatus(tableRec.getId(), finalStatus, null);
            log.info("[DynamicSharding-Migration] {} 迁入完成: objects={}, rows={}, usedBytes={}, status={}",
                    bin.tableName, bin.objects.size(), binRows, usedBytes, finalStatus);
        }

        if (metadataRepository.findActiveTable(rule.getLogicTableName()).isEmpty()) {
            routeService.createNewActiveTable(rule.getLogicTableName());
        }
        routeService.evictCaches();

        report.setMigratedObjectCount(migratedObjects);
        report.setTotalMigratedRows(totalMigratedRows);
        report.setTables(metadataRepository.findAllTables(rule.getLogicTableName()));
        return report;
    }

    public ShardMigrationReport verify(String logicTableName) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        String schema = ddlExecutor.resolveSchemaName();
        ShardMigrationReport report = new ShardMigrationReport();
        report.setEntityType(rule.getLogicTableName());
        report.setDryRun(true);

        List<ObjectVolume> allObjects = loadAllObjectVolumes(schema, rule);
        List<ObjectVolume> validObjects = allObjects.stream().filter(v -> !v.orphan()).toList();
        List<ObjectVolume> orphanObjects = allObjects.stream().filter(ObjectVolume::orphan).toList();
        report.setValidObjectCount(validObjects.size());
        report.setOrphanObjectCount(orphanObjects.size());
        report.setOrphanRowCount(orphanObjects.stream().mapToLong(ObjectVolume::rowCount).sum());
        report.setOrphanObjectIds(orphanObjects.stream().map(v -> v.key().getEncoded()).toList());

        Map<String, ShardObjectRouteRecord> routeMap = metadataRepository
                .findRoutesByObjectIds(rule.getLogicTableName(), validObjects.stream().map(v -> v.key().getEncoded()).toList())
                .stream()
                .collect(Collectors.toMap(ShardObjectRouteRecord::getObjectId, r -> r, (a, b) -> a));

        List<String> mismatches = new ArrayList<>();
        long verifiedRows = 0L;
        int matched = 0;
        for (ObjectVolume obj : validObjects) {
            ShardObjectRouteRecord route = routeMap.get(obj.key().getEncoded());
            if (route == null) {
                mismatches.add("缺少路由: key=" + obj.key() + ", sourceRows=" + obj.rowCount());
                continue;
            }
            long targetRows = ddlExecutor.countObjectRowsInPhysicalTable(rule, route.getTableName(), obj.key());
            if (targetRows != obj.rowCount()) {
                mismatches.add("行数不一致: key=" + obj.key() + ", table=" + route.getTableName()
                        + ", source=" + obj.rowCount() + ", target=" + targetRows);
            } else {
                verifiedRows += targetRows;
                matched++;
            }
        }
        report.setMigratedObjectCount(matched);
        report.setTotalMigratedRows(verifiedRows);
        report.setMismatchDetails(mismatches);
        report.setConsistent(mismatches.isEmpty());
        report.setTables(metadataRepository.findAllTables(rule.getLogicTableName()));
        return report;
    }

    public int compensateReleasingRoutes(String logicTableName) {
        ShardTableRule rule = ruleRegistry.getRequiredRule(logicTableName);
        String schema = ddlExecutor.resolveSchemaName();
        ShardDatabaseDialect dialect = ddlExecutor.getDialect();
        List<ShardObjectRouteRecord> releasing = metadataRepository.findRoutesByStatus(
                rule.getLogicTableName(), ShardRouteStatus.RELEASING);
        if (releasing.isEmpty()) {
            return 0;
        }
        int retiredCount = 0;
        for (ShardObjectRouteRecord rec : releasing) {
            if (!rule.isValidPhysicalTableName(rec.getTableName())) {
                continue;
            }
            ShardKey shardKey = ShardKey.decode(rec.getObjectId(), rule.getShardingColumns().size());
            String deleteSql = dialect.buildBatchDeleteSql(
                    schema, rec.getTableName(), rule.getShardingColumns(), CLEANUP_BATCH_SIZE);
            long deletedTotal = 0L;
            try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection()) {
                int batchDeleted;
                do {
                    try (PreparedStatement ps = conn.prepareStatement(deleteSql)) {
                        for (int i = 0; i < shardKey.size(); i++) {
                            ps.setString(i + 1, shardKey.getValues().get(i));
                        }
                        batchDeleted = ps.executeUpdate();
                        deletedTotal += batchDeleted;
                    }
                } while (batchDeleted == CLEANUP_BATCH_SIZE);
            } catch (SQLException ex) {
                log.error("[DynamicSharding-Compensate] 清理 RELEASING 残留失败: {}[{}]",
                        rec.getTableName(), rec.getObjectId(), ex);
                continue;
            }

            long remaining = ddlExecutor.countObjectRowsInPhysicalTable(rule, rec.getTableName(), shardKey);
            if (remaining == 0L) {
                routeService.markRetired(rule.getLogicTableName(), rec.getTableName(), List.of(shardKey), deletedTotal);
                retiredCount++;
            }
        }
        return retiredCount;
    }

    private ShardTableRegistryRecord ensureRegistryTableForMigration(ShardTableRule rule, int shardNo, String tableName) {
        for (ShardTableRegistryRecord existing : metadataRepository.findAllTables(rule.getLogicTableName())) {
            if (tableName.equalsIgnoreCase(existing.getTableName())) {
                if (!ddlExecutor.physicalTableExists(tableName)) {
                    ddlExecutor.createPhysicalTableAndIndexes(rule, tableName);
                }
                return existing;
            }
        }
        ShardTableRegistryRecord preparing = metadataRepository.insertPreparingTable(
                rule.getLogicTableName(), shardNo, tableName, rule.getRowThreshold(), rule.getByteThreshold());
        try {
            ddlExecutor.createPhysicalTableAndIndexes(rule, tableName);
            return preparing;
        } catch (RuntimeException ex) {
            metadataRepository.updateTableStatus(preparing.getId(), ShardTableStatus.FAILED, ex.getMessage());
            throw ex;
        }
    }

    private long copyBinObjectsAndVerify(String schema, ShardTableRule rule, BinPlan bin) {
        ShardDatabaseDialect dialect = ddlExecutor.getDialect();
        String sourceQualified = dialect.qualifyTable(schema, rule.getLogicTableName());
        String targetQualified = dialect.qualifyTable(schema, bin.tableName);
        List<String> cols = rule.getShardingColumns();

        Map<String, Long> existingCounts = countObjectsInPhysicalTable(schema, rule, bin.tableName);
        List<ObjectVolume> toCopy = new ArrayList<>();
        for (ObjectVolume obj : bin.objects) {
            long existing = existingCounts.getOrDefault(obj.key().getEncoded(), 0L);
            if (existing == obj.rowCount() && obj.rowCount() > 0L) {
                log.info("[DynamicSharding-Migration] 目标表 {} 已存在对象 {} 完整数据 ({} 行)，跳过",
                        bin.tableName, obj.key(), existing);
                continue;
            }
            if (existing > 0L) {
                String where = cols.stream()
                        .map(c -> dialect.quoteIdentifier(c) + " = ?")
                        .collect(Collectors.joining(" AND "));
                String cleanSql = "DELETE FROM " + targetQualified + " WHERE " + where;
                try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection();
                     PreparedStatement ps = conn.prepareStatement(cleanSql)) {
                    for (int i = 0; i < obj.key().size(); i++) {
                        ps.setString(i + 1, obj.key().getValues().get(i));
                    }
                    ps.executeUpdate();
                } catch (SQLException ex) {
                    throw new IllegalStateException("清理目标表残余数据失败: " + bin.tableName + "[" + obj.key() + "]", ex);
                }
            }
            toCopy.add(obj);
        }

        if (!toCopy.isEmpty()) {
            for (int start = 0; start < toCopy.size(); start += IN_TUPLE_CHUNK_SIZE) {
                List<ObjectVolume> chunk = toCopy.subList(start, Math.min(start + IN_TUPLE_CHUNK_SIZE, toCopy.size()));
                String predicate = buildInPredicate(dialect, cols, chunk.size());
                String insertSql = "INSERT INTO " + targetQualified + " SELECT * FROM " + sourceQualified + " WHERE " + predicate;
                long expectedRows = chunk.stream().mapToLong(ObjectVolume::rowCount).sum();
                try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection();
                     PreparedStatement ps = conn.prepareStatement(insertSql)) {
                    int paramIdx = 1;
                    for (ObjectVolume obj : chunk) {
                        for (String val : obj.key().getValues()) {
                            ps.setString(paramIdx++, val);
                        }
                    }
                    long inserted = ps.executeUpdate();
                    if (inserted != expectedRows) {
                        throw new IllegalStateException("分表批量迁移总行数不一致: " + bin.tableName
                                + " expected=" + expectedRows + ", actual=" + inserted);
                    }
                } catch (SQLException ex) {
                    throw new IllegalStateException("批量迁移分表数据失败: " + rule.getLogicTableName() + " -> " + bin.tableName, ex);
                }
            }
        }

        Map<String, Long> actualCounts = countObjectsInPhysicalTable(schema, rule, bin.tableName);
        long verifiedTotal = 0L;
        for (ObjectVolume obj : bin.objects) {
            long actual = actualCounts.getOrDefault(obj.key().getEncoded(), 0L);
            if (actual != obj.rowCount()) {
                throw new IllegalStateException("对象迁移校验行数不一致: " + bin.tableName + "[" + obj.key()
                        + "] expected=" + obj.rowCount() + ", actual=" + actual);
            }
            verifiedTotal += actual;
        }
        return verifiedTotal;
    }

    private String buildInPredicate(ShardDatabaseDialect dialect, List<String> cols, int tupleCount) {
        if (cols.size() == 1) {
            String placeholders = String.join(", ", java.util.Collections.nCopies(tupleCount, "?"));
            return dialect.quoteIdentifier(cols.get(0)) + " IN (" + placeholders + ")";
        }
        String colTuple = "(" + cols.stream().map(dialect::quoteIdentifier).collect(Collectors.joining(", ")) + ")";
        String singleTuple = "(" + String.join(", ", java.util.Collections.nCopies(cols.size(), "?")) + ")";
        String tuples = String.join(", ", java.util.Collections.nCopies(tupleCount, singleTuple));
        return colTuple + " IN (" + tuples + ")";
    }

    private Map<String, Long> countObjectsInPhysicalTable(String schema, ShardTableRule rule, String physicalTable) {
        ShardDatabaseDialect dialect = ddlExecutor.getDialect();
        List<String> cols = rule.getShardingColumns();
        String colList = cols.stream().map(dialect::quoteIdentifier).collect(Collectors.joining(", "));
        String sql = "SELECT " + colList + ", COUNT(*) AS CNT FROM "
                + dialect.qualifyTable(schema, physicalTable) + " GROUP BY " + colList;
        Map<String, Long> result = new LinkedHashMap<>();
        try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                List<String> vals = new ArrayList<>(cols.size());
                for (int i = 0; i < cols.size(); i++) {
                    vals.add(rs.getString(i + 1));
                }
                result.put(ShardKey.ofList(vals).getEncoded(), rs.getLong(cols.size() + 1));
            }
            return result;
        } catch (SQLException ex) {
            throw new IllegalStateException("统计物理分表对象行数失败: " + physicalTable, ex);
        }
    }

    private List<ObjectVolume> loadAllObjectVolumes(String schema, ShardTableRule rule) {
        ShardDatabaseDialect dialect = ddlExecutor.getDialect();
        List<String> cols = rule.getShardingColumns();
        String selectCols = cols.stream().map(c -> "i." + dialect.quoteIdentifier(c)).collect(Collectors.joining(", "));
        String sql;
        if (rule.hasMasterTable()) {
            List<String> masterCols = rule.getMasterJoinColumns();
            StringBuilder joinCond = new StringBuilder();
            for (int i = 0; i < cols.size(); i++) {
                if (i > 0) {
                    joinCond.append(" AND ");
                }
                joinCond.append("i.").append(dialect.quoteIdentifier(cols.get(i)))
                        .append(" = m.").append(dialect.quoteIdentifier(masterCols.get(i)));
            }
            sql = "SELECT " + selectCols + ", COUNT(*) AS CNT, "
                    + "CASE WHEN MAX(m." + dialect.quoteIdentifier(masterCols.get(0)) + ") IS NULL THEN 1 ELSE 0 END AS IS_ORPHAN "
                    + "FROM " + dialect.qualifyTable(schema, rule.getLogicTableName()) + " i "
                    + "LEFT JOIN " + dialect.qualifyTable(schema, rule.getMasterTable()) + " m ON " + joinCond + " "
                    + "GROUP BY " + selectCols + " ORDER BY CNT DESC";
        } else {
            sql = "SELECT " + selectCols + ", COUNT(*) AS CNT, 0 AS IS_ORPHAN "
                    + "FROM " + dialect.qualifyTable(schema, rule.getLogicTableName()) + " i "
                    + "GROUP BY " + selectCols + " ORDER BY CNT DESC";
        }

        List<ObjectVolume> result = new ArrayList<>();
        try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                List<String> vals = new ArrayList<>(cols.size());
                for (int i = 0; i < cols.size(); i++) {
                    vals.add(rs.getString(i + 1));
                }
                long cnt = rs.getLong(cols.size() + 1);
                boolean orphan = rs.getInt(cols.size() + 2) == 1;
                result.add(new ObjectVolume(ShardKey.ofList(vals), cnt, orphan));
            }
            return result;
        } catch (SQLException ex) {
            throw new IllegalStateException("查询历史对象体量分布失败: " + rule.getLogicTableName(), ex);
        }
    }

    private List<BinPlan> buildFfdBins(ShardTableRule rule, List<ObjectVolume> pending) {
        int nextShardNo = metadataRepository.findNextShardNo(rule.getLogicTableName());
        List<BinPlan> bins = new ArrayList<>();
        for (ObjectVolume obj : pending) {
            BinPlan chosen = null;
            for (BinPlan bin : bins) {
                if (bin.totalRows + obj.rowCount() <= rule.getRowThreshold()) {
                    chosen = bin;
                    break;
                }
            }
            if (chosen == null) {
                int shardNo = nextShardNo++;
                chosen = new BinPlan(shardNo, rule.formatPhysicalTableName(shardNo));
                bins.add(chosen);
            }
            chosen.objects.add(obj);
            chosen.totalRows += obj.rowCount();
        }
        return bins;
    }

    private record ObjectVolume(ShardKey key, long rowCount, boolean orphan) {
    }

    private static final class BinPlan {
        private final int shardNo;
        private final String tableName;
        private final List<ObjectVolume> objects = new ArrayList<>();
        private long totalRows;

        private BinPlan(int shardNo, String tableName) {
            this.shardNo = shardNo;
            this.tableName = tableName;
        }
    }
}
