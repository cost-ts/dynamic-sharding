package com.dynamic.sharding.core.ddl;

import com.dynamic.sharding.core.model.ShardIndexSpec;
import com.dynamic.sharding.core.model.ShardKey;
import com.dynamic.sharding.core.model.ShardTableRule;
import com.dynamic.sharding.core.spi.PhysicalDataSourceProvider;
import com.dynamic.sharding.core.spi.ShardDatabaseDialect;
import com.dynamic.sharding.core.spi.ShardingMetadataRefresher;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 通用数据库无关的动态建表、建索引、表空间统计与空表物理回收执行器。
 */
@Slf4j
public class ShardTableDdlExecutor {

    private final PhysicalDataSourceProvider dataSourceProvider;
    private final ShardDatabaseDialect dialect;
    private final ShardingMetadataRefresher metadataRefresher;
    private final String configuredSchema;

    private volatile String cachedSchemaName;

    public ShardTableDdlExecutor(PhysicalDataSourceProvider dataSourceProvider,
                                 ShardDatabaseDialect dialect,
                                 ShardingMetadataRefresher metadataRefresher,
                                 String configuredSchema) {
        this.dataSourceProvider = dataSourceProvider;
        this.dialect = dialect;
        this.metadataRefresher = metadataRefresher == null ? ShardingMetadataRefresher.NO_OP : metadataRefresher;
        this.configuredSchema = configuredSchema;
    }

    public String resolveSchemaName() {
        if (cachedSchemaName != null) {
            return cachedSchemaName;
        }
        synchronized (this) {
            if (cachedSchemaName != null) {
                return cachedSchemaName;
            }
            try {
                cachedSchemaName = dialect.resolveSchemaName(dataSourceProvider.getPhysicalDataSource(), configuredSchema);
                return cachedSchemaName;
            } catch (SQLException ex) {
                throw new IllegalStateException("解析数据库 Schema 名称失败", ex);
            }
        }
    }

    /**
     * 幂等创建物理分表及全部声明的二级索引，校验就绪后刷新中间件元数据。
     */
    public void createPhysicalTableAndIndexes(ShardTableRule rule, String physicalTableName) {
        if (!rule.isValidPhysicalTableName(physicalTableName)) {
            throw new IllegalArgumentException("拒绝执行非法物理表名 DDL: " + physicalTableName);
        }
        String schema = resolveSchemaName();
        long start = System.currentTimeMillis();
        try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection()) {
            if (!dialect.tableExists(conn, schema, physicalTableName)) {
                String createSql = dialect.buildCreateTableDdl(conn, schema, rule, physicalTableName);
                try (Statement st = conn.createStatement()) {
                    st.execute(createSql);
                }
                log.info("[DynamicSharding] 物理表创建成功 ({}): {}.{}", dialect.dialectName(), schema, physicalTableName);
            } else {
                log.info("[DynamicSharding] 物理表已存在，跳过建表直接校验索引: {}.{}", schema, physicalTableName);
            }

            for (ShardIndexSpec indexSpec : rule.getIndexes()) {
                String indexName = indexSpec.buildPhysicalIndexName(physicalTableName);
                if (!dialect.indexExists(conn, schema, physicalTableName, indexName)) {
                    String indexSql = dialect.buildCreateIndexDdl(schema, physicalTableName, indexName, indexSpec);
                    try (Statement st = conn.createStatement()) {
                        st.execute(indexSql);
                    }
                    log.info("[DynamicSharding] 二级索引创建成功: {}", indexName);
                }
            }

            if (!dialect.tableExists(conn, schema, physicalTableName)) {
                throw new IllegalStateException("建表后校验表不存在: " + schema + "." + physicalTableName);
            }
            for (ShardIndexSpec indexSpec : rule.getIndexes()) {
                String indexName = indexSpec.buildPhysicalIndexName(physicalTableName);
                if (!dialect.indexExists(conn, schema, physicalTableName, indexName)) {
                    throw new IllegalStateException("建索引后校验索引不存在: " + indexName);
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("动态建表/建索引失败: " + schema + "." + physicalTableName, ex);
        }

        metadataRefresher.registerAndReloadTable(rule.getLogicTableName(), physicalTableName);
        log.info("[DynamicSharding] 物理表 {} 建表+索引+元数据刷新完成，耗时 {}ms",
                physicalTableName, System.currentTimeMillis() - start);
    }

    public boolean physicalTableExists(String physicalTableName) {
        String schema = resolveSchemaName();
        try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection()) {
            return dialect.tableExists(conn, schema, physicalTableName);
        } catch (SQLException ex) {
            throw new IllegalStateException("检查物理表存在性失败: " + schema + "." + physicalTableName, ex);
        }
    }

    public long queryTableUsedBytes(String physicalTableName) {
        String schema = resolveSchemaName();
        try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection()) {
            return dialect.queryTableUsedBytes(conn, schema, physicalTableName);
        } catch (SQLException ex) {
            log.warn("[DynamicSharding] 查询物理表空间失败 {}.{}: {}", schema, physicalTableName, ex.getMessage());
            return 0L;
        }
    }

    public long queryTableRowCount(ShardTableRule rule, String physicalTableName) {
        if (!rule.isValidPhysicalTableName(physicalTableName)) {
            throw new IllegalArgumentException("非法物理表名: " + physicalTableName);
        }
        String schema = resolveSchemaName();
        String sql = "SELECT COUNT(*) FROM " + dialect.qualifyTable(schema, physicalTableName);
        try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getLong(1) : 0L;
        } catch (SQLException ex) {
            throw new IllegalStateException("查询物理表总行数失败: " + physicalTableName, ex);
        }
    }

    /**
     * 精确统计指定物理分表中单个（单列或多列联合）分表键的行数。
     */
    public long countObjectRowsInPhysicalTable(ShardTableRule rule, String physicalTableName, ShardKey shardKey) {
        if (!rule.isValidPhysicalTableName(physicalTableName)) {
            throw new IllegalArgumentException("非法物理表名: " + physicalTableName);
        }
        rule.validateKeyDimension(shardKey);
        String schema = resolveSchemaName();
        List<String> cols = rule.getShardingColumns();
        String where = cols.stream()
                .map(c -> dialect.quoteIdentifier(c) + " = ?")
                .collect(Collectors.joining(" AND "));
        String sql = "SELECT COUNT(*) FROM " + dialect.qualifyTable(schema, physicalTableName) + " WHERE " + where;
        try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < shardKey.size(); i++) {
                ps.setString(i + 1, shardKey.getValues().get(i));
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("统计对象在分表中的行数失败: " + physicalTableName + "[" + shardKey + "]", ex);
        }
    }

    /**
     * 物理删除已经确认空表且全部对象均已 RETIRED 的退役分表，释放底层表空间。
     */
    public void dropEmptyPhysicalTable(ShardTableRule rule, String physicalTableName) {
        if (!rule.isValidPhysicalTableName(physicalTableName)) {
            throw new IllegalArgumentException("拒绝 DROP 非法物理表名: " + physicalTableName);
        }
        long remainingRows = queryTableRowCount(rule, physicalTableName);
        if (remainingRows > 0L) {
            throw new IllegalStateException("拒绝 DROP 非空物理分表: " + physicalTableName + "（剩余 " + remainingRows + " 行）");
        }
        String schema = resolveSchemaName();
        String dropSql = dialect.buildDropTableSql(schema, physicalTableName);
        try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection();
             Statement st = conn.createStatement()) {
            st.execute(dropSql);
            log.info("[DynamicSharding] 已物理回收空分表: {}.{}", schema, physicalTableName);
        } catch (SQLException ex) {
            throw new IllegalStateException("DROP 空物理分表失败: " + physicalTableName, ex);
        }
    }

    public ShardDatabaseDialect getDialect() {
        return dialect;
    }
}
