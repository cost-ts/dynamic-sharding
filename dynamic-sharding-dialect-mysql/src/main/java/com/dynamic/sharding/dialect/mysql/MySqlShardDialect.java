package com.dynamic.sharding.dialect.mysql;

import com.dynamic.sharding.core.model.ShardIndexSpec;
import com.dynamic.sharding.core.model.ShardTableRule;
import com.dynamic.sharding.core.spi.ShardDatabaseDialect;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * MySQL 8 / MariaDB 方言实现。
 *
 * <p>核心能力：</p>
 * <ul>
 *     <li>通过 MySQL 原生 {@code CREATE TABLE physical LIKE logic} 毫秒级精确克隆逻辑表结构与列定义；</li>
 *     <li>使用 {@code information_schema.TABLES (DATA_LENGTH + INDEX_LENGTH)} 统计单表空间占用；</li>
 *     <li>使用 {@code information_schema.STATISTICS} 校验索引就绪状态。</li>
 * </ul>
 */
public class MySqlShardDialect implements ShardDatabaseDialect {

    @Override
    public String dialectName() {
        return "mysql";
    }

    @Override
    public boolean supports(String jdbcUrl, String databaseProductName) {
        if (jdbcUrl != null) {
            String lower = jdbcUrl.toLowerCase(Locale.ROOT);
            if (lower.startsWith("jdbc:mysql:") || lower.startsWith("jdbc:mariadb:")) {
                return true;
            }
        }
        if (databaseProductName != null) {
            String lower = databaseProductName.toLowerCase(Locale.ROOT);
            return lower.contains("mysql") || lower.contains("mariadb");
        }
        return false;
    }

    @Override
    public String quoteIdentifier(String identifier) {
        return "`" + identifier.trim() + "`";
    }

    @Override
    public String resolveSchemaName(DataSource dataSource, String configuredSchema) throws SQLException {
        if (configuredSchema != null && !configuredSchema.isBlank()) {
            return configuredSchema.trim();
        }
        try (Connection conn = dataSource.getConnection()) {
            String catalog = conn.getCatalog();
            if (catalog == null || catalog.isBlank()) {
                throw new IllegalStateException("无法从 MySQL 连接解析当前库名，请显式配置 dynamic-sharding.schema");
            }
            return catalog.trim();
        }
    }

    @Override
    public List<String> buildMetaTableInitDdls(String schema) {
        String regTable = qualifyTable(schema, "SHARD_TABLE_REGISTRY");
        String routeTable = qualifyTable(schema, "SHARD_OBJECT_ROUTE");

        List<String> ddls = new ArrayList<>();
        ddls.add("CREATE TABLE IF NOT EXISTS " + regTable + " ("
                + "`ID` VARCHAR(64) NOT NULL, "
                + "`ENTITY_TYPE` VARCHAR(128) NOT NULL, "
                + "`SHARD_NO` INT NOT NULL, "
                + "`TABLE_NAME` VARCHAR(128) NOT NULL, "
                + "`STATUS` VARCHAR(16) NOT NULL, "
                + "`ROW_THRESHOLD` BIGINT NOT NULL, "
                + "`BYTE_THRESHOLD` BIGINT NOT NULL, "
                + "`ROW_COUNT` BIGINT NOT NULL DEFAULT 0, "
                + "`DATA_BYTES` BIGINT NOT NULL DEFAULT 0, "
                + "`OBJECT_COUNT` INT NOT NULL DEFAULT 0, "
                + "`ERROR_MSG` VARCHAR(1000) NULL, "
                + "`CREATE_TIME` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), "
                + "`UPDATE_TIME` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3), "
                + "PRIMARY KEY (`ID`), "
                + "UNIQUE KEY `UK_SHARD_REG_ENTITY_NO` (`ENTITY_TYPE`, `SHARD_NO`), "
                + "UNIQUE KEY `UK_SHARD_REG_TABLE_NAME` (`TABLE_NAME`), "
                + "KEY `IDX_SHARD_REG_ENTITY_STATUS` (`ENTITY_TYPE`, `STATUS`, `SHARD_NO`)"
                + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");

        ddls.add("CREATE TABLE IF NOT EXISTS " + routeTable + " ("
                + "`ID` VARCHAR(64) NOT NULL, "
                + "`ENTITY_TYPE` VARCHAR(128) NOT NULL, "
                + "`OBJECT_ID` VARCHAR(256) NOT NULL, "
                + "`SHARD_NO` INT NOT NULL, "
                + "`TABLE_NAME` VARCHAR(128) NOT NULL, "
                + "`STATUS` VARCHAR(16) NOT NULL, "
                + "`ESTIMATED_ROWS` BIGINT NOT NULL DEFAULT 0, "
                + "`CREATE_TIME` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), "
                + "`UPDATE_TIME` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3), "
                + "PRIMARY KEY (`ID`), "
                + "UNIQUE KEY `UK_SHARD_ROUTE_ENTITY_OBJ` (`ENTITY_TYPE`, `OBJECT_ID`), "
                + "KEY `IDX_SHARD_ROUTE_ENTITY_TABLE` (`ENTITY_TYPE`, `TABLE_NAME`, `STATUS`), "
                + "KEY `IDX_SHARD_ROUTE_ENTITY_STATUS` (`ENTITY_TYPE`, `STATUS`, `UPDATE_TIME`)"
                + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
        return ddls;
    }

    @Override
    public boolean tableExists(Connection conn, String schema, String tableName) throws SQLException {
        String sql = "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND UPPER(TABLE_NAME) = UPPER(?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema);
            ps.setString(2, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) > 0;
            }
        }
    }

    @Override
    public boolean indexExists(Connection conn, String schema, String tableName, String indexName) throws SQLException {
        String sql = "SELECT COUNT(*) FROM information_schema.STATISTICS "
                + "WHERE TABLE_SCHEMA = ? AND UPPER(TABLE_NAME) = UPPER(?) AND UPPER(INDEX_NAME) = UPPER(?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema);
            ps.setString(2, tableName);
            ps.setString(3, indexName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) > 0;
            }
        }
    }

    @Override
    public String buildCreateTableDdl(Connection conn, String schema, ShardTableRule rule,
                                      String physicalTableName) {
        if (!rule.isCloneDdlFromLogicTable() && rule.getCustomCreateTableDdl() != null
                && !rule.getCustomCreateTableDdl().isBlank()) {
            return rule.getCustomCreateTableDdl()
                    .replace("{schema}", schema)
                    .replace("{tableName}", physicalTableName);
        }
        return "CREATE TABLE " + qualifyTable(schema, physicalTableName)
                + " LIKE " + qualifyTable(schema, rule.getLogicTableName());
    }

    @Override
    public String buildCreateIndexDdl(String schema, String physicalTableName,
                                      String indexName, ShardIndexSpec indexSpec) {
        String cols = indexSpec.getColumns().stream()
                .map(this::quoteIdentifier)
                .collect(Collectors.joining(", "));
        String uniqueKeyword = indexSpec.isUnique() ? "UNIQUE " : "";
        return "CREATE " + uniqueKeyword + "INDEX " + quoteIdentifier(indexName)
                + " ON " + qualifyTable(schema, physicalTableName) + " (" + cols + ")";
    }

    @Override
    public long queryTableUsedBytes(Connection conn, String schema, String physicalTableName) throws SQLException {
        String sql = "SELECT COALESCE(DATA_LENGTH, 0) + COALESCE(INDEX_LENGTH, 0) "
                + "FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND UPPER(TABLE_NAME) = UPPER(?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema);
            ps.setString(2, physicalTableName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    @Override
    public String buildBatchDeleteSql(String schema, String physicalTableName,
                                      List<String> shardingColumns, int batchSize) {
        String where = shardingColumns.stream()
                .map(c -> quoteIdentifier(c) + " = ?")
                .collect(Collectors.joining(" AND "));
        return "DELETE FROM " + qualifyTable(schema, physicalTableName)
                + " WHERE " + where + " LIMIT " + batchSize;
    }

    @Override
    public String currentTimestampExpr() {
        return "NOW(3)";
    }
}
