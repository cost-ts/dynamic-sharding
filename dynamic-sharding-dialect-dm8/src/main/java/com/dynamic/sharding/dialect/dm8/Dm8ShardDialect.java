package com.dynamic.sharding.dialect.dm8;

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
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 达梦数据库（DM8）方言实现。
 *
 * <p>核心能力：</p>
 * <ul>
 *     <li>通过 {@code SP_TABLEDEF(schema, logicTable)} 自动克隆逻辑表结构（无需手写每张表的建表 DDL），
 *     自动重命名物理表名并清理同名约束冲突；</li>
 *     <li>使用 {@code TABLE_USED_SPACE(schema, table) * PAGE()} 毫秒级统计物理表总字节占用（含索引）；</li>
 *     <li>使用 {@code ALL_TABLES} / {@code ALL_INDEXES} 校验建表与索引就绪状态。</li>
 * </ul>
 */
public class Dm8ShardDialect implements ShardDatabaseDialect {

    private static final Pattern CONSTRAINT_NAME_PATTERN = Pattern.compile(
            "(?i)\\bCONSTRAINT\\s+\"?[A-Za-z0-9_$#]+\"?\\s+");

    @Override
    public String dialectName() {
        return "dm8";
    }

    @Override
    public boolean supports(String jdbcUrl, String databaseProductName) {
        if (jdbcUrl != null && jdbcUrl.toLowerCase(Locale.ROOT).startsWith("jdbc:dm:")) {
            return true;
        }
        if (databaseProductName != null) {
            String lower = databaseProductName.toLowerCase(Locale.ROOT);
            return lower.contains("dm") || lower.contains("dameng");
        }
        return false;
    }

    @Override
    public String quoteIdentifier(String identifier) {
        return "\"" + identifier.trim().toUpperCase(Locale.ROOT) + "\"";
    }

    @Override
    public String resolveSchemaName(DataSource dataSource, String configuredSchema) throws SQLException {
        if (configuredSchema != null && !configuredSchema.isBlank()) {
            return configuredSchema.trim().toUpperCase(Locale.ROOT);
        }
        try (Connection conn = dataSource.getConnection()) {
            String userName = conn.getMetaData().getUserName();
            if (userName == null || userName.isBlank()) {
                throw new IllegalStateException("无法从 DM8 连接元数据解析 Schema，请显式配置 dynamic-sharding.schema");
            }
            return userName.trim().toUpperCase(Locale.ROOT);
        }
    }

    @Override
    public List<String> buildMetaTableInitDdls(String schema) {
        String regTable = qualifyTable(schema, "SHARD_TABLE_REGISTRY");
        String routeTable = qualifyTable(schema, "SHARD_OBJECT_ROUTE");
        String ts = quoteIdentifier(schema);

        List<String> ddls = new ArrayList<>();
        ddls.add("CREATE TABLE " + regTable + " ("
                + "\"ID\" VARCHAR(64 CHAR) NOT NULL, "
                + "\"ENTITY_TYPE\" VARCHAR(128 CHAR) NOT NULL, "
                + "\"SHARD_NO\" INTEGER NOT NULL, "
                + "\"TABLE_NAME\" VARCHAR(128 CHAR) NOT NULL, "
                + "\"STATUS\" VARCHAR(16 CHAR) NOT NULL, "
                + "\"ROW_THRESHOLD\" BIGINT NOT NULL, "
                + "\"BYTE_THRESHOLD\" BIGINT NOT NULL, "
                + "\"ROW_COUNT\" BIGINT DEFAULT 0 NOT NULL, "
                + "\"DATA_BYTES\" BIGINT DEFAULT 0 NOT NULL, "
                + "\"OBJECT_COUNT\" INTEGER DEFAULT 0 NOT NULL, "
                + "\"ERROR_MSG\" VARCHAR(1000 CHAR), "
                + "\"CREATE_TIME\" DATETIME(6) DEFAULT SYSDATE NOT NULL, "
                + "\"UPDATE_TIME\" DATETIME(6) DEFAULT SYSDATE NOT NULL, "
                + "NOT CLUSTER PRIMARY KEY(\"ID\")"
                + ") STORAGE(ON " + ts + ", CLUSTERBTR)");

        ddls.add("CREATE UNIQUE INDEX " + qualifyTable(schema, "UK_SHARD_REG_ENTITY_NO")
                + " ON " + regTable + " (\"ENTITY_TYPE\" ASC, \"SHARD_NO\" ASC) STORAGE(ON " + ts + ", CLUSTERBTR)");
        ddls.add("CREATE UNIQUE INDEX " + qualifyTable(schema, "UK_SHARD_REG_TABLE_NAME")
                + " ON " + regTable + " (\"TABLE_NAME\" ASC) STORAGE(ON " + ts + ", CLUSTERBTR)");
        ddls.add("CREATE INDEX " + qualifyTable(schema, "IDX_SHARD_REG_ENTITY_STATUS")
                + " ON " + regTable + " (\"ENTITY_TYPE\" ASC, \"STATUS\" ASC, \"SHARD_NO\" DESC) STORAGE(ON " + ts + ", CLUSTERBTR)");

        ddls.add("CREATE TABLE " + routeTable + " ("
                + "\"ID\" VARCHAR(64 CHAR) NOT NULL, "
                + "\"ENTITY_TYPE\" VARCHAR(128 CHAR) NOT NULL, "
                + "\"OBJECT_ID\" VARCHAR(256 CHAR) NOT NULL, "
                + "\"SHARD_NO\" INTEGER NOT NULL, "
                + "\"TABLE_NAME\" VARCHAR(128 CHAR) NOT NULL, "
                + "\"STATUS\" VARCHAR(16 CHAR) NOT NULL, "
                + "\"ESTIMATED_ROWS\" BIGINT DEFAULT 0 NOT NULL, "
                + "\"CREATE_TIME\" DATETIME(6) DEFAULT SYSDATE NOT NULL, "
                + "\"UPDATE_TIME\" DATETIME(6) DEFAULT SYSDATE NOT NULL, "
                + "NOT CLUSTER PRIMARY KEY(\"ID\")"
                + ") STORAGE(ON " + ts + ", CLUSTERBTR)");

        ddls.add("CREATE UNIQUE INDEX " + qualifyTable(schema, "UK_SHARD_ROUTE_ENTITY_OBJ")
                + " ON " + routeTable + " (\"ENTITY_TYPE\" ASC, \"OBJECT_ID\" ASC) STORAGE(ON " + ts + ", CLUSTERBTR)");
        ddls.add("CREATE INDEX " + qualifyTable(schema, "IDX_SHARD_ROUTE_ENTITY_TABLE")
                + " ON " + routeTable + " (\"ENTITY_TYPE\" ASC, \"TABLE_NAME\" ASC, \"STATUS\" ASC) STORAGE(ON " + ts + ", CLUSTERBTR)");
        ddls.add("CREATE INDEX " + qualifyTable(schema, "IDX_SHARD_ROUTE_ENTITY_STATUS")
                + " ON " + routeTable + " (\"ENTITY_TYPE\" ASC, \"STATUS\" ASC, \"UPDATE_TIME\" ASC) STORAGE(ON " + ts + ", CLUSTERBTR)");
        return ddls;
    }

    @Override
    public boolean tableExists(Connection conn, String schema, String tableName) throws SQLException {
        String sql = "SELECT COUNT(*) FROM ALL_TABLES WHERE OWNER = ? AND TABLE_NAME = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema.toUpperCase(Locale.ROOT));
            ps.setString(2, tableName.toUpperCase(Locale.ROOT));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) > 0;
            }
        }
    }

    @Override
    public boolean indexExists(Connection conn, String schema, String tableName, String indexName) throws SQLException {
        String sql = "SELECT COUNT(*) FROM ALL_INDEXES WHERE TABLE_OWNER = ? AND TABLE_NAME = ? AND INDEX_NAME = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema.toUpperCase(Locale.ROOT));
            ps.setString(2, tableName.toUpperCase(Locale.ROOT));
            ps.setString(3, indexName.toUpperCase(Locale.ROOT));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) > 0;
            }
        }
    }

    @Override
    public String buildCreateTableDdl(Connection conn, String schema, ShardTableRule rule,
                                      String physicalTableName) throws SQLException {
        if (!rule.isCloneDdlFromLogicTable() && rule.getCustomCreateTableDdl() != null
                && !rule.getCustomCreateTableDdl().isBlank()) {
            return rule.getCustomCreateTableDdl()
                    .replace("{schema}", schema.toUpperCase(Locale.ROOT))
                    .replace("{tableName}", physicalTableName.toUpperCase(Locale.ROOT));
        }

        // 通过 DM8 内置 SP_TABLEDEF 克隆逻辑模板表的精确列定义、类型长度、NOT NULL、主键与存储参数
        String templateDdl = fetchTableDef(conn, schema.toUpperCase(Locale.ROOT), rule.getLogicTableName());
        return rewriteTemplateDdl(templateDdl, schema.toUpperCase(Locale.ROOT),
                rule.getLogicTableName(), physicalTableName.toUpperCase(Locale.ROOT));
    }

    /**
     * 将 DM8 {@code SP_TABLEDEF} 返回的建表语句改写为目标物理分表建表语句（单元测试可直接调用验证）。
     */
    public String rewriteTemplateDdl(String templateDdl, String schema,
                                     String logicTableName, String physicalTableName) {
        if (templateDdl == null || templateDdl.isBlank()) {
            throw new IllegalStateException("未获取到 DM8 逻辑模板表 DDL: " + schema + "." + logicTableName);
        }
        String cleaned = templateDdl.trim();
        while (cleaned.endsWith(";")) {
            cleaned = cleaned.substring(0, cleaned.length() - 1).trim();
        }
        // 替换 CREATE TABLE "<SCHEMA>"."<LOGIC>" 为 CREATE TABLE "<SCHEMA>"."<PHYSICAL>"
        Pattern createHeader = Pattern.compile(
                "(?i)(CREATE\\s+TABLE\\s+(?:\"?[A-Za-z0-9_$#]+\"?\\s*\\.\\s*)?\"?)"
                        + Pattern.quote(logicTableName) + "(\"?\\s*\\()");
        Matcher matcher = createHeader.matcher(cleaned);
        if (!matcher.find()) {
            throw new IllegalStateException("无法识别 DM8 模板表 DDL 表头: " + cleaned);
        }
        String replaced = matcher.replaceFirst(Matcher.quoteReplacement(
                matcher.group(1) + physicalTableName + matcher.group(2)));
        // 剥离显式命名的 CONSTRAINT 名称，防止多张分表间约束名冲突
        return CONSTRAINT_NAME_PATTERN.matcher(replaced).replaceAll("");
    }

    private String fetchTableDef(Connection conn, String schema, String logicTableName) throws SQLException {
        String sql = "SELECT SP_TABLEDEF(?, ?) FROM DUAL";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema);
            ps.setString(2, logicTableName);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return rs.getString(1);
                }
            }
        }
        throw new IllegalStateException("DM8 SP_TABLEDEF 未返回模板表结构: " + schema + "." + logicTableName);
    }

    @Override
    public String buildCreateIndexDdl(String schema, String physicalTableName,
                                      String indexName, ShardIndexSpec indexSpec) {
        String cols = indexSpec.getColumns().stream()
                .map(c -> quoteIdentifier(c) + " ASC")
                .collect(Collectors.joining(", "));
        String uniqueKeyword = indexSpec.isUnique() ? "UNIQUE " : "";
        return "CREATE " + uniqueKeyword + "INDEX " + qualifyTable(schema, indexName)
                + " ON " + qualifyTable(schema, physicalTableName)
                + " (" + cols + ") STORAGE(ON " + quoteIdentifier(schema) + ", CLUSTERBTR)";
    }

    @Override
    public long queryTableUsedBytes(Connection conn, String schema, String physicalTableName) throws SQLException {
        String sql = "SELECT TABLE_USED_SPACE(?, ?) * PAGE() FROM DUAL";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema.toUpperCase(Locale.ROOT));
            ps.setString(2, physicalTableName.toUpperCase(Locale.ROOT));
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
                + " WHERE " + where + " AND ROWNUM <= " + batchSize;
    }

    @Override
    public String currentTimestampExpr() {
        return "SYSDATE";
    }
}
