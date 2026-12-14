package com.dynamic.sharding.core.spi;

import com.dynamic.sharding.core.model.ShardIndexSpec;
import com.dynamic.sharding.core.model.ShardTableRule;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/**
 * 数据库方言抽象 SPI（用于屏蔽 DM8、MySQL 8 等数据库在 DDL 克隆、索引校验、表空间统计与批量删除上的差异）。
 */
public interface ShardDatabaseDialect {

    /** 方言名称（如 {@code dm8}、{@code mysql}） */
    String dialectName();

    /** 判断指定 JDBC URL 或数据库产品名是否匹配当前方言 */
    boolean supports(String jdbcUrl, String databaseProductName);

    /** 引用标识符（如 DM8 使用双引号 {@code "T"}，MySQL 使用反引号 {@code `T`}） */
    String quoteIdentifier(String identifier);

    /** 构造带 Schema 前缀的完整表名 */
    default String qualifyTable(String schema, String tableName) {
        if (schema == null || schema.isBlank()) {
            return quoteIdentifier(tableName);
        }
        return quoteIdentifier(schema) + "." + quoteIdentifier(tableName);
    }

    /** 解析当前连接对应的 Schema / Database 名 */
    String resolveSchemaName(DataSource dataSource, String configuredSchema) throws SQLException;

    /** 元数据表（{@code SHARD_TABLE_REGISTRY} 与 {@code SHARD_OBJECT_ROUTE}）初始化 DDL 语句列表 */
    List<String> buildMetaTableInitDdls(String schema);

    /** 判断物理表是否存在 */
    boolean tableExists(Connection conn, String schema, String tableName) throws SQLException;

    /** 判断指定索引是否存在 */
    boolean indexExists(Connection conn, String schema, String tableName, String indexName) throws SQLException;

    /**
     * 生成新物理分表的建表 DDL。
     * <p>若规则启用 {@code cloneDdlFromLogicTable=true}，则直接从逻辑模板表自动克隆结构；
     * 否则渲染规则中的 {@code customCreateTableDdl}。</p>
     */
    String buildCreateTableDdl(Connection conn, String schema, ShardTableRule rule, String physicalTableName) throws SQLException;

    /** 生成分表二级索引 DDL */
    String buildCreateIndexDdl(String schema, String physicalTableName, String indexName, ShardIndexSpec indexSpec);

    /** 毫秒级查询物理表总占用字节（含索引） */
    long queryTableUsedBytes(Connection conn, String schema, String physicalTableName) throws SQLException;

    /** 构造按单列或多列分表键批量删除（带上限）的 SQL */
    String buildBatchDeleteSql(String schema, String physicalTableName, List<String> shardingColumns, int batchSize);

    /** 构造 {@code DROP TABLE} 语句（用于清理已归档退役的空分表） */
    default String buildDropTableSql(String schema, String physicalTableName) {
        return "DROP TABLE " + qualifyTable(schema, physicalTableName);
    }

    /** 数据库当前时间 SQL 表达式（如 DM8 {@code SYSDATE}，MySQL {@code NOW(3)}） */
    String currentTimestampExpr();
}
