package com.dynamic.sharding.core;

import com.dynamic.sharding.core.context.ShardRouteContext;
import com.dynamic.sharding.core.ddl.ShardTableDdlExecutor;
import com.dynamic.sharding.core.metadata.ShardMetadataRepository;
import com.dynamic.sharding.core.model.ShardIndexSpec;
import com.dynamic.sharding.core.model.ShardKey;
import com.dynamic.sharding.core.model.ShardMigrationReport;
import com.dynamic.sharding.core.model.ShardTableRegistryRecord;
import com.dynamic.sharding.core.model.ShardTableRule;
import com.dynamic.sharding.core.model.ShardTableStatus;
import com.dynamic.sharding.core.registry.ShardRuleRegistry;
import com.dynamic.sharding.core.service.ShardDataWriter;
import com.dynamic.sharding.core.service.ShardMigrationService;
import com.dynamic.sharding.core.service.ShardRouteService;
import com.dynamic.sharding.core.spi.LocalReentrantShardLockProvider;
import com.dynamic.sharding.core.spi.PhysicalDataSourceProvider;
import com.dynamic.sharding.core.spi.ShardDatabaseDialect;
import com.dynamic.sharding.core.spi.ShardingMetadataRefresher;
import com.dynamic.sharding.core.sql.ShardSqlRewriter;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class DynamicShardingCoreTest {

    @Test
    void testSingleAndCompositeShardKeyCodec() {
        ShardKey single = ShardKey.of("2108030673724899328");
        assertEquals("2108030673724899328", single.getEncoded());
        assertEquals(single, ShardKey.decode(single.getEncoded(), 1));

        // 含特殊字符 | 和 % 的 3 列联合分表键编码与无损还原
        ShardKey composite = ShardKey.of("YN|NORTH", "2027%A", "CASE_001");
        assertEquals("YN%7CNORTH|2027%25A|CASE_001", composite.getEncoded());
        assertEquals(composite, ShardKey.decode(composite.getEncoded(), 3));

        String prefix = ShardKey.encodePrefix(List.of("YN|NORTH", "2027%A"));
        assertTrue(composite.getEncoded().startsWith(prefix));
    }

    @Test
    void testSqlRewriterSafetyAndMultiTable() {
        String sql = "SELECT a.id, 'SCENE_REPO_INFO' AS literal_name /* FROM SCENE_REPO_INFO */ "
                + "FROM \"MTMS\".\"SCENE_REPO_INFO\" a "
                + "JOIN CASE_SCENE_REPO_INFO b ON a.id = b.id "
                + "-- UPDATE SCENE_REPO_INFO\n"
                + "WHERE a.scene_repo_id = ?";
        Set<String> registered = Set.of("SCENE_REPO_INFO", "CASE_SCENE_REPO_INFO");
        Set<String> found = ShardSqlRewriter.findReferencedTables(sql, registered);
        assertEquals(Set.of("SCENE_REPO_INFO", "CASE_SCENE_REPO_INFO"), found);

        String rewritten = ShardSqlRewriter.rewrite(sql, Map.of(
                "SCENE_REPO_INFO", "SCENE_REPO_INFO_002",
                "CASE_SCENE_REPO_INFO", "CASE_SCENE_REPO_INFO_005"));
        assertTrue(rewritten.contains("\"MTMS\".\"SCENE_REPO_INFO_002\""));
        assertTrue(rewritten.contains("JOIN CASE_SCENE_REPO_INFO_005 b"));
        assertTrue(rewritten.contains("'SCENE_REPO_INFO'"));
        assertTrue(rewritten.contains("/* FROM SCENE_REPO_INFO */"));
    }

    @Test
    void testRouteContextNestedAndAsyncPropagation() throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try (ShardRouteContext.Scope s1 = ShardRouteContext.bind("T_A", "T_A_000");
             ShardRouteContext.Scope s2 = ShardRouteContext.bind("T_B", "T_B_003")) {
            assertEquals("T_A_000", ShardRouteContext.getPhysicalTable("t_a"));
            assertEquals("T_B_003", ShardRouteContext.getPhysicalTable("T_B"));

            try (ShardRouteContext.Scope nested = ShardRouteContext.bind("T_A", "T_A_001")) {
                assertEquals("T_A_001", ShardRouteContext.getPhysicalTable("T_A"));
                String asyncTable = CompletableFuture.supplyAsync(
                        ShardRouteContext.wrap(() -> ShardRouteContext.getPhysicalTable("T_A")), pool).get();
                assertEquals("T_A_001", asyncTable);
            }
            assertEquals("T_A_000", ShardRouteContext.getPhysicalTable("T_A"));
        } finally {
            pool.shutdownNow();
        }
        assertNull(ShardRouteContext.getPhysicalTable("T_A"));
    }

    @Test
    void testCompositeKeyEndToEndMigrationPrefixLookupAndReclaimOnH2() throws Exception {
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:h2:mem:ds_core_e2e;MODE=MySQL;DATABASE_TO_UPPER=TRUE;DB_CLOSE_DELAY=-1");
        cfg.setUsername("sa");
        cfg.setPassword("");
        try (HikariDataSource ds = new HikariDataSource(cfg)) {
            ShardDatabaseDialect h2Dialect = new H2TestDialect();
            PhysicalDataSourceProvider provider = () -> ds;
            ShardTableRule rule = ShardTableRule.builder("ORDER_DETAIL")
                    .shardingColumns(List.of("AREA_ID", "BIZ_YEAR", "CASE_ID"))
                    .rowThreshold(3L)
                    .byteThreshold(Long.MAX_VALUE)
                    .masterTable("ORDER_MASTER")
                    .indexes(List.of(new ShardIndexSpec("IDX_KEY", false, List.of("AREA_ID", "BIZ_YEAR", "CASE_ID"))))
                    .build();

            ShardRuleRegistry registry = new ShardRuleRegistry(List.of(rule));
            ShardMetadataRepository metaRepo = new ShardMetadataRepository(provider, h2Dialect);
            ShardTableDdlExecutor ddlExecutor = new ShardTableDdlExecutor(provider, h2Dialect, ShardingMetadataRefresher.NO_OP, "PUBLIC");
            ShardRouteService routeService = new ShardRouteService(registry, metaRepo, ddlExecutor, new LocalReentrantShardLockProvider(), () -> true);
            ShardMigrationService migrationService = new ShardMigrationService(registry, provider, metaRepo, ddlExecutor, routeService);
            ShardDataWriter writer = new ShardDataWriter(routeService);

            // 1. 初始化元表、主表与逻辑源表
            metaRepo.ensureMetaTablesInitialized("PUBLIC");
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE \"PUBLIC\".\"ORDER_MASTER\" (\"AREA_ID\" VARCHAR(32), \"BIZ_YEAR\" VARCHAR(8), \"CASE_ID\" VARCHAR(32))");
                st.execute("CREATE TABLE \"PUBLIC\".\"ORDER_DETAIL\" (\"ID\" VARCHAR(32) PRIMARY KEY, \"AREA_ID\" VARCHAR(32), \"BIZ_YEAR\" VARCHAR(8), \"CASE_ID\" VARCHAR(32), \"VAL\" INT)");
                // 3 个有效三元组对象（2行、2行、1行） + 1 个孤儿三元组对象（2行）
                st.execute("INSERT INTO ORDER_MASTER VALUES ('YN','2027','C1'), ('YN','2027','C2'), ('GD','2026','C3')");
                st.execute("INSERT INTO ORDER_DETAIL VALUES "
                        + "('1','YN','2027','C1',10), ('2','YN','2027','C1',20), "
                        + "('3','YN','2027','C2',30), ('4','YN','2027','C2',40), "
                        + "('5','GD','2026','C3',50), "
                        + "('6','ORPHAN','2025','X1',99), ('7','ORPHAN','2025','X1',99)");
            }

            // 2. 历史 FFD 装箱迁移（rowThreshold=3 -> 2+1=3 进 000 封表，2 进 001 ACTIVE）
            ShardMigrationReport mig = migrationService.migrate("ORDER_DETAIL", false);
            assertEquals(3, mig.getMigratedObjectCount());
            assertEquals(5L, mig.getTotalMigratedRows());
            assertEquals(1, mig.getOrphanObjectCount());
            assertEquals(2L, mig.getOrphanRowCount());

            ShardMigrationReport ver = migrationService.verify("ORDER_DETAIL");
            assertTrue(ver.isConsistent(), "验证应零差异: " + ver.getMismatchDetails());
            assertEquals(3, ver.getMigratedObjectCount());
            assertEquals(5L, ver.getTotalMigratedRows());

            // 3. 三列联合分表键的前缀反查（仅传 AREA_ID='YN' 与 BIZ_YEAR='2027'）
            Set<String> yn2027Tables = routeService.resolvePhysicalTablesByKeyPrefix("ORDER_DETAIL", List.of("YN", "2027"));
            assertFalse(yn2027Tables.isEmpty());
            assertTrue(yn2027Tables.contains("ORDER_DETAIL_000"));
            assertTrue(yn2027Tables.contains("ORDER_DETAIL_001"));

            Set<String> gdTables = routeService.resolvePhysicalTablesByKeyPrefix("ORDER_DETAIL", List.of("GD"));
            assertEquals(Set.of("ORDER_DETAIL_000"), gdTables);

            // 4. 通过 ShardDataWriter 写入新复合键对象并触发自动扩容
            ShardKey newKey = ShardKey.of("YN", "2028", "C4");
            writer.writeGrouped("ORDER_DETAIL", List.of("8", "9"), id -> newKey, batch -> {
                String tbl = ShardRouteContext.getPhysicalTable("ORDER_DETAIL");
                try (Connection conn = ds.getConnection();
                     PreparedStatement ps = conn.prepareStatement("INSERT INTO \"PUBLIC\".\"" + tbl + "\" VALUES (?,'YN','2028','C4',100)")) {
                    for (String id : batch) {
                        ps.setString(1, id);
                        ps.executeUpdate();
                    }
                } catch (SQLException ex) {
                    throw new RuntimeException(ex);
                }
            });
            assertEquals(2L, ddlExecutor.countObjectRowsInPhysicalTable(rule, routeService.findExistingTable("ORDER_DETAIL", newKey).orElseThrow(), newKey));

            // 5. 将 000 表上的两个对象标记 RELEASING -> 补偿清理 -> RETIRED -> 物理 DROP 回收空封存分表
            List<ShardKey> keysIn000 = List.of(ShardKey.of("YN", "2027", "C1"), ShardKey.of("GD", "2026", "C3"));
            routeService.markReleasing("ORDER_DETAIL", keysIn000);
            int retired = migrationService.compensateReleasingRoutes("ORDER_DETAIL");
            assertEquals(2, retired);

            List<String> dropped = routeService.reclaimEmptySealedTables("ORDER_DETAIL");
            assertEquals(List.of("ORDER_DETAIL_000"), dropped);
            assertFalse(ddlExecutor.physicalTableExists("ORDER_DETAIL_000"));
            ShardTableRegistryRecord rec000 = metaRepo.findAllTables("ORDER_DETAIL").stream()
                    .filter(r -> "ORDER_DETAIL_000".equals(r.getTableName())).findFirst().orElseThrow();
            assertEquals(ShardTableStatus.RETIRED, rec000.getStatus());
        }
    }

    /** 仅用于单测的轻量 H2 方言实现 */
    static class H2TestDialect implements ShardDatabaseDialect {
        @Override
        public String dialectName() {
            return "h2";
        }

        @Override
        public boolean supports(String jdbcUrl, String databaseProductName) {
            return jdbcUrl != null && jdbcUrl.startsWith("jdbc:h2:");
        }

        @Override
        public String quoteIdentifier(String identifier) {
            return "\"" + identifier.trim().toUpperCase(Locale.ROOT) + "\"";
        }

        @Override
        public String resolveSchemaName(DataSource dataSource, String configuredSchema) {
            return configuredSchema == null || configuredSchema.isBlank() ? "PUBLIC" : configuredSchema.toUpperCase(Locale.ROOT);
        }

        @Override
        public List<String> buildMetaTableInitDdls(String schema) {
            return List.of(
                    "CREATE TABLE IF NOT EXISTS SHARD_TABLE_REGISTRY ("
                            + "ID VARCHAR(64) PRIMARY KEY, ENTITY_TYPE VARCHAR(128) NOT NULL, SHARD_NO INT NOT NULL, "
                            + "TABLE_NAME VARCHAR(128) NOT NULL, STATUS VARCHAR(16) NOT NULL, "
                            + "ROW_THRESHOLD BIGINT NOT NULL, BYTE_THRESHOLD BIGINT NOT NULL, "
                            + "ROW_COUNT BIGINT DEFAULT 0 NOT NULL, DATA_BYTES BIGINT DEFAULT 0 NOT NULL, "
                            + "OBJECT_COUNT INT DEFAULT 0 NOT NULL, ERROR_MSG VARCHAR(1000), "
                            + "CREATE_TIME TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL, "
                            + "UPDATE_TIME TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL)",
                    "CREATE TABLE IF NOT EXISTS SHARD_OBJECT_ROUTE ("
                            + "ID VARCHAR(64) PRIMARY KEY, ENTITY_TYPE VARCHAR(128) NOT NULL, OBJECT_ID VARCHAR(256) NOT NULL, "
                            + "SHARD_NO INT NOT NULL, TABLE_NAME VARCHAR(128) NOT NULL, STATUS VARCHAR(16) NOT NULL, "
                            + "ESTIMATED_ROWS BIGINT DEFAULT 0 NOT NULL, "
                            + "CREATE_TIME TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL, "
                            + "UPDATE_TIME TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL)"
            );
        }

        @Override
        public boolean tableExists(Connection conn, String schema, String tableName) throws SQLException {
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?")) {
                ps.setString(1, schema.toUpperCase(Locale.ROOT));
                ps.setString(2, tableName.toUpperCase(Locale.ROOT));
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() && rs.getInt(1) > 0;
                }
            }
        }

        @Override
        public boolean indexExists(Connection conn, String schema, String tableName, String indexName) throws SQLException {
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT COUNT(*) FROM INFORMATION_SCHEMA.INDEXES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = ?")) {
                ps.setString(1, schema.toUpperCase(Locale.ROOT));
                ps.setString(2, tableName.toUpperCase(Locale.ROOT));
                ps.setString(3, indexName.toUpperCase(Locale.ROOT));
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() && rs.getInt(1) > 0;
                }
            }
        }

        @Override
        public String buildCreateTableDdl(Connection conn, String schema, ShardTableRule rule, String physicalTableName) {
            return "CREATE TABLE " + qualifyTable(schema, physicalTableName)
                    + " AS SELECT * FROM " + qualifyTable(schema, rule.getLogicTableName()) + " WHERE 1 = 0";
        }

        @Override
        public String buildCreateIndexDdl(String schema, String physicalTableName, String indexName, ShardIndexSpec indexSpec) {
            String cols = indexSpec.getColumns().stream().map(this::quoteIdentifier).collect(Collectors.joining(", "));
            return "CREATE " + (indexSpec.isUnique() ? "UNIQUE " : "") + "INDEX " + quoteIdentifier(indexName)
                    + " ON " + qualifyTable(schema, physicalTableName) + " (" + cols + ")";
        }

        @Override
        public long queryTableUsedBytes(Connection conn, String schema, String physicalTableName) {
            return 1024L;
        }

        @Override
        public String buildBatchDeleteSql(String schema, String physicalTableName, List<String> shardingColumns, int batchSize) {
            String where = shardingColumns.stream().map(c -> quoteIdentifier(c) + " = ?").collect(Collectors.joining(" AND "));
            return "DELETE FROM " + qualifyTable(schema, physicalTableName) + " WHERE " + where + " LIMIT " + batchSize;
        }

        @Override
        public String currentTimestampExpr() {
            return "CURRENT_TIMESTAMP";
        }
    }
}
