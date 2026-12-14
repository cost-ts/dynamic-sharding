package com.dynamic.sharding.starter;

import com.dynamic.sharding.core.dao.ShardDaoTemplate;
import com.dynamic.sharding.core.model.ShardIndexSpec;
import com.dynamic.sharding.core.model.ShardKey;
import com.dynamic.sharding.core.model.ShardTableRule;
import com.dynamic.sharding.core.service.ShardRouteService;
import com.dynamic.sharding.core.spi.ShardDatabaseDialect;
import com.dynamic.sharding.starter.annotation.ShardRoute;
import com.dynamic.sharding.starter.annotation.ShardRouteMode;
import com.dynamic.sharding.starter.autoconfigure.DynamicShardingAutoConfiguration;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;
import org.apache.ibatis.session.SqlSessionFactory;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.SqlSessionFactoryBean;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.aop.AopAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(
        classes = StarterAutoConfigAndAopTest.TestAppConfig.class,
        properties = {
                "dynamic-sharding.enabled=true",
                "dynamic-sharding.auto-init-meta-tables=true",
                "dynamic-sharding.fail-on-missing-context=true",
                "dynamic-sharding.auto-route-from-sql-params=true",
                "dynamic-sharding.schema=PUBLIC",
                "dynamic-sharding.tables.BIZ_DETAIL.sharding-columns[0]=AREA_ID",
                "dynamic-sharding.tables.BIZ_DETAIL.sharding-columns[1]=BIZ_YEAR",
                "dynamic-sharding.tables.BIZ_DETAIL.sharding-columns[2]=CASE_ID",
                "dynamic-sharding.tables.BIZ_DETAIL.row-threshold=2",
                "dynamic-sharding.tables.BIZ_DETAIL.indexes[0].name-suffix=IDX_KEY",
                "dynamic-sharding.tables.BIZ_DETAIL.indexes[0].columns[0]=AREA_ID",
                "dynamic-sharding.tables.BIZ_DETAIL.indexes[0].columns[1]=BIZ_YEAR",
                "dynamic-sharding.tables.BIZ_DETAIL.indexes[0].columns[2]=CASE_ID"
        }
)
class StarterAutoConfigAndAopTest {

    @Autowired
    private BizDetailService bizDetailService;

    @Autowired
    private BizDetailMapper bizDetailMapper;

    @Autowired
    private ShardRouteService shardRouteService;

    @Autowired
    private ShardDaoTemplate shardDaoTemplate;

    @Test
    void testAllFourRoutingTiersEndToEnd() {
        // 1. 不存在路由时 @ShardRoute(READ_ONLY) 直接返回空集合，不穿透旧表
        assertTrue(bizDetailService.queryValues("YN", 2027, "CASE_NONE").isEmpty());

        // 2. [Level 1] @ShardRoute(ENSURE_ACTIVE) 写入第 1 个 3 列对象（2 行 -> 触水位封表并自动扩容）
        bizDetailService.saveRows("YN", 2027, "CASE_01", List.of("v1", "v2"));
        assertEquals("BIZ_DETAIL_000",
                shardRouteService.findExistingTable("BIZ_DETAIL", ShardKey.of("YN", 2027, "CASE_01")).orElseThrow());

        // 3. [Level 2] ShardDaoTemplate 反射 DAO/DO：混合 2 个新对象批量写入（零手写表名与分表键提取）
        assertEquals("BIZ_DETAIL", shardDaoTemplate.resolveLogicTable(bizDetailMapper));
        List<BizDetailDO> batch = List.of(
                new BizDetailDO("id-10", "YN", "2027", "CASE_02", "v3"),
                new BizDetailDO("id-11", "GD", "2028", "CASE_03", "v4"));
        shardDaoTemplate.saveBatch(bizDetailMapper, batch, (dao, rows) -> rows.forEach(dao::insertEntity));
        assertEquals("BIZ_DETAIL_001",
                shardRouteService.findExistingTable("BIZ_DETAIL", ShardKey.of("YN", 2027, "CASE_02")).orElseThrow());

        // 4. [Level 2] updateBatchById（SQL 仅含 WHERE ID = ?，完全靠反射内存 DO 提取 3 列分表键分组路由！）
        List<BizDetailDO> toUpdate = List.of(
                new BizDetailDO("id-10", "YN", "2027", "CASE_02", "v3-updated"),
                new BizDetailDO("id-11", "GD", "2028", "CASE_03", "v4-updated"));
        shardDaoTemplate.updateBatchById(bizDetailMapper, toUpdate, (dao, rows) -> rows.forEach(dao::updatePayloadById));

        // 5. [Level 3] 零改动老查询：直接裸调 bizDetailMapper（不加 @ShardRoute、不绑上下文），拦截器自动从 WHERE 参数路由！
        assertEquals(List.of("v1", "v2"), bizDetailMapper.selectValues("YN", "2027", "CASE_01"));
        assertEquals(List.of("v3-updated"), bizDetailMapper.selectValues("YN", "2027", "CASE_02"));
        assertEquals(List.of("v4-updated"), bizDetailMapper.selectValues("GD", "2028", "CASE_03"));
        // 查不存在对象时自动落带索引 ACTIVE 分表，安全返回空/0，绝不穿透旧表
        assertEquals(0L, bizDetailMapper.countByKey("YN", "2027", "NON_EXISTENT"));

        // 6. [Level 2] 跨物理分表聚合查询（queryByKeys + 多列前缀 queryByKeyPrefix）
        List<String> multi = shardDaoTemplate.queryByKeys(bizDetailMapper,
                List.of(ShardKey.of("YN", 2027, "CASE_01"), ShardKey.of("YN", 2027, "CASE_02")),
                (dao, keys) -> keys.stream()
                        .flatMap(k -> dao.selectValues(k.getValues().get(0), k.getValues().get(1), k.getValues().get(2)).stream())
                        .toList());
        assertEquals(List.of("v1", "v2", "v3-updated"), multi);

        List<String> yn2027All = shardDaoTemplate.queryByKeyPrefix(bizDetailMapper, List.of("YN", "2027"),
                dao -> dao.selectValuesByAreaYear("YN", "2027"));
        assertTrue(yn2027All.containsAll(List.of("v1", "v2", "v3-updated")));
        assertFalse(yn2027All.contains("v4-updated"));

        // 7. [Level 2] 安全删除闭环（RELEASING -> 逐表删 -> RETIRED）
        long deleted = shardDaoTemplate.deleteByKeys(bizDetailMapper,
                List.of(ShardKey.of("GD", 2028, "CASE_03")),
                (dao, keys) -> keys.stream()
                        .mapToLong(k -> dao.deleteByKey(k.getValues().get(0), k.getValues().get(1), k.getValues().get(2)))
                        .sum());
        assertEquals(1L, deleted);

        // 8. [Level 4] Fail-Fast 兜底：无任何分表键的全表扫描依然抛异常拦截！
        RuntimeException ex = assertThrows(RuntimeException.class, () -> bizDetailMapper.selectAllUnsafe());
        assertTrue(ex.getMessage().contains("ShardRouteContext")
                || (ex.getCause() != null && ex.getCause().getMessage().contains("ShardRouteContext")));
    }

    public interface GenericDao<T> {
    }

    public static class BizDetailDO {
        private String id;
        private String areaId;
        private String bizYear;
        private String caseId;
        private String payload;

        public BizDetailDO() {
        }

        public BizDetailDO(String id, String areaId, String bizYear, String caseId, String payload) {
            this.id = id;
            this.areaId = areaId;
            this.bizYear = bizYear;
            this.caseId = caseId;
            this.payload = payload;
        }

        public String getId() { return id; }
        public String getAreaId() { return areaId; }
        public String getBizYear() { return bizYear; }
        public String getCaseId() { return caseId; }
        public String getPayload() { return payload; }
    }

    public interface BizDetailMapper extends GenericDao<BizDetailDO> {
        @Insert("INSERT INTO BIZ_DETAIL (ID, AREA_ID, BIZ_YEAR, CASE_ID, PAYLOAD) VALUES (#{id}, #{areaId}, #{bizYear}, #{caseId}, #{payload})")
        int insert(@Param("id") String id,
                   @Param("areaId") String areaId,
                   @Param("bizYear") String bizYear,
                   @Param("caseId") String caseId,
                   @Param("payload") String payload);

        @Insert("INSERT INTO BIZ_DETAIL (ID, AREA_ID, BIZ_YEAR, CASE_ID, PAYLOAD) VALUES (#{id}, #{areaId}, #{bizYear}, #{caseId}, #{payload})")
        int insertEntity(BizDetailDO entity);

        @Update("UPDATE BIZ_DETAIL SET PAYLOAD = #{payload} WHERE ID = #{id}")
        int updatePayloadById(BizDetailDO entity);

        @Select("SELECT PAYLOAD FROM BIZ_DETAIL WHERE AREA_ID = #{areaId} AND BIZ_YEAR = #{bizYear} AND CASE_ID = #{caseId} ORDER BY PAYLOAD")
        List<String> selectValues(@Param("areaId") String areaId,
                                  @Param("bizYear") String bizYear,
                                  @Param("caseId") String caseId);

        @Select("SELECT COUNT(*) FROM BIZ_DETAIL WHERE AREA_ID = #{areaId} AND BIZ_YEAR = #{bizYear} AND CASE_ID = #{caseId}")
        long countByKey(@Param("areaId") String areaId,
                        @Param("bizYear") String bizYear,
                        @Param("caseId") String caseId);

        @Select("SELECT PAYLOAD FROM BIZ_DETAIL WHERE AREA_ID = #{areaId} AND BIZ_YEAR = #{bizYear} ORDER BY PAYLOAD")
        List<String> selectValuesByAreaYear(@Param("areaId") String areaId, @Param("bizYear") String bizYear);

        @Delete("DELETE FROM BIZ_DETAIL WHERE AREA_ID = #{areaId} AND BIZ_YEAR = #{bizYear} AND CASE_ID = #{caseId}")
        int deleteByKey(@Param("areaId") String areaId,
                        @Param("bizYear") String bizYear,
                        @Param("caseId") String caseId);

        @Select("SELECT PAYLOAD FROM BIZ_DETAIL")
        List<String> selectAllUnsafe();
    }

    @Service
    public static class BizDetailService {
        private final BizDetailMapper mapper;

        public BizDetailService(BizDetailMapper mapper) {
            this.mapper = mapper;
        }

        @ShardRoute(
                table = "BIZ_DETAIL",
                keys = {"#areaId", "#bizYear", "#caseId"},
                mode = ShardRouteMode.ENSURE_ACTIVE,
                estimatedRows = "#payloads.size()"
        )
        public void saveRows(String areaId, int bizYear, String caseId, List<String> payloads) {
            int i = 0;
            for (String p : payloads) {
                mapper.insert(caseId + "-" + (i++), areaId, String.valueOf(bizYear), caseId, p);
            }
        }

        @ShardRoute(table = "BIZ_DETAIL", keys = {"#areaId", "#bizYear", "#caseId"}, mode = ShardRouteMode.READ_ONLY)
        public List<String> queryValues(String areaId, int bizYear, String caseId) {
            return mapper.selectValues(areaId, String.valueOf(bizYear), caseId);
        }
    }

    @Configuration
    @ImportAutoConfiguration({AopAutoConfiguration.class, DynamicShardingAutoConfiguration.class})
    @MapperScan(basePackageClasses = BizDetailMapper.class)
    static class TestAppConfig {

        @Bean(destroyMethod = "close")
        DataSource dataSource() throws SQLException {
            HikariConfig cfg = new HikariConfig();
            cfg.setJdbcUrl("jdbc:h2:mem:ds_starter_aop_v2;MODE=MySQL;DATABASE_TO_UPPER=TRUE;DB_CLOSE_DELAY=-1");
            cfg.setUsername("sa");
            cfg.setPassword("");
            HikariDataSource ds = new HikariDataSource(cfg);
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE IF NOT EXISTS BIZ_DETAIL (ID VARCHAR(64) PRIMARY KEY, AREA_ID VARCHAR(32), BIZ_YEAR VARCHAR(8), CASE_ID VARCHAR(32), PAYLOAD VARCHAR(64))");
            }
            return ds;
        }

        @Bean
        SqlSessionFactory sqlSessionFactory(DataSource dataSource) throws Exception {
            SqlSessionFactoryBean factoryBean = new SqlSessionFactoryBean();
            factoryBean.setDataSource(dataSource);
            return factoryBean.getObject();
        }

        @Bean
        BizDetailService bizDetailService(BizDetailMapper mapper) {
            return new BizDetailService(mapper);
        }

        @Bean
        ShardDatabaseDialect testH2Dialect() {
            return new ShardDatabaseDialect() {
                @Override
                public String dialectName() {
                    return "h2";
                }

                @Override
                public boolean supports(String jdbcUrl, String databaseProductName) {
                    return true;
                }

                @Override
                public String quoteIdentifier(String identifier) {
                    return "\"" + identifier.trim().toUpperCase(Locale.ROOT) + "\"";
                }

                @Override
                public String resolveSchemaName(DataSource dataSource, String configuredSchema) {
                    return "PUBLIC";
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
                    return 512L;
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
            };
        }
    }
}
