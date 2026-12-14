package com.dynamic.sharding.dialect.mysql;

import com.dynamic.sharding.core.model.ShardIndexSpec;
import com.dynamic.sharding.core.model.ShardTableRule;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class MySqlShardDialectTest {

    private final MySqlShardDialect dialect = new MySqlShardDialect();

    @Test
    void testSupportsAndCloneLikeDdl() {
        assertTrue(dialect.supports("jdbc:mysql://127.0.0.1:3306/app", "MySQL"));
        assertFalse(dialect.supports("jdbc:dm://127.0.0.1:5236/DEMO", "DM DBMS"));

        ShardTableRule rule = ShardTableRule.builder("ORDER_DETAIL")
                .shardingColumns(List.of("TENANT_ID", "BIZ_YEAR", "ORDER_ID"))
                .build();
        String createSql = dialect.buildCreateTableDdl(null, "app_db", rule, "ORDER_DETAIL_000");
        assertEquals("CREATE TABLE `app_db`.`ORDER_DETAIL_000` LIKE `app_db`.`ORDER_DETAIL`", createSql);

        ShardIndexSpec idx = new ShardIndexSpec("IDX_COMP", false, List.of("TENANT_ID", "BIZ_YEAR", "ORDER_ID"));
        String idxSql = dialect.buildCreateIndexDdl("app_db", "ORDER_DETAIL_000", idx.buildPhysicalIndexName("ORDER_DETAIL_000"), idx);
        assertEquals("CREATE INDEX `ORDER_DETAIL_000_IDX_COMP` ON `app_db`.`ORDER_DETAIL_000` (`TENANT_ID`, `BIZ_YEAR`, `ORDER_ID`)", idxSql);

        String delSql = dialect.buildBatchDeleteSql("app_db", "ORDER_DETAIL_000", List.of("TENANT_ID", "BIZ_YEAR", "ORDER_ID"), 1000);
        assertEquals("DELETE FROM `app_db`.`ORDER_DETAIL_000` WHERE `TENANT_ID` = ? AND `BIZ_YEAR` = ? AND `ORDER_ID` = ? LIMIT 1000", delSql);

        assertEquals(2, dialect.buildMetaTableInitDdls("app_db").size());
    }
}
