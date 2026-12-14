package com.dynamic.sharding.dialect.dm8;

import com.dynamic.sharding.core.model.ShardIndexSpec;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class Dm8ShardDialectTest {

    private final Dm8ShardDialect dialect = new Dm8ShardDialect();

    @Test
    void testSupportsAndTemplateDdlCloneRewrite() {
        assertTrue(dialect.supports("jdbc:dm://127.0.0.1:5236/DEMO", "DM DBMS"));
        assertFalse(dialect.supports("jdbc:mysql://127.0.0.1:3306/demo", "MySQL"));

        String spTableDef = "CREATE TABLE \"APP_SCHEMA\".\"CASE_ALG_RS_UNIT_RESERVE\" (\n"
                + "\"ID\" VARCHAR(64 CHAR) NOT NULL,\n"
                + "\"CASE_ID\" VARCHAR(64 CHAR) NOT NULL,\n"
                + "\"VAL\" CLOB,\n"
                + "CONSTRAINT \"CONS_PK_12345\" NOT CLUSTER PRIMARY KEY(\"ID\")\n"
                + ") STORAGE(ON \"APP_SCHEMA\", CLUSTERBTR);";

        String cloned = dialect.rewriteTemplateDdl(
                spTableDef, "APP_SCHEMA", "CASE_ALG_RS_UNIT_RESERVE", "CASE_ALG_RS_UNIT_RESERVE_000");
        assertTrue(cloned.contains("CREATE TABLE \"APP_SCHEMA\".\"CASE_ALG_RS_UNIT_RESERVE_000\" ("));
        assertFalse(cloned.contains("CONS_PK_12345"));
        assertTrue(cloned.contains("NOT CLUSTER PRIMARY KEY(\"ID\")"));
        assertFalse(cloned.endsWith(";"));
    }

    @Test
    void testIndexAndBatchDeleteAndMetaDdls() {
        ShardIndexSpec idx = new ShardIndexSpec("UK_KEY", true, List.of("AREA_ID", "BIZ_YEAR", "CASE_ID"));
        String idxDdl = dialect.buildCreateIndexDdl(
                "APP_SCHEMA", "ORDER_DETAIL_000", idx.buildPhysicalIndexName("ORDER_DETAIL_000"), idx);
        assertEquals(
                "CREATE UNIQUE INDEX \"APP_SCHEMA\".\"ORDER_DETAIL_000_UK_KEY\" ON \"APP_SCHEMA\".\"ORDER_DETAIL_000\" "
                        + "(\"AREA_ID\" ASC, \"BIZ_YEAR\" ASC, \"CASE_ID\" ASC) STORAGE(ON \"APP_SCHEMA\", CLUSTERBTR)",
                idxDdl);

        String delSql = dialect.buildBatchDeleteSql("APP_SCHEMA", "ORDER_DETAIL_000", List.of("AREA_ID", "CASE_ID"), 2000);
        assertEquals(
                "DELETE FROM \"APP_SCHEMA\".\"ORDER_DETAIL_000\" WHERE \"AREA_ID\" = ? AND \"CASE_ID\" = ? AND ROWNUM <= 2000",
                delSql);

        List<String> metaDdls = dialect.buildMetaTableInitDdls("APP_SCHEMA");
        assertEquals(8, metaDdls.size());
        assertTrue(metaDdls.get(4).contains("VARCHAR(256 CHAR)"));
    }
}
