package com.dynamic.sharding.core.metadata;

import com.dynamic.sharding.core.model.ShardObjectRouteRecord;
import com.dynamic.sharding.core.model.ShardRouteStatus;
import com.dynamic.sharding.core.model.ShardTableRegistryRecord;
import com.dynamic.sharding.core.model.ShardTableStatus;
import com.dynamic.sharding.core.spi.PhysicalDataSourceProvider;
import com.dynamic.sharding.core.spi.ShardDatabaseDialect;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

/**
 * 动态分表元数据表（{@code SHARD_TABLE_REGISTRY} / {@code SHARD_OBJECT_ROUTE}）持久化仓储。
 *
 * <p>始终使用底层物理数据源独立短事务执行，不与业务大事务耦合。</p>
 */
@Slf4j
public class ShardMetadataRepository {

    private static final RowMapper<ShardTableRegistryRecord> REGISTRY_ROW_MAPPER = (rs, rowNum) -> {
        ShardTableRegistryRecord r = new ShardTableRegistryRecord();
        r.setId(rs.getString("ID"));
        r.setEntityType(rs.getString("ENTITY_TYPE"));
        r.setShardNo(rs.getInt("SHARD_NO"));
        r.setTableName(rs.getString("TABLE_NAME"));
        r.setStatus(ShardTableStatus.valueOf(rs.getString("STATUS")));
        r.setRowThreshold(rs.getLong("ROW_THRESHOLD"));
        r.setByteThreshold(rs.getLong("BYTE_THRESHOLD"));
        r.setRowCount(rs.getLong("ROW_COUNT"));
        r.setDataBytes(rs.getLong("DATA_BYTES"));
        r.setObjectCount(rs.getInt("OBJECT_COUNT"));
        r.setErrorMsg(rs.getString("ERROR_MSG"));
        r.setCreateTime(toLocalDateTime(rs.getTimestamp("CREATE_TIME")));
        r.setUpdateTime(toLocalDateTime(rs.getTimestamp("UPDATE_TIME")));
        return r;
    };

    private static final RowMapper<ShardObjectRouteRecord> ROUTE_ROW_MAPPER = (rs, rowNum) -> {
        ShardObjectRouteRecord r = new ShardObjectRouteRecord();
        r.setId(rs.getString("ID"));
        r.setEntityType(rs.getString("ENTITY_TYPE"));
        r.setObjectId(rs.getString("OBJECT_ID"));
        r.setShardNo(rs.getInt("SHARD_NO"));
        r.setTableName(rs.getString("TABLE_NAME"));
        r.setStatus(ShardRouteStatus.valueOf(rs.getString("STATUS")));
        r.setEstimatedRows(rs.getLong("ESTIMATED_ROWS"));
        r.setCreateTime(toLocalDateTime(rs.getTimestamp("CREATE_TIME")));
        r.setUpdateTime(toLocalDateTime(rs.getTimestamp("UPDATE_TIME")));
        return r;
    };

    private final PhysicalDataSourceProvider dataSourceProvider;
    private final ShardDatabaseDialect dialect;
    private volatile JdbcTemplate jdbcTemplate;

    public ShardMetadataRepository(PhysicalDataSourceProvider dataSourceProvider,
                                   ShardDatabaseDialect dialect) {
        this.dataSourceProvider = dataSourceProvider;
        this.dialect = dialect;
    }

    private JdbcTemplate jdbc() {
        if (jdbcTemplate == null) {
            synchronized (this) {
                if (jdbcTemplate == null) {
                    jdbcTemplate = new JdbcTemplate(dataSourceProvider.getPhysicalDataSource());
                }
            }
        }
        return jdbcTemplate;
    }

    /**
     * 按当前数据库方言幂等初始化元数据表（当 {@code auto-init-meta-tables=true} 时启动调用）。
     */
    public void ensureMetaTablesInitialized(String schema) {
        try (Connection conn = dataSourceProvider.getPhysicalDataSource().getConnection()) {
            boolean regExists = dialect.tableExists(conn, schema, "SHARD_TABLE_REGISTRY");
            boolean routeExists = dialect.tableExists(conn, schema, "SHARD_OBJECT_ROUTE");
            if (regExists && routeExists) {
                return;
            }
            for (String ddl : dialect.buildMetaTableInitDdls(schema)) {
                try (Statement st = conn.createStatement()) {
                    st.execute(ddl);
                } catch (SQLException ex) {
                    // 并发启动或对象已存在时幂等忽略
                    log.debug("[DynamicSharding] 执行元表初始化 DDL 提示（若对象已存在可忽略）: {}", ex.getMessage());
                }
            }
            log.info("[DynamicSharding] 元数据表 SHARD_TABLE_REGISTRY / SHARD_OBJECT_ROUTE 初始化校验完成 (schema={})", schema);
        } catch (SQLException ex) {
            throw new IllegalStateException("初始化动态分表元数据表失败", ex);
        }
    }

    public boolean isMetadataInitialized() {
        try {
            jdbc().queryForObject("SELECT COUNT(*) FROM SHARD_TABLE_REGISTRY WHERE 1 = 0", Integer.class);
            return true;
        } catch (DataAccessException ex) {
            return false;
        }
    }

    public List<ShardTableRegistryRecord> findAllTables(String entityType) {
        String sql = "SELECT ID, ENTITY_TYPE, SHARD_NO, TABLE_NAME, STATUS, ROW_THRESHOLD, BYTE_THRESHOLD, "
                + "ROW_COUNT, DATA_BYTES, OBJECT_COUNT, ERROR_MSG, CREATE_TIME, UPDATE_TIME "
                + "FROM SHARD_TABLE_REGISTRY WHERE ENTITY_TYPE = ? ORDER BY SHARD_NO ASC";
        return jdbc().query(sql, REGISTRY_ROW_MAPPER, normalize(entityType));
    }

    public List<ShardTableRegistryRecord> findTablesByStatuses(String entityType, Collection<ShardTableStatus> statuses) {
        if (statuses == null || statuses.isEmpty()) {
            return Collections.emptyList();
        }
        String placeholders = String.join(",", Collections.nCopies(statuses.size(), "?"));
        String sql = "SELECT ID, ENTITY_TYPE, SHARD_NO, TABLE_NAME, STATUS, ROW_THRESHOLD, BYTE_THRESHOLD, "
                + "ROW_COUNT, DATA_BYTES, OBJECT_COUNT, ERROR_MSG, CREATE_TIME, UPDATE_TIME "
                + "FROM SHARD_TABLE_REGISTRY WHERE ENTITY_TYPE = ? AND STATUS IN (" + placeholders + ") "
                + "ORDER BY SHARD_NO ASC";
        Object[] args = new Object[statuses.size() + 1];
        args[0] = normalize(entityType);
        int i = 1;
        for (ShardTableStatus st : statuses) {
            args[i++] = st.name();
        }
        return jdbc().query(sql, REGISTRY_ROW_MAPPER, args);
    }

    public Optional<ShardTableRegistryRecord> findActiveTable(String entityType) {
        String sql = "SELECT ID, ENTITY_TYPE, SHARD_NO, TABLE_NAME, STATUS, ROW_THRESHOLD, BYTE_THRESHOLD, "
                + "ROW_COUNT, DATA_BYTES, OBJECT_COUNT, ERROR_MSG, CREATE_TIME, UPDATE_TIME "
                + "FROM SHARD_TABLE_REGISTRY WHERE ENTITY_TYPE = ? AND STATUS = ? ORDER BY SHARD_NO DESC";
        List<ShardTableRegistryRecord> list = jdbc().query(
                sql, REGISTRY_ROW_MAPPER, normalize(entityType), ShardTableStatus.ACTIVE.name());
        return list.isEmpty() ? Optional.empty() : Optional.of(list.get(0));
    }

    public int findNextShardNo(String entityType) {
        String sql = "SELECT MAX(SHARD_NO) FROM SHARD_TABLE_REGISTRY WHERE ENTITY_TYPE = ?";
        Integer maxNo = jdbc().queryForObject(sql, Integer.class, normalize(entityType));
        return maxNo == null ? 0 : maxNo + 1;
    }

    public ShardTableRegistryRecord insertPreparingTable(String entityType, int shardNo, String tableName,
                                                         long rowThreshold, long byteThreshold) {
        String id = UUID.randomUUID().toString().replace("-", "");
        String nowExpr = dialect.currentTimestampExpr();
        String sql = "INSERT INTO SHARD_TABLE_REGISTRY "
                + "(ID, ENTITY_TYPE, SHARD_NO, TABLE_NAME, STATUS, ROW_THRESHOLD, BYTE_THRESHOLD, "
                + "ROW_COUNT, DATA_BYTES, OBJECT_COUNT, CREATE_TIME, UPDATE_TIME) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 0, " + nowExpr + ", " + nowExpr + ")";
        jdbc().update(sql, id, normalize(entityType), shardNo, tableName,
                ShardTableStatus.PREPARING.name(), rowThreshold, byteThreshold);
        ShardTableRegistryRecord rec = new ShardTableRegistryRecord();
        rec.setId(id);
        rec.setEntityType(normalize(entityType));
        rec.setShardNo(shardNo);
        rec.setTableName(tableName);
        rec.setStatus(ShardTableStatus.PREPARING);
        rec.setRowThreshold(rowThreshold);
        rec.setByteThreshold(byteThreshold);
        return rec;
    }

    public void updateTableStatus(String id, ShardTableStatus status, String errorMsg) {
        String sql = "UPDATE SHARD_TABLE_REGISTRY SET STATUS = ?, ERROR_MSG = ?, UPDATE_TIME = "
                + dialect.currentTimestampExpr() + " WHERE ID = ?";
        String truncated = errorMsg == null ? null : (errorMsg.length() > 1000 ? errorMsg.substring(0, 1000) : errorMsg);
        jdbc().update(sql, status.name(), truncated, id);
    }

    public int sealActiveTable(String id) {
        String sql = "UPDATE SHARD_TABLE_REGISTRY SET STATUS = ?, UPDATE_TIME = "
                + dialect.currentTimestampExpr() + " WHERE ID = ? AND STATUS = ?";
        return jdbc().update(sql, ShardTableStatus.SEALED.name(), id, ShardTableStatus.ACTIVE.name());
    }

    public void incrementTableCounters(String entityType, String tableName, long deltaRows, int deltaObjects) {
        String sql = "UPDATE SHARD_TABLE_REGISTRY "
                + "SET ROW_COUNT = CASE WHEN ROW_COUNT + ? < 0 THEN 0 ELSE ROW_COUNT + ? END, "
                + "OBJECT_COUNT = CASE WHEN OBJECT_COUNT + ? < 0 THEN 0 ELSE OBJECT_COUNT + ? END, "
                + "UPDATE_TIME = " + dialect.currentTimestampExpr() + " "
                + "WHERE ENTITY_TYPE = ? AND TABLE_NAME = ?";
        jdbc().update(sql, deltaRows, deltaRows, deltaObjects, deltaObjects, normalize(entityType), tableName);
    }

    public void updateTableDataBytes(String entityType, String tableName, long dataBytes) {
        String sql = "UPDATE SHARD_TABLE_REGISTRY SET DATA_BYTES = ?, UPDATE_TIME = "
                + dialect.currentTimestampExpr() + " WHERE ENTITY_TYPE = ? AND TABLE_NAME = ?";
        jdbc().update(sql, Math.max(dataBytes, 0L), normalize(entityType), tableName);
    }

    public void updateTableExactMetrics(String entityType, String tableName,
                                        long rowCount, long dataBytes, int objectCount) {
        String sql = "UPDATE SHARD_TABLE_REGISTRY SET ROW_COUNT = ?, DATA_BYTES = ?, OBJECT_COUNT = ?, UPDATE_TIME = "
                + dialect.currentTimestampExpr() + " WHERE ENTITY_TYPE = ? AND TABLE_NAME = ?";
        jdbc().update(sql, Math.max(rowCount, 0L), Math.max(dataBytes, 0L), Math.max(objectCount, 0),
                normalize(entityType), tableName);
    }

    public Optional<ShardObjectRouteRecord> findRoute(String entityType, String objectId) {
        String sql = "SELECT ID, ENTITY_TYPE, OBJECT_ID, SHARD_NO, TABLE_NAME, STATUS, ESTIMATED_ROWS, "
                + "CREATE_TIME, UPDATE_TIME "
                + "FROM SHARD_OBJECT_ROUTE WHERE ENTITY_TYPE = ? AND OBJECT_ID = ?";
        List<ShardObjectRouteRecord> list = jdbc().query(sql, ROUTE_ROW_MAPPER, normalize(entityType), objectId);
        return list.isEmpty() ? Optional.empty() : Optional.of(list.get(0));
    }

    public List<ShardObjectRouteRecord> findRoutesByObjectIds(String entityType, Collection<String> objectIds) {
        if (objectIds == null || objectIds.isEmpty()) {
            return Collections.emptyList();
        }
        String placeholders = String.join(",", Collections.nCopies(objectIds.size(), "?"));
        String sql = "SELECT ID, ENTITY_TYPE, OBJECT_ID, SHARD_NO, TABLE_NAME, STATUS, ESTIMATED_ROWS, "
                + "CREATE_TIME, UPDATE_TIME "
                + "FROM SHARD_OBJECT_ROUTE WHERE ENTITY_TYPE = ? AND OBJECT_ID IN (" + placeholders + ")";
        Object[] args = new Object[objectIds.size() + 1];
        args[0] = normalize(entityType);
        int i = 1;
        for (String objectId : objectIds) {
            args[i++] = objectId;
        }
        return jdbc().query(sql, ROUTE_ROW_MAPPER, args);
    }

    /**
     * 按前缀查询活跃对象路由（用于多列联合分表键只提供前 M 列时反查命中的物理分表集合）。
     */
    public List<ShardObjectRouteRecord> findActiveRoutesByKeyPrefix(String entityType, String encodedPrefix) {
        String sql = "SELECT ID, ENTITY_TYPE, OBJECT_ID, SHARD_NO, TABLE_NAME, STATUS, ESTIMATED_ROWS, "
                + "CREATE_TIME, UPDATE_TIME "
                + "FROM SHARD_OBJECT_ROUTE WHERE ENTITY_TYPE = ? AND STATUS = ? AND OBJECT_ID LIKE ?";
        String likePattern = encodedPrefix.replace("\\", "\\\\").replace("_", "\\_") + "%";
        return jdbc().query(sql, ROUTE_ROW_MAPPER, normalize(entityType), ShardRouteStatus.ACTIVE.name(), likePattern);
    }

    public List<ShardObjectRouteRecord> findRoutesByStatus(String entityType, ShardRouteStatus status) {
        String sql = "SELECT ID, ENTITY_TYPE, OBJECT_ID, SHARD_NO, TABLE_NAME, STATUS, ESTIMATED_ROWS, "
                + "CREATE_TIME, UPDATE_TIME "
                + "FROM SHARD_OBJECT_ROUTE WHERE ENTITY_TYPE = ? AND STATUS = ? ORDER BY UPDATE_TIME ASC";
        return jdbc().query(sql, ROUTE_ROW_MAPPER, normalize(entityType), status.name());
    }

    /**
     * 统计指定物理分表内尚未 RETIRED（即 ACTIVE 或 RELEASING）的对象数量（用于判断是否可安全 DROP 回收空间）。
     */
    public long countNonRetiredObjectsInTable(String entityType, String tableName) {
        String sql = "SELECT COUNT(*) FROM SHARD_OBJECT_ROUTE "
                + "WHERE ENTITY_TYPE = ? AND TABLE_NAME = ? AND STATUS <> ?";
        Long count = jdbc().queryForObject(sql, Long.class, normalize(entityType), tableName, ShardRouteStatus.RETIRED.name());
        return count == null ? 0L : count;
    }

    public ShardObjectRouteRecord insertRoute(String entityType, String objectId,
                                              int shardNo, String tableName, long estimatedRows) {
        String id = UUID.randomUUID().toString().replace("-", "");
        String nowExpr = dialect.currentTimestampExpr();
        String sql = "INSERT INTO SHARD_OBJECT_ROUTE "
                + "(ID, ENTITY_TYPE, OBJECT_ID, SHARD_NO, TABLE_NAME, STATUS, ESTIMATED_ROWS, CREATE_TIME, UPDATE_TIME) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, " + nowExpr + ", " + nowExpr + ")";
        jdbc().update(sql, id, normalize(entityType), objectId, shardNo, tableName,
                ShardRouteStatus.ACTIVE.name(), Math.max(estimatedRows, 0L));
        ShardObjectRouteRecord rec = new ShardObjectRouteRecord();
        rec.setId(id);
        rec.setEntityType(normalize(entityType));
        rec.setObjectId(objectId);
        rec.setShardNo(shardNo);
        rec.setTableName(tableName);
        rec.setStatus(ShardRouteStatus.ACTIVE);
        rec.setEstimatedRows(Math.max(estimatedRows, 0L));
        return rec;
    }

    public void incrementRouteEstimatedRows(String entityType, String objectId, long deltaRows) {
        if (deltaRows == 0L) {
            return;
        }
        String sql = "UPDATE SHARD_OBJECT_ROUTE "
                + "SET ESTIMATED_ROWS = CASE WHEN ESTIMATED_ROWS + ? < 0 THEN 0 ELSE ESTIMATED_ROWS + ? END, "
                + "UPDATE_TIME = " + dialect.currentTimestampExpr() + " "
                + "WHERE ENTITY_TYPE = ? AND OBJECT_ID = ?";
        jdbc().update(sql, deltaRows, deltaRows, normalize(entityType), objectId);
    }

    public void updateRouteStatus(String entityType, Collection<String> objectIds, ShardRouteStatus status) {
        if (objectIds == null || objectIds.isEmpty()) {
            return;
        }
        String placeholders = String.join(",", Collections.nCopies(objectIds.size(), "?"));
        String sql = "UPDATE SHARD_OBJECT_ROUTE SET STATUS = ?, UPDATE_TIME = "
                + dialect.currentTimestampExpr()
                + " WHERE ENTITY_TYPE = ? AND OBJECT_ID IN (" + placeholders + ")";
        Object[] args = new Object[objectIds.size() + 2];
        args[0] = status.name();
        args[1] = normalize(entityType);
        int i = 2;
        for (String id : objectIds) {
            args[i++] = id;
        }
        jdbc().update(sql, args);
    }

    private static String normalize(String entityType) {
        return entityType.trim().toUpperCase(Locale.ROOT);
    }

    private static LocalDateTime toLocalDateTime(Timestamp ts) {
        return ts == null ? null : ts.toLocalDateTime();
    }
}
