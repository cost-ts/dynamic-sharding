package com.dynamic.sharding.starter.properties;

import com.dynamic.sharding.core.model.ShardIndexSpec;
import com.dynamic.sharding.core.model.ShardTableRule;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Dynamic Sharding 声明式配置属性（前缀 {@code dynamic-sharding}）。
 */
@Data
@ConfigurationProperties(prefix = "dynamic-sharding")
public class DynamicShardingProperties {

    /** 总开关：默认 false，完成历史数据迁移与校验后再置为 true */
    private boolean enabled = false;

    /** 数据库方言：auto（按 JDBC 连接自动识别）/ dm8 / mysql */
    private String dialect = "auto";

    /** 显式指定 Schema / Database 名；留空时由方言自动从物理连接解析 */
    private String schema;

    /** 启动时是否自动初始化 SHARD_TABLE_REGISTRY / SHARD_OBJECT_ROUTE 元表（默认 false，建议生产用 SQL 脚本） */
    private boolean autoInitMetaTables = false;

    /** 已启用分表但缺少 ShardRouteContext 时是否 fail-fast 抛异常（默认 true，防止静默误读写旧表） */
    private boolean failOnMissingContext = true;

    /** 未显式绑定路由时，是否允许拦截器自动从 SQL WHERE 绑定参数提取分表键隐式路由（默认 true，老查询 0 改动） */
    private boolean autoRouteFromSqlParams = true;

    /** 未显式绑定路由时，是否允许单行 INSERT VALUES 自动创建新对象路由（默认 false，推荐批量写使用 ShardDaoTemplate） */
    private boolean autoCreateRouteOnInsert = false;

    /** 扩容/封表锁模式：local（单实例 JVM 分段锁）或 redis（多实例分布式锁） */
    private String lockMode = "local";

    /** Redis 分布式锁配置（仅 lockMode=redis 时生效） */
    private RedisLockConfig redisLock = new RedisLockConfig();

    /** 是否开启定时同步各物理分表空间水位（默认 true） */
    private boolean metricsSyncEnabled = true;

    /** 定时同步物理分表空间间隔（毫秒，默认 5 分钟） */
    private long metricsSyncFixedDelayMs = 300_000L;

    /** 是否暴露内置运维 REST 接口（默认 false，按需开启） */
    private boolean adminApiEnabled = false;

    /** 内置运维 REST 接口路径前缀 */
    private String adminApiPathPrefix = "/dynamic-sharding/admin";

    /** 参与动态分表的逻辑表规则映射（key = 逻辑表名） */
    private Map<String, TableConfig> tables = new LinkedHashMap<>();

    public List<ShardTableRule> toRules() {
        List<ShardTableRule> result = new ArrayList<>();
        for (Map.Entry<String, TableConfig> entry : tables.entrySet()) {
            String logicTable = entry.getKey();
            TableConfig cfg = entry.getValue();
            if (cfg == null) {
                continue;
            }
            List<String> cols = cfg.resolveShardingColumns();
            List<ShardIndexSpec> indexSpecs = cfg.getIndexes().stream()
                    .map(idx -> new ShardIndexSpec(idx.getNameSuffix(), idx.isUnique(), idx.getColumns()))
                    .toList();
            ShardTableRule rule = ShardTableRule.builder(logicTable)
                    .shardingColumns(cols)
                    .physicalPrefix(cfg.getPhysicalPrefix())
                    .shardNoWidth(cfg.getShardNoWidth())
                    .rowThreshold(cfg.getRowThreshold())
                    .byteThreshold(cfg.getByteThreshold())
                    .masterTable(cfg.getMasterTable())
                    .masterJoinColumns(cfg.getMasterJoinColumns())
                    .indexes(indexSpecs)
                    .cloneDdlFromLogicTable(cfg.isCloneDdlFromLogicTable())
                    .customCreateTableDdl(cfg.getCustomCreateTableDdl())
                    .build();
            result.add(rule);
        }
        return result;
    }

    @Data
    public static class RedisLockConfig {
        /** 锁 Key 前缀 */
        private String keyPrefix = "ds:lock:";
        /** 单次锁租约时长（毫秒，默认 60s） */
        private long leaseTimeMs = 60_000L;
        /** 等待获取锁超时时长（毫秒，默认 30s） */
        private long waitTimeMs = 30_000L;
        /** 自旋重试间隔（毫秒） */
        private long retryIntervalMs = 100L;
    }

    @Data
    public static class TableConfig {
        /** 单列分表键简写（与 shardingColumns 二选一） */
        private String shardingColumn;
        /** 多列联合分表键列表（支持 1～N 列，按顺序编码） */
        private List<String> shardingColumns = new ArrayList<>();
        /** 物理表前缀，默认 {@code <逻辑表名>_} */
        private String physicalPrefix;
        /** 分表序号补零位数，默认 3（000、001...） */
        private int shardNoWidth = 3;
        /** 单表封表行数水位（默认 50 万行） */
        private long rowThreshold = 500_000L;
        /** 单表封表空间水位（默认 1 GiB） */
        private long byteThreshold = 1_073_741_824L;
        /** 可选主表名（历史迁移时过滤孤儿数据用） */
        private String masterTable;
        /** 可选主表关联列（顺序与 shardingColumns 对应，留空则默认同名） */
        private List<String> masterJoinColumns = new ArrayList<>();
        /** 是否直接从逻辑模板表克隆表结构 DDL（默认 true） */
        private boolean cloneDdlFromLogicTable = true;
        /** 自定义建表 DDL 模板（cloneDdlFromLogicTable=false 时生效，支持 {schema} 和 {tableName}） */
        private String customCreateTableDdl;
        /** 动态建表时自动创建的二级索引清单 */
        private List<IndexConfig> indexes = new ArrayList<>();

        public List<String> resolveShardingColumns() {
            if (shardingColumns != null && !shardingColumns.isEmpty()) {
                return shardingColumns;
            }
            if (shardingColumn != null && !shardingColumn.isBlank()) {
                return List.of(shardingColumn.trim());
            }
            return List.of();
        }
    }

    @Data
    public static class IndexConfig {
        /** 索引名后缀，最终物理索引名为 {@code <物理表名>_<nameSuffix>} */
        private String nameSuffix;
        /** 是否唯一索引 */
        private boolean unique = false;
        /** 索引列列表（有序） */
        private List<String> columns = new ArrayList<>();
    }
}
