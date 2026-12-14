package com.dynamic.sharding.core.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * 单张逻辑表的声明式动态分表规则（支持单列与多列联合分表键）。
 */
public class ShardTableRule {

    private static final Pattern SAFE_IDENTIFIER = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");

    /** 逻辑表名（统一转为大写索引，同时 SQL 改写大小写不敏感） */
    private final String logicTableName;
    /** 分表键列名列表（支持 1～N 列联合分表键） */
    private final List<String> shardingColumns;
    /** 物理分表前缀，默认 {@code <LOGIC_TABLE>_} */
    private final String physicalPrefix;
    /** 分表序号补零宽度，默认 3（例如 000、001） */
    private final int shardNoWidth;
    /** 单表行数水位阈值 */
    private final long rowThreshold;
    /** 单表物理空间字节阈值 */
    private final long byteThreshold;
    /** 可选主表名（历史迁移时用于过滤孤儿明细） */
    private final String masterTable;
    /** 可选主表关联列名（与 {@code shardingColumns} 一一对应，默认同名） */
    private final List<String> masterJoinColumns;
    /** 分表自动创建的二级索引列表 */
    private final List<ShardIndexSpec> indexes;
    /** 是否从逻辑表自动克隆建表 DDL（默认 true；为 false 时使用 {@code customCreateTableDdl}） */
    private final boolean cloneDdlFromLogicTable;
    /** 可选自定义建表 DDL 模板（支持 {@code {schema}} 与 {@code {tableName}} 占位符） */
    private final String customCreateTableDdl;
    private final Pattern physicalTablePattern;

    private ShardTableRule(Builder builder) {
        validateIdentifier(builder.logicTableName, "logicTableName");
        this.logicTableName = builder.logicTableName.trim().toUpperCase(Locale.ROOT);

        if (builder.shardingColumns == null || builder.shardingColumns.isEmpty()) {
            throw new IllegalArgumentException("逻辑表 " + this.logicTableName + " 至少需要声明 1 个 shardingColumns");
        }
        List<String> cols = new ArrayList<>(builder.shardingColumns.size());
        for (String col : builder.shardingColumns) {
            validateIdentifier(col, "shardingColumn");
            cols.add(col.trim().toUpperCase(Locale.ROOT));
        }
        this.shardingColumns = Collections.unmodifiableList(cols);

        String prefix = (builder.physicalPrefix == null || builder.physicalPrefix.isBlank())
                ? this.logicTableName + "_"
                : builder.physicalPrefix.trim().toUpperCase(Locale.ROOT);
        validateIdentifier(prefix, "physicalPrefix");
        this.physicalPrefix = prefix;
        this.shardNoWidth = builder.shardNoWidth <= 0 ? 3 : builder.shardNoWidth;
        this.rowThreshold = builder.rowThreshold <= 0 ? 500_000L : builder.rowThreshold;
        this.byteThreshold = builder.byteThreshold <= 0 ? 1_073_741_824L : builder.byteThreshold;

        if (builder.masterTable != null && !builder.masterTable.isBlank()) {
            validateIdentifier(builder.masterTable, "masterTable");
            this.masterTable = builder.masterTable.trim().toUpperCase(Locale.ROOT);
            List<String> joinCols = (builder.masterJoinColumns == null || builder.masterJoinColumns.isEmpty())
                    ? this.shardingColumns
                    : builder.masterJoinColumns.stream()
                    .peek(c -> validateIdentifier(c, "masterJoinColumn"))
                    .map(c -> c.trim().toUpperCase(Locale.ROOT))
                    .toList();
            if (joinCols.size() != this.shardingColumns.size()) {
                throw new IllegalArgumentException("masterJoinColumns 数量必须与 shardingColumns 一致: " + this.logicTableName);
            }
            this.masterJoinColumns = Collections.unmodifiableList(joinCols);
        } else {
            this.masterTable = null;
            this.masterJoinColumns = Collections.emptyList();
        }

        this.indexes = builder.indexes == null ? Collections.emptyList() : List.copyOf(builder.indexes);
        this.cloneDdlFromLogicTable = builder.cloneDdlFromLogicTable;
        this.customCreateTableDdl = builder.customCreateTableDdl;
        this.physicalTablePattern = Pattern.compile(
                "^" + Pattern.quote(this.physicalPrefix) + "\\d{" + this.shardNoWidth + ",}$");
    }

    public static Builder builder(String logicTableName) {
        return new Builder(logicTableName);
    }

    public String formatPhysicalTableName(int shardNo) {
        if (shardNo < 0) {
            throw new IllegalArgumentException("分表序号不能为负数: " + shardNo);
        }
        return this.physicalPrefix + String.format("%0" + this.shardNoWidth + "d", shardNo);
    }

    public boolean isValidPhysicalTableName(String tableName) {
        if (tableName == null || tableName.isBlank()) {
            return false;
        }
        return this.physicalTablePattern.matcher(tableName.trim().toUpperCase(Locale.ROOT)).matches();
    }

    public void validateKeyDimension(ShardKey key) {
        if (key == null) {
            throw new IllegalArgumentException("逻辑表 " + logicTableName + " 分表键不能为 null");
        }
        if (key.size() != shardingColumns.size()) {
            throw new IllegalArgumentException("逻辑表 " + logicTableName + " 期望 " + shardingColumns.size()
                    + " 列分表键 " + shardingColumns + "，但实际传入 " + key.size() + " 列: " + key.getValues());
        }
    }

    public String getLogicTableName() {
        return logicTableName;
    }

    public List<String> getShardingColumns() {
        return shardingColumns;
    }

    public boolean isCompositeKey() {
        return shardingColumns.size() > 1;
    }

    public String getPhysicalPrefix() {
        return physicalPrefix;
    }

    public int getShardNoWidth() {
        return shardNoWidth;
    }

    public long getRowThreshold() {
        return rowThreshold;
    }

    public long getByteThreshold() {
        return byteThreshold;
    }

    public String getMasterTable() {
        return masterTable;
    }

    public List<String> getMasterJoinColumns() {
        return masterJoinColumns;
    }

    public boolean hasMasterTable() {
        return masterTable != null && !masterTable.isBlank();
    }

    public List<ShardIndexSpec> getIndexes() {
        return indexes;
    }

    public boolean isCloneDdlFromLogicTable() {
        return cloneDdlFromLogicTable;
    }

    public String getCustomCreateTableDdl() {
        return customCreateTableDdl;
    }

    private static void validateIdentifier(String value, String fieldName) {
        if (value == null || value.isBlank() || !SAFE_IDENTIFIER.matcher(value.trim()).matches()) {
            throw new IllegalArgumentException("非法 SQL 标识符 " + fieldName + ": " + value);
        }
    }

    public static final class Builder {
        private final String logicTableName;
        private List<String> shardingColumns = Collections.emptyList();
        private String physicalPrefix;
        private int shardNoWidth = 3;
        private long rowThreshold = 500_000L;
        private long byteThreshold = 1_073_741_824L;
        private String masterTable;
        private List<String> masterJoinColumns = Collections.emptyList();
        private List<ShardIndexSpec> indexes = Collections.emptyList();
        private boolean cloneDdlFromLogicTable = true;
        private String customCreateTableDdl;

        private Builder(String logicTableName) {
            this.logicTableName = logicTableName;
        }

        public Builder shardingColumn(String column) {
            this.shardingColumns = List.of(column);
            return this;
        }

        public Builder shardingColumns(List<String> columns) {
            this.shardingColumns = columns;
            return this;
        }

        public Builder physicalPrefix(String physicalPrefix) {
            this.physicalPrefix = physicalPrefix;
            return this;
        }

        public Builder shardNoWidth(int shardNoWidth) {
            this.shardNoWidth = shardNoWidth;
            return this;
        }

        public Builder rowThreshold(long rowThreshold) {
            this.rowThreshold = rowThreshold;
            return this;
        }

        public Builder byteThreshold(long byteThreshold) {
            this.byteThreshold = byteThreshold;
            return this;
        }

        public Builder masterTable(String masterTable) {
            this.masterTable = masterTable;
            return this;
        }

        public Builder masterJoinColumns(List<String> masterJoinColumns) {
            this.masterJoinColumns = masterJoinColumns;
            return this;
        }

        public Builder indexes(List<ShardIndexSpec> indexes) {
            this.indexes = indexes;
            return this;
        }

        public Builder cloneDdlFromLogicTable(boolean cloneDdlFromLogicTable) {
            this.cloneDdlFromLogicTable = cloneDdlFromLogicTable;
            return this;
        }

        public Builder customCreateTableDdl(String customCreateTableDdl) {
            this.customCreateTableDdl = customCreateTableDdl;
            return this;
        }

        public ShardTableRule build() {
            return new ShardTableRule(this);
        }
    }
}
