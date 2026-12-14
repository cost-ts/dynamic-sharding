package com.dynamic.sharding.core.model;

import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * 动态物理分表的二级索引声明。
 *
 * <p>物理索引名自动拼接为 {@code <物理表名>_<nameSuffix>}，确保全库/全 Schema 唯一。</p>
 */
public class ShardIndexSpec {

    private String nameSuffix;
    private boolean unique;
    private List<String> columns = Collections.emptyList();

    public ShardIndexSpec() {
    }

    public ShardIndexSpec(String nameSuffix, boolean unique, List<String> columns) {
        this.nameSuffix = nameSuffix;
        this.unique = unique;
        this.columns = columns == null ? Collections.emptyList() : List.copyOf(columns);
    }

    public String buildPhysicalIndexName(String physicalTableName) {
        String suffix = nameSuffix == null ? "IDX" : nameSuffix.trim().toUpperCase(Locale.ROOT);
        return physicalTableName.toUpperCase(Locale.ROOT) + "_" + suffix;
    }

    public String getNameSuffix() {
        return nameSuffix;
    }

    public void setNameSuffix(String nameSuffix) {
        this.nameSuffix = nameSuffix;
    }

    public boolean isUnique() {
        return unique;
    }

    public void setUnique(boolean unique) {
        this.unique = unique;
    }

    public List<String> getColumns() {
        return columns;
    }

    public void setColumns(List<String> columns) {
        this.columns = columns == null ? Collections.emptyList() : List.copyOf(columns);
    }
}
