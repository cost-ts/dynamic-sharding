package com.dynamic.sharding.core.spi;

/**
 * 动态建表后通知上层数据访问中间件（如 ShardingSphere）热刷新元数据的 SPI。
 *
 * <p>普通数据源环境下默认无操作（no-op）；引入 ShardingSphere 时由 Starter 自动注册桥接实现。</p>
 */
@FunctionalInterface
public interface ShardingMetadataRefresher {

    ShardingMetadataRefresher NO_OP = (logicTableName, physicalTableName) -> {
    };

    void registerAndReloadTable(String logicTableName, String physicalTableName);
}
