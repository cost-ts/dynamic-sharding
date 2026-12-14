package com.dynamic.sharding.core.spi;

import javax.sql.DataSource;

/**
 * 底层物理数据源提供者。
 *
 * <p>在纯 Hikari/Druid 环境下直接返回主 {@link DataSource}；
 * 在 ShardingSphere 环境下由桥接适配器解包返回其底层物理连接池，以规避 DDL 解析限制并实现零额外连接池开销。</p>
 */
@FunctionalInterface
public interface PhysicalDataSourceProvider {
    DataSource getPhysicalDataSource();
}
