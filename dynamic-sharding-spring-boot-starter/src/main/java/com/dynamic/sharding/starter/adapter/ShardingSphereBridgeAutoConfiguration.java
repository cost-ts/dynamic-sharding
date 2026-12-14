package com.dynamic.sharding.starter.adapter;

import com.dynamic.sharding.core.spi.PhysicalDataSourceProvider;
import com.dynamic.sharding.core.spi.ShardingMetadataRefresher;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;

import javax.sql.DataSource;

/**
 * 检测到 ShardingSphere 在 classpath 时自动激活的桥接配置。
 */
@AutoConfiguration
@ConditionalOnClass(ShardingSphereDataSource.class)
@ConditionalOnBean(DataSource.class)
public class ShardingSphereBridgeAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean({PhysicalDataSourceProvider.class, ShardingMetadataRefresher.class})
    public ShardingSphereBridgeSupport shardingSphereBridgeSupport(DataSource dataSource) {
        return new ShardingSphereBridgeSupport(dataSource);
    }
}
