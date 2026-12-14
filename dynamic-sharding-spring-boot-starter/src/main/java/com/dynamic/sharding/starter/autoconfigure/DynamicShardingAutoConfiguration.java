package com.dynamic.sharding.starter.autoconfigure;

import com.dynamic.sharding.core.dao.ShardDaoTemplate;
import com.dynamic.sharding.core.dao.ShardEntityMetadataResolver;
import com.dynamic.sharding.core.ddl.ShardTableDdlExecutor;
import com.dynamic.sharding.core.metadata.ShardMetadataRepository;
import com.dynamic.sharding.core.registry.ShardRuleRegistry;
import com.dynamic.sharding.core.service.ShardDataWriter;
import com.dynamic.sharding.core.service.ShardMigrationService;
import com.dynamic.sharding.core.service.ShardRouteService;
import com.dynamic.sharding.core.spi.LocalReentrantShardLockProvider;
import com.dynamic.sharding.core.spi.PhysicalDataSourceProvider;
import com.dynamic.sharding.core.spi.ShardDatabaseDialect;
import com.dynamic.sharding.core.spi.ShardLockProvider;
import com.dynamic.sharding.core.spi.ShardingMetadataRefresher;
import com.dynamic.sharding.core.sql.ShardDynamicTableInterceptor;
import com.dynamic.sharding.dialect.dm8.Dm8ShardDialect;
import com.dynamic.sharding.dialect.mysql.MySqlShardDialect;
import com.dynamic.sharding.starter.adapter.RedisLockAutoConfiguration;
import com.dynamic.sharding.starter.adapter.ShardingSphereBridgeAutoConfiguration;
import com.dynamic.sharding.starter.aop.ShardRouteAspect;
import com.dynamic.sharding.starter.properties.DynamicShardingProperties;
import com.dynamic.sharding.starter.web.DynamicShardingAdminController;
import lombok.extern.slf4j.Slf4j;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.session.SqlSessionFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.Scheduled;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;

/**
 * Dynamic Sharding Spring Boot 3 自动装配入口。
 */
@Slf4j
@AutoConfiguration(after = {ShardingSphereBridgeAutoConfiguration.class, RedisLockAutoConfiguration.class})
@ConditionalOnBean(DataSource.class)
@EnableConfigurationProperties(DynamicShardingProperties.class)
@Import(DynamicShardingAdminController.class)
public class DynamicShardingAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public PhysicalDataSourceProvider defaultPhysicalDataSourceProvider(DataSource dataSource) {
        return () -> dataSource;
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardingMetadataRefresher defaultShardingMetadataRefresher() {
        return ShardingMetadataRefresher.NO_OP;
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardLockProvider defaultShardLockProvider() {
        return new LocalReentrantShardLockProvider();
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardDatabaseDialect shardDatabaseDialect(DynamicShardingProperties properties,
                                                     PhysicalDataSourceProvider physicalDataSourceProvider) {
        List<ShardDatabaseDialect> builtins = List.of(new Dm8ShardDialect(), new MySqlShardDialect());
        String configured = properties.getDialect() == null ? "auto" : properties.getDialect().trim().toLowerCase(Locale.ROOT);
        if (!"auto".equals(configured)) {
            return builtins.stream()
                    .filter(d -> d.dialectName().equalsIgnoreCase(configured))
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("不支持的 dynamic-sharding.dialect: " + configured));
        }

        try (Connection conn = physicalDataSourceProvider.getPhysicalDataSource().getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            String url = meta.getURL();
            String product = meta.getDatabaseProductName();
            for (ShardDatabaseDialect dialect : builtins) {
                if (dialect.supports(url, product)) {
                    log.info("[DynamicSharding] 自动识别数据库方言: {} (product={})", dialect.dialectName(), product);
                    return dialect;
                }
            }
            log.warn("[DynamicSharding] 未能自动匹配内置方言 (url={}, product={})，默认使用 mysql 方言，可通过自定义 ShardDatabaseDialect Bean 覆盖",
                    url, product);
            return new MySqlShardDialect();
        } catch (SQLException ex) {
            throw new IllegalStateException("探测数据库方言失败，请显式配置 dynamic-sharding.dialect", ex);
        }
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardRuleRegistry shardRuleRegistry(DynamicShardingProperties properties) {
        return new ShardRuleRegistry(properties.toRules());
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardMetadataRepository shardMetadataRepository(PhysicalDataSourceProvider physicalDataSourceProvider,
                                                           ShardDatabaseDialect dialect) {
        return new ShardMetadataRepository(physicalDataSourceProvider, dialect);
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardTableDdlExecutor shardTableDdlExecutor(PhysicalDataSourceProvider physicalDataSourceProvider,
                                                       ShardDatabaseDialect dialect,
                                                       ShardingMetadataRefresher refresher,
                                                       DynamicShardingProperties properties) {
        return new ShardTableDdlExecutor(physicalDataSourceProvider, dialect, refresher, properties.getSchema());
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardRouteService shardRouteService(ShardRuleRegistry ruleRegistry,
                                               ShardMetadataRepository metadataRepository,
                                               ShardTableDdlExecutor ddlExecutor,
                                               ShardLockProvider lockProvider,
                                               DynamicShardingProperties properties) {
        return new ShardRouteService(ruleRegistry, metadataRepository, ddlExecutor, lockProvider, properties::isEnabled);
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardDataWriter shardDataWriter(ShardRouteService routeService) {
        return new ShardDataWriter(routeService);
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardEntityMetadataResolver shardEntityMetadataResolver(ShardRuleRegistry ruleRegistry) {
        return new ShardEntityMetadataResolver(ruleRegistry);
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardDaoTemplate shardDaoTemplate(ShardEntityMetadataResolver metadataResolver,
                                             ShardRouteService routeService,
                                             ShardDataWriter dataWriter) {
        return new ShardDaoTemplate(metadataResolver, routeService, dataWriter);
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardMigrationService shardMigrationService(ShardRuleRegistry ruleRegistry,
                                                       PhysicalDataSourceProvider physicalDataSourceProvider,
                                                       ShardMetadataRepository metadataRepository,
                                                       ShardTableDdlExecutor ddlExecutor,
                                                       ShardRouteService routeService) {
        return new ShardMigrationService(ruleRegistry, physicalDataSourceProvider, metadataRepository, ddlExecutor, routeService);
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardDynamicTableInterceptor shardDynamicTableInterceptor(ShardRuleRegistry ruleRegistry,
                                                                     ShardRouteService routeService,
                                                                     DynamicShardingProperties properties) {
        return new ShardDynamicTableInterceptor(
                ruleRegistry,
                routeService,
                properties::isEnabled,
                properties::isFailOnMissingContext,
                properties::isAutoRouteFromSqlParams,
                properties::isAutoCreateRouteOnInsert);
    }

    @Bean
    @ConditionalOnMissingBean
    public ShardRouteAspect shardRouteAspect(ShardRouteService routeService) {
        return new ShardRouteAspect(routeService);
    }

    @Bean
    public SmartInitializingSingleton dynamicShardingInitializer(
            ObjectProvider<List<SqlSessionFactory>> sqlSessionFactoriesProvider,
            ShardDynamicTableInterceptor interceptor,
            DynamicShardingProperties properties,
            ShardMetadataRepository metadataRepository,
            ShardTableDdlExecutor ddlExecutor,
            ShardRuleRegistry ruleRegistry) {
        return () -> {
            List<SqlSessionFactory> factories = sqlSessionFactoriesProvider.getIfAvailable();
            if (factories != null) {
                for (SqlSessionFactory factory : factories) {
                    boolean exists = factory.getConfiguration().getInterceptors().stream()
                            .map(Interceptor::getClass)
                            .anyMatch(ShardDynamicTableInterceptor.class::equals);
                    if (!exists) {
                        factory.getConfiguration().addInterceptor(interceptor);
                    }
                }
                log.info("[DynamicSharding] 已向 {} 个 SqlSessionFactory 注册动态分表拦截器 (enabled={}, tables={})",
                        factories.size(), properties.isEnabled(), ruleRegistry.getLogicTableNames());
            }
            if (properties.isAutoInitMetaTables()) {
                metadataRepository.ensureMetaTablesInitialized(ddlExecutor.resolveSchemaName());
            }
        };
    }

    @Bean
    public ShardMetricsSyncScheduler shardMetricsSyncScheduler(DynamicShardingProperties properties,
                                                               ShardRuleRegistry ruleRegistry,
                                                               ShardRouteService routeService) {
        return new ShardMetricsSyncScheduler(properties, ruleRegistry, routeService);
    }

    public static class ShardMetricsSyncScheduler {
        private final DynamicShardingProperties properties;
        private final ShardRuleRegistry ruleRegistry;
        private final ShardRouteService routeService;

        public ShardMetricsSyncScheduler(DynamicShardingProperties properties,
                                         ShardRuleRegistry ruleRegistry,
                                         ShardRouteService routeService) {
            this.properties = properties;
            this.ruleRegistry = ruleRegistry;
            this.routeService = routeService;
        }

        @Scheduled(fixedDelayString = "${dynamic-sharding.metrics-sync-fixed-delay-ms:300000}", initialDelay = 60_000L)
        public void syncAllTables() {
            if (!properties.isEnabled() || !properties.isMetricsSyncEnabled()) {
                return;
            }
            for (String logicTable : ruleRegistry.getLogicTableNames()) {
                try {
                    routeService.syncTableMetrics(logicTable);
                } catch (RuntimeException ex) {
                    log.warn("[DynamicSharding] 定时同步物理分表空间水位异常 (table={}): {}", logicTable, ex.getMessage());
                }
            }
        }
    }
}
