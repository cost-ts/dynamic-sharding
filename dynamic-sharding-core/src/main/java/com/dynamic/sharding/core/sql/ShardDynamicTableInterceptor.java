package com.dynamic.sharding.core.sql;

import com.dynamic.sharding.core.context.ShardRouteContext;
import com.dynamic.sharding.core.model.ShardTableRule;
import com.dynamic.sharding.core.registry.ShardRuleRegistry;
import com.dynamic.sharding.core.service.ShardRouteService;
import lombok.extern.slf4j.Slf4j;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.BoundSql;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Plugin;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.reflection.MetaObject;
import org.apache.ibatis.reflection.SystemMetaObject;
import org.apache.ibatis.session.Configuration;

import java.sql.Connection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;

/**
 * MyBatis 动态分表拦截器（支持「显式路由优先 + SQL 绑定参数自动隐式路由 + Fail-Fast 兜底」三级策略）。
 *
 * <p>路由解析优先级：</p>
 * <ol>
 *     <li>显式绑定：优先读取 {@link ShardRouteContext}（来自 {@code @ShardRoute}、{@code ShardDaoTemplate} 或手动绑定）；</li>
 *     <li>隐式自动提取（可选开关 {@code autoRouteFromSqlParams}）：未显式绑定且 SQL 仅命中单张已注册分表时，
 *     通过 {@link ShardSqlKeyExtractor} 自动从 {@code WHERE} / 单行 {@code INSERT VALUES} 绑定参数提取完整分表键，
 *     查询 {@link ShardRouteService} 自动改写物理分表名（让既有单对象老查询零改动生效）；</li>
 *     <li>Fail-Fast 兜底：若仍无法确定目标物理分表，按 {@code failOnMissingContext} 直接抛异常阻止误扫旧表。</li>
 * </ol>
 */
@Slf4j
@Intercepts({
        @Signature(type = StatementHandler.class, method = "prepare", args = {Connection.class, Integer.class})
})
public class ShardDynamicTableInterceptor implements Interceptor {

    private final ShardRuleRegistry ruleRegistry;
    private final ShardRouteService routeService;
    private final BooleanSupplier enabledSupplier;
    private final BooleanSupplier failOnMissingContextSupplier;
    private final BooleanSupplier autoRouteFromSqlParamsSupplier;
    private final BooleanSupplier autoCreateRouteOnInsertSupplier;

    public ShardDynamicTableInterceptor(ShardRuleRegistry ruleRegistry,
                                        BooleanSupplier enabledSupplier,
                                        BooleanSupplier failOnMissingContextSupplier) {
        this(ruleRegistry, null, enabledSupplier, failOnMissingContextSupplier, () -> false, () -> false);
    }

    public ShardDynamicTableInterceptor(ShardRuleRegistry ruleRegistry,
                                        ShardRouteService routeService,
                                        BooleanSupplier enabledSupplier,
                                        BooleanSupplier failOnMissingContextSupplier,
                                        BooleanSupplier autoRouteFromSqlParamsSupplier,
                                        BooleanSupplier autoCreateRouteOnInsertSupplier) {
        this.ruleRegistry = ruleRegistry;
        this.routeService = routeService;
        this.enabledSupplier = enabledSupplier;
        this.failOnMissingContextSupplier = failOnMissingContextSupplier;
        this.autoRouteFromSqlParamsSupplier = autoRouteFromSqlParamsSupplier;
        this.autoCreateRouteOnInsertSupplier = autoCreateRouteOnInsertSupplier;
    }

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
        if (!enabledSupplier.getAsBoolean()) {
            return invocation.proceed();
        }
        Set<String> logicTables = ruleRegistry.getLogicTableNames();
        if (logicTables.isEmpty()) {
            return invocation.proceed();
        }

        StatementHandler handler = (StatementHandler) invocation.getTarget();
        MetaObject metaObject = SystemMetaObject.forObject(handler);
        while (metaObject.hasGetter("h")) {
            Object target = metaObject.getValue("h");
            metaObject = SystemMetaObject.forObject(target);
        }
        while (metaObject.hasGetter("target")) {
            Object target = metaObject.getValue("target");
            metaObject = SystemMetaObject.forObject(target);
        }

        BoundSql boundSql = (BoundSql) metaObject.getValue("delegate.boundSql");
        if (boundSql == null) {
            return invocation.proceed();
        }
        String originalSql = boundSql.getSql();
        if (originalSql == null || originalSql.isBlank()) {
            return invocation.proceed();
        }

        Set<String> hitTables = ShardSqlRewriter.findReferencedTables(originalSql, logicTables);
        if (hitTables.isEmpty()) {
            return invocation.proceed();
        }

        Configuration configuration = resolveConfiguration(metaObject);
        Map<String, String> replacements = new LinkedHashMap<>(hitTables.size());
        for (String logicTable : hitTables) {
            ShardTableRule rule = ruleRegistry.getRequiredRule(logicTable);
            String physicalTable = ShardRouteContext.getPhysicalTable(logicTable);

            // 级别 2：未显式绑定时，尝试从 SQL 绑定参数自动提取分表键并隐式路由
            if ((physicalTable == null || physicalTable.isBlank())
                    && hitTables.size() == 1
                    && routeService != null
                    && autoRouteFromSqlParamsSupplier.getAsBoolean()) {
                physicalTable = tryAutoRouteFromSql(boundSql, configuration, rule).orElse(null);
            }

            if (physicalTable == null || physicalTable.isBlank()) {
                String msg = "SQL 访问了已启用动态分表的逻辑表 [" + logicTable + "]，但当前线程未绑定 ShardRouteContext 且无法从 SQL 绑定参数唯一提取分表键";
                if (failOnMissingContextSupplier.getAsBoolean()) {
                    throw new IllegalStateException(msg);
                }
                log.warn("[DynamicSharding] {}，已降级回退访问原表", msg);
                continue;
            }
            if (!rule.isValidPhysicalTableName(physicalTable)) {
                throw new IllegalArgumentException("非法的物理分表名: " + physicalTable + "（逻辑表 " + logicTable + "）");
            }
            replacements.put(logicTable, physicalTable);
        }

        if (!replacements.isEmpty()) {
            String rewrittenSql = ShardSqlRewriter.rewrite(originalSql, replacements);
            if (!rewrittenSql.equals(originalSql)) {
                metaObject.setValue("delegate.boundSql.sql", rewrittenSql);
                if (log.isDebugEnabled()) {
                    log.debug("[DynamicSharding] SQL 改写完成: {} -> {}", hitTables, replacements);
                }
            }
        }
        return invocation.proceed();
    }

    private Optional<String> tryAutoRouteFromSql(BoundSql boundSql,
                                                 Configuration configuration,
                                                 ShardTableRule rule) {
        Optional<ShardSqlKeyExtractor.ExtractedShardKey> extractedOpt =
                ShardSqlKeyExtractor.extract(boundSql, configuration, rule);
        if (extractedOpt.isEmpty()) {
            return Optional.empty();
        }
        ShardSqlKeyExtractor.ExtractedShardKey extracted = extractedOpt.get();
        if (extracted.verb() == ShardSqlKeyExtractor.SqlVerb.INSERT) {
            if (!autoCreateRouteOnInsertSupplier.getAsBoolean()) {
                return Optional.empty();
            }
            String table = routeService.resolveOrCreateTable(rule.getLogicTableName(), extracted.shardKey(), 1L);
            routeService.recordRowsWritten(rule.getLogicTableName(), extracted.shardKey(), table, 1L);
            return Optional.of(table);
        }

        Optional<String> existing = routeService.findExistingTable(rule.getLogicTableName(), extracted.shardKey());
        if (existing.isPresent()) {
            return existing;
        }
        // 对象尚无路由时（如查一个未创建或已孤儿隔离的对象），改写到当前 ACTIVE 带索引分表，毫秒级返回空/0且绝不穿透旧表
        return routeService.findCurrentActiveTableName(rule.getLogicTableName());
    }

    private Configuration resolveConfiguration(MetaObject metaObject) {
        try {
            if (metaObject.hasGetter("delegate.mappedStatement")) {
                MappedStatement ms = (MappedStatement) metaObject.getValue("delegate.mappedStatement");
                if (ms != null) {
                    return ms.getConfiguration();
                }
            }
            if (metaObject.hasGetter("delegate.configuration")) {
                return (Configuration) metaObject.getValue("delegate.configuration");
            }
        } catch (RuntimeException ignored) {
            // 忽略非标准 StatementHandler 包装
        }
        return null;
    }

    @Override
    public Object plugin(Object target) {
        if (target instanceof StatementHandler) {
            return Plugin.wrap(target, this);
        }
        return target;
    }
}
