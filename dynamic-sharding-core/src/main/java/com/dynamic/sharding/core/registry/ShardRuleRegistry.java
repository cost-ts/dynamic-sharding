package com.dynamic.sharding.core.registry;

import com.dynamic.sharding.core.model.ShardTableRule;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 动态分表规则注册中心（支持动态注册与多张逻辑表并发查询）。
 */
public class ShardRuleRegistry {

    private final Map<String, ShardTableRule> rules = new ConcurrentHashMap<>();

    public ShardRuleRegistry() {
    }

    public ShardRuleRegistry(Collection<ShardTableRule> initialRules) {
        if (initialRules != null) {
            initialRules.forEach(this::register);
        }
    }

    public void register(ShardTableRule rule) {
        if (rule == null) {
            throw new IllegalArgumentException("ShardTableRule 不能为空");
        }
        rules.put(rule.getLogicTableName(), rule);
    }

    public Optional<ShardTableRule> findRule(String logicTableName) {
        if (logicTableName == null || logicTableName.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(rules.get(logicTableName.trim().toUpperCase(Locale.ROOT)));
    }

    public ShardTableRule getRequiredRule(String logicTableName) {
        return findRule(logicTableName)
                .orElseThrow(() -> new IllegalArgumentException("未注册的动态分表逻辑表: " + logicTableName));
    }

    public boolean isShardedTable(String logicTableName) {
        return findRule(logicTableName).isPresent();
    }

    public Set<String> getLogicTableNames() {
        return Collections.unmodifiableSet(rules.keySet());
    }

    public Map<String, ShardTableRule> getAllRules() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(rules));
    }
}
