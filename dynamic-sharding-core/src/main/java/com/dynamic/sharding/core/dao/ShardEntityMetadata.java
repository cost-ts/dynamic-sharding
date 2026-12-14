package com.dynamic.sharding.core.dao;

import com.dynamic.sharding.core.model.ShardKey;
import com.dynamic.sharding.core.model.ShardTableRule;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.List;

/**
 * 实体 DO 反射元信息（启动/首次解析后缓存 {@link MethodHandle}，运行期零反射开销）。
 */
public final class ShardEntityMetadata {

    private final Class<?> entityClass;
    private final ShardTableRule rule;
    private final List<MethodHandle> keyGetters;

    public ShardEntityMetadata(Class<?> entityClass, ShardTableRule rule, List<MethodHandle> keyGetters) {
        this.entityClass = entityClass;
        this.rule = rule;
        this.keyGetters = List.copyOf(keyGetters);
    }

    public Class<?> getEntityClass() {
        return entityClass;
    }

    public String getLogicTableName() {
        return rule.getLogicTableName();
    }

    public ShardTableRule getRule() {
        return rule;
    }

    /**
     * 从实体 DO 实例中提取单列或多列联合 {@link ShardKey}。
     */
    public ShardKey extractKey(Object entity) {
        if (entity == null) {
            throw new IllegalArgumentException("无法从 null 实体提取分表键: " + rule.getLogicTableName());
        }
        List<Object> values = new ArrayList<>(keyGetters.size());
        for (int i = 0; i < keyGetters.size(); i++) {
            try {
                Object val = keyGetters.get(i).invoke(entity);
                if (val == null || String.valueOf(val).isBlank()) {
                    throw new IllegalArgumentException("实体 " + entityClass.getSimpleName()
                            + " 缺失分表键列 [" + rule.getShardingColumns().get(i) + "] 的值，无法路由分表");
                }
                values.add(val);
            } catch (IllegalArgumentException ex) {
                throw ex;
            } catch (Throwable ex) {
                throw new IllegalStateException("提取实体分表键失败: " + entityClass.getName()
                        + "." + rule.getShardingColumns().get(i), ex);
            }
        }
        return ShardKey.ofList(values);
    }
}
