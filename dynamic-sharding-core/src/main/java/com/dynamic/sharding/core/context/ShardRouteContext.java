package com.dynamic.sharding.core.context;

import com.alibaba.ttl.TransmittableThreadLocal;

import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.Supplier;

/**
 * 基于 {@link TransmittableThreadLocal} 的动态分表路由上下文。
 *
 * <p>特性：</p>
 * <ul>
 *     <li>同一线程支持同时绑定多张不同逻辑表的物理目标表（例如同一次请求既读场景库分表又写案例分表）；</li>
 *     <li>通过 {@link Scope} 支持嵌套切换与自动恢复上一层绑定；</li>
 *     <li>原生支持 TTL 线程池自动透传，同时保留 {@link #wrap(Supplier)} / {@link #wrap(Runnable)} 显式透传工具，
 *     兼容普通 {@code ExecutorService} 与 {@code CompletableFuture}。</li>
 * </ul>
 */
public final class ShardRouteContext {

    private static final TransmittableThreadLocal<Map<String, String>> HOLDER = new TransmittableThreadLocal<>() {
        @Override
        public Map<String, String> copy(Map<String, String> parentValue) {
            return parentValue == null ? null : new HashMap<>(parentValue);
        }
    };

    private ShardRouteContext() {
    }

    public static Scope bind(String logicTableName, String physicalTableName) {
        String key = normalize(logicTableName);
        Map<String, String> map = HOLDER.get();
        boolean created = false;
        if (map == null) {
            map = new HashMap<>(4);
            HOLDER.set(map);
            created = true;
        }
        String previous = map.put(key, physicalTableName);
        return new Scope(key, previous, created);
    }

    public static String getPhysicalTable(String logicTableName) {
        Map<String, String> map = HOLDER.get();
        if (map == null) {
            return null;
        }
        return map.get(normalize(logicTableName));
    }

    public static Map<String, String> snapshot() {
        Map<String, String> map = HOLDER.get();
        if (map == null || map.isEmpty()) {
            return Collections.emptyMap();
        }
        return new HashMap<>(map);
    }

    public static <T> Supplier<T> wrap(Supplier<T> supplier) {
        Map<String, String> captured = snapshot();
        if (captured.isEmpty()) {
            return supplier;
        }
        return () -> {
            Map<String, String> prev = HOLDER.get();
            HOLDER.set(new HashMap<>(captured));
            try {
                return supplier.get();
            } finally {
                restoreSnapshot(prev);
            }
        };
    }

    public static Runnable wrap(Runnable runnable) {
        Map<String, String> captured = snapshot();
        if (captured.isEmpty()) {
            return runnable;
        }
        return () -> {
            Map<String, String> prev = HOLDER.get();
            HOLDER.set(new HashMap<>(captured));
            try {
                runnable.run();
            } finally {
                restoreSnapshot(prev);
            }
        };
    }

    public static <T> Callable<T> wrapCallable(Callable<T> callable) {
        Map<String, String> captured = snapshot();
        if (captured.isEmpty()) {
            return callable;
        }
        return () -> {
            Map<String, String> prev = HOLDER.get();
            HOLDER.set(new HashMap<>(captured));
            try {
                return callable.call();
            } finally {
                restoreSnapshot(prev);
            }
        };
    }

    public static void clear() {
        HOLDER.remove();
    }

    private static void restoreSnapshot(Map<String, String> previous) {
        if (previous == null || previous.isEmpty()) {
            HOLDER.remove();
        } else {
            HOLDER.set(previous);
        }
    }

    private static String normalize(String logicTableName) {
        if (logicTableName == null || logicTableName.isBlank()) {
            throw new IllegalArgumentException("逻辑表名不能为空");
        }
        return logicTableName.trim().toUpperCase(Locale.ROOT);
    }

    public static final class Scope implements AutoCloseable {
        private final String logicTableKey;
        private final String previousPhysicalTable;
        private final boolean createdMap;
        private boolean closed;

        private Scope(String logicTableKey, String previousPhysicalTable, boolean createdMap) {
            this.logicTableKey = logicTableKey;
            this.previousPhysicalTable = previousPhysicalTable;
            this.createdMap = createdMap;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            Map<String, String> map = HOLDER.get();
            if (map == null) {
                return;
            }
            if (previousPhysicalTable == null) {
                map.remove(logicTableKey);
            } else {
                map.put(logicTableKey, previousPhysicalTable);
            }
            if (map.isEmpty() || (createdMap && map.isEmpty())) {
                HOLDER.remove();
            }
        }
    }
}
