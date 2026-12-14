package com.dynamic.sharding.core.service;

import com.dynamic.sharding.core.context.ShardRouteContext;
import com.dynamic.sharding.core.model.ShardKey;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * 两阶段分组批量写入辅助器（支持单列与多列联合 {@link ShardKey}）。
 *
 * <p>先按分表键分组 -> 独立短事务确保路由分配 -> 逐组绑定 {@link ShardRouteContext} 执行业务批量写 ->
 * 写成功后更新行数统计并触发水位检测。</p>
 */
public class ShardDataWriter {

    private final ShardRouteService routeService;

    public ShardDataWriter(ShardRouteService routeService) {
        this.routeService = routeService;
    }

    public <T> void writeGrouped(String logicTableName,
                                 List<T> records,
                                 Function<T, ShardKey> keyExtractor,
                                 Consumer<List<T>> batchSaver) {
        if (records == null || records.isEmpty()) {
            return;
        }
        if (!routeService.isEnabled()) {
            batchSaver.accept(records);
            return;
        }

        Map<ShardKey, List<T>> grouped = new LinkedHashMap<>();
        for (T record : records) {
            ShardKey key = keyExtractor.apply(record);
            grouped.computeIfAbsent(key, k -> new ArrayList<>()).add(record);
        }

        for (Map.Entry<ShardKey, List<T>> entry : grouped.entrySet()) {
            ShardKey key = entry.getKey();
            List<T> groupRows = entry.getValue();
            String physicalTable = routeService.resolveOrCreateTable(logicTableName, key, groupRows.size());
            try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(logicTableName, physicalTable)) {
                batchSaver.accept(groupRows);
            }
            routeService.recordRowsWritten(logicTableName, key, physicalTable, groupRows.size());
        }
    }
}
