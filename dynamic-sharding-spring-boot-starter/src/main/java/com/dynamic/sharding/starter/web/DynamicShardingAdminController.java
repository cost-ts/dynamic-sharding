package com.dynamic.sharding.starter.web;

import com.dynamic.sharding.core.model.ShardMigrationReport;
import com.dynamic.sharding.core.registry.ShardRuleRegistry;
import com.dynamic.sharding.core.service.ShardMigrationService;
import com.dynamic.sharding.core.service.ShardRouteService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 可选内置运维 REST 控制器（默认关闭，配置 {@code dynamic-sharding.admin-api-enabled=true} 后启用）。
 */
@RestController
@RequestMapping("${dynamic-sharding.admin-api-path-prefix:/dynamic-sharding/admin}")
@ConditionalOnClass(RestController.class)
@ConditionalOnProperty(prefix = "dynamic-sharding", name = "admin-api-enabled", havingValue = "true")
public class DynamicShardingAdminController {

    private final ShardRuleRegistry ruleRegistry;
    private final ShardMigrationService migrationService;
    private final ShardRouteService routeService;

    public DynamicShardingAdminController(ShardRuleRegistry ruleRegistry,
                                          ShardMigrationService migrationService,
                                          ShardRouteService routeService) {
        this.ruleRegistry = ruleRegistry;
        this.migrationService = migrationService;
        this.routeService = routeService;
    }

    @GetMapping("/tables")
    public Set<String> registeredTables() {
        return ruleRegistry.getLogicTableNames();
    }

    @GetMapping("/status")
    public ShardMigrationReport status(@RequestParam("table") String logicTable) {
        return migrationService.queryStatus(logicTable);
    }

    @PostMapping("/migrate")
    public ShardMigrationReport migrate(@RequestParam("table") String logicTable,
                                        @RequestParam(value = "dryRun", defaultValue = "true") boolean dryRun) {
        return migrationService.migrate(logicTable, dryRun);
    }

    @GetMapping("/verify")
    public ShardMigrationReport verify(@RequestParam("table") String logicTable) {
        return migrationService.verify(logicTable);
    }

    @PostMapping("/compensate")
    public Map<String, Object> compensate(@RequestParam("table") String logicTable) {
        int retired = migrationService.compensateReleasingRoutes(logicTable);
        Map<String, Object> res = new LinkedHashMap<>();
        res.put("table", logicTable);
        res.put("retiredCount", retired);
        return res;
    }

    @PostMapping("/reclaim")
    public Map<String, Object> reclaimEmptySealedTables(@RequestParam("table") String logicTable) {
        List<String> dropped = routeService.reclaimEmptySealedTables(logicTable);
        Map<String, Object> res = new LinkedHashMap<>();
        res.put("table", logicTable);
        res.put("droppedTables", dropped);
        return res;
    }
}
