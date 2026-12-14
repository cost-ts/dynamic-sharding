package com.dynamic.sharding.core.model;

import lombok.Data;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 历史数据迁移、对账与空间回收状态报告。
 */
@Data
public class ShardMigrationReport {
    private String entityType;
    private boolean dryRun;
    private int validObjectCount;
    private int skippedAlreadyRoutedCount;
    private int migratedObjectCount;
    private long totalMigratedRows;
    private int orphanObjectCount;
    private long orphanRowCount;
    private List<String> orphanObjectIds = new ArrayList<>();
    private Map<String, Long> tableRowPlan = new LinkedHashMap<>();
    private List<ShardTableRegistryRecord> tables = new ArrayList<>();
    private boolean consistent = true;
    private List<String> mismatchDetails = new ArrayList<>();
}
