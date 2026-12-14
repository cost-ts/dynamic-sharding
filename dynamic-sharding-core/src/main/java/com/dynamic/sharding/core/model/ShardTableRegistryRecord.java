package com.dynamic.sharding.core.model;

import lombok.Data;

import java.time.LocalDateTime;

/**
 * 物理分表注册表（{@code SHARD_TABLE_REGISTRY}）记录模型。
 */
@Data
public class ShardTableRegistryRecord {
    private String id;
    private String entityType;
    private int shardNo;
    private String tableName;
    private ShardTableStatus status;
    private long rowThreshold;
    private long byteThreshold;
    private long rowCount;
    private long dataBytes;
    private int objectCount;
    private String errorMsg;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;

    public boolean exceedsWatermark() {
        return (rowThreshold > 0 && rowCount >= rowThreshold)
                || (byteThreshold > 0 && dataBytes >= byteThreshold);
    }
}
