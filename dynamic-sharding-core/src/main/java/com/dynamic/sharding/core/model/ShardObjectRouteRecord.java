package com.dynamic.sharding.core.model;

import lombok.Data;

import java.time.LocalDateTime;

/**
 * 业务对象路由表（{@code SHARD_OBJECT_ROUTE}）记录模型。
 */
@Data
public class ShardObjectRouteRecord {
    private String id;
    private String entityType;
    private String objectId;
    private int shardNo;
    private String tableName;
    private ShardRouteStatus status;
    private long estimatedRows;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}
