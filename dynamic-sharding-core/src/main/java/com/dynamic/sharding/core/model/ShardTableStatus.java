package com.dynamic.sharding.core.model;

/**
 * 物理分表生命周期状态。
 */
public enum ShardTableStatus {
    /** 正在建表/建索引 */
    PREPARING,
    /** 当前可承接新对象写入的活动分表 */
    ACTIVE,
    /** 达到行数或空间水位后封表（不再分配新对象，存量对象正常读写） */
    SEALED,
    /** 分表内所有对象均已删除并回收（可物理 DROP 释放空间） */
    RETIRED,
    /** 建表失败待人工/重试清理 */
    FAILED
}
