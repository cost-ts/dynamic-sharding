package com.dynamic.sharding.core.model;

/**
 * 业务对象路由生命周期状态。
 */
public enum ShardRouteStatus {
    /** 正常可读可写 */
    ACTIVE,
    /** 正在执行删除清理（支持失败后补偿任务继续清理） */
    RELEASING,
    /** 明细数据已全部清空并确认归零 */
    RETIRED
}
