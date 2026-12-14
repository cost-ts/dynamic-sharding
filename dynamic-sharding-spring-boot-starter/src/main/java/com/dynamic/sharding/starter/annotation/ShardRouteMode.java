package com.dynamic.sharding.starter.annotation;

/**
 * {@link ShardRoute} 路由模式。
 */
public enum ShardRouteMode {
    /**
     * 仅查已有路由：
     * 若路由存在则绑定物理分表执行方法；若路由不存在且方法返回 {@code List}/{@code Set}/{@code Map} 则直接返回空集合，
     * 否则返回 {@code null}（避免穿透访问旧表）。
     */
    READ_ONLY,

    /**
     * 写前确保路由存在：
     * 若首次出现该分表键，则自动分配当前 ACTIVE 物理分表（触及水位时自动封表并建新表），随后绑定路由执行方法。
     */
    ENSURE_ACTIVE
}
