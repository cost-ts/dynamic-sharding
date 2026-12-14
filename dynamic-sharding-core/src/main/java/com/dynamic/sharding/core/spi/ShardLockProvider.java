package com.dynamic.sharding.core.spi;

import java.util.function.Supplier;

/**
 * 扩容/封表并发锁抽象 SPI。
 *
 * <p>单实例部署默认使用 {@link LocalReentrantShardLockProvider}；多实例集群可切换 Redis 分布式锁实现。</p>
 */
public interface ShardLockProvider {

    <T> T executeWithLock(String lockKey, Supplier<T> action);

    default void runWithLock(String lockKey, Runnable action) {
        executeWithLock(lockKey, () -> {
            action.run();
            return null;
        });
    }
}
