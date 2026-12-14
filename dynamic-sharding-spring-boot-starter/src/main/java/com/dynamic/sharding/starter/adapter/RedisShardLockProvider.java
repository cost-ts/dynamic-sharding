package com.dynamic.sharding.starter.adapter;

import com.dynamic.sharding.core.spi.ShardLockProvider;
import com.dynamic.sharding.starter.properties.DynamicShardingProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * 基于 Redis {@code SET NX PX} + Lua 原子比对释放的分布式锁实现，用于多实例集群部署防并发重复建表。
 */
@Slf4j
public class RedisShardLockProvider implements ShardLockProvider {

    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class);

    private final StringRedisTemplate redisTemplate;
    private final DynamicShardingProperties.RedisLockConfig config;

    public RedisShardLockProvider(StringRedisTemplate redisTemplate,
                                  DynamicShardingProperties.RedisLockConfig config) {
        this.redisTemplate = redisTemplate;
        this.config = config;
    }

    @Override
    public <T> T executeWithLock(String lockKey, Supplier<T> action) {
        String fullKey = config.getKeyPrefix() + lockKey;
        String token = UUID.randomUUID().toString();
        long deadline = System.currentTimeMillis() + config.getWaitTimeMs();

        boolean acquired = false;
        while (System.currentTimeMillis() <= deadline) {
            Boolean ok = redisTemplate.opsForValue()
                    .setIfAbsent(fullKey, token, Duration.ofMillis(config.getLeaseTimeMs()));
            if (Boolean.TRUE.equals(ok)) {
                acquired = true;
                break;
            }
            try {
                Thread.sleep(Math.max(config.getRetryIntervalMs(), 10L));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("等待动态分表分布式锁被中断: " + fullKey, ex);
            }
        }
        if (!acquired) {
            throw new IllegalStateException("获取动态分表分布式锁超时 (" + config.getWaitTimeMs() + "ms): " + fullKey);
        }

        try {
            return action.get();
        } finally {
            try {
                redisTemplate.execute(UNLOCK_SCRIPT, List.of(fullKey), token);
            } catch (RuntimeException ex) {
                log.warn("[DynamicSharding-RedisLock] 释放分布式锁异常 (key={}): {}", fullKey, ex.getMessage());
            }
        }
    }
}
