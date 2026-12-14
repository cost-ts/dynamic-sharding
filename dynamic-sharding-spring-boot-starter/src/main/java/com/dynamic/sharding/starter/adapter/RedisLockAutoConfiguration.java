package com.dynamic.sharding.starter.adapter;

import com.dynamic.sharding.core.spi.ShardLockProvider;
import com.dynamic.sharding.starter.properties.DynamicShardingProperties;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * 多实例 Redis 分布式锁自动装配（仅当 {@code dynamic-sharding.lock-mode=redis} 且存在 {@link StringRedisTemplate} 时激活）。
 */
@AutoConfiguration
@ConditionalOnClass(StringRedisTemplate.class)
@ConditionalOnBean(StringRedisTemplate.class)
@ConditionalOnProperty(prefix = "dynamic-sharding", name = "lock-mode", havingValue = "redis")
public class RedisLockAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(ShardLockProvider.class)
    public ShardLockProvider redisShardLockProvider(StringRedisTemplate redisTemplate,
                                                    DynamicShardingProperties properties) {
        return new RedisShardLockProvider(redisTemplate, properties.getRedisLock());
    }
}
