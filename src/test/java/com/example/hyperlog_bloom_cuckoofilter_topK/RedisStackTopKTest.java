package com.example.hyperlog_bloom_cuckoofilter_topK;

import com.redis.testcontainers.RedisContainer;
import org.testcontainers.containers.GenericContainer;

class RedisStackTopKTest extends AbstractRedisHyperloglogCuckooBloomFilterTopKTest {

    @Override
    protected GenericContainer<?> createContainer() {
        return new RedisContainer("redis/redis-stack-server:latest");
    }
}