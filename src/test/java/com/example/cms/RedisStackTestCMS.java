package com.example.cms;

import com.redis.testcontainers.RedisContainer;
import org.testcontainers.containers.GenericContainer;

class RedisStackTestCMS extends AbstractCountMinSketchTest {

    @Override
    protected GenericContainer<?> createContainer() {
        return new RedisContainer("redis/redis-stack-server:latest");
    }
}