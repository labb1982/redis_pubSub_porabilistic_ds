package com.example.cms;

import com.example.ContainerUtils;
import com.example.hyperlog_bloom_cuckoofilter_topK.RedisBloomCommand;
import com.redis.lettucemod.RedisModulesClient;
import com.redis.lettucemod.api.StatefulRedisModulesConnection;
import com.redis.lettucemod.api.sync.RedisModulesCommands;
import io.lettuce.core.RedisURI;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.containers.GenericContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;

@Slf4j
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class AbstractCountMinSketchTest {

    protected GenericContainer<?> redis;

    protected abstract GenericContainer<?> createContainer();

    private RedisModulesClient redisClient;

    @BeforeAll
    void beforeAll() throws Throwable {
        redis = ContainerUtils.enrich( createContainer());
        log.info("Redis container image: {}", redis.getDockerImageName());
        redis.addExposedPort(6379);
        try {
            redis.start();
        } catch (Exception e) {
            Throwable t = e;
            do {
                if (t.getCause() == null) {
                    throw t;
                }
                t = t.getCause();
            } while (true);
        }

        RedisURI redisUri = RedisURI.builder().withHost(redis.getHost()).withPort(redis.getFirstMappedPort()).withTimeout(Duration.ofSeconds(5)).build();

        redisClient = RedisModulesClient.create(redisUri);
    }

    @AfterAll
    void afterAll() {
        RedisBloomCommand.printed = false;
        if (redisClient != null) {
            redisClient.shutdown();
        }
        redis.stop();
    }

    @Test
    void test() {
        String lowerCase = redis.getDockerImageName().toLowerCase();
        if (lowerCase.contains("keydb") || lowerCase.contains("valkey")) {
            return;
        }
        try (StatefulRedisModulesConnection<String, String> connection = redisClient.connect()) {
            RedisModulesCommands<String, String> commands = connection.sync();
            String cmsKey = "page_views";

            // error_rate = 0.001 (0.1%), error_probability = 0.01 (1%)
            String s = commands.cmsInitByProb(cmsKey, 0.001, 0.01);
            log.info("CMS Initialized successfully! " + s);

            // 3. Increment element frequencies
            // Single increment
            Long homepage = commands.cmsIncrBy(cmsKey, "homepage", 1L);
            log.info("Homepage incremented, new count: " + homepage);

            // Batch increments via Map
            Map<String, Long> batchUpdates = Map.of(
                    "homepage", 4L,
                    "login", 12L,
                    "dashboard", 3L
            );
//            commands.cmsIncrBy(cmsKey, batchUpdates);

            // Fix: Iterate and call the correct 3-argument method signature
            batchUpdates.forEach((item, increment) -> {
                commands.cmsIncrBy(cmsKey, item, increment);
            });

            // 4. Query item estimates
            List<Long> counts = commands.cmsQuery(cmsKey, "homepage", "login", "missing_page");
            log.info("Estimated counts -> Homepage: " + counts.get(0)
                    + ", Login: " + counts.get(1)
                    + ", Missing: " + counts.get(2));
        }
    }
}
