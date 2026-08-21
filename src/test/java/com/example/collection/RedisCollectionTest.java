package com.example.collection;


import com.redis.testcontainers.RedisContainer;
import io.lettuce.core.*;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.*;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;


@Slf4j
class RedisCollectionTest {

    private static final RedisContainer REDIS =
            new RedisContainer("redis:latest");

    private static RedisClient redisClient;

    @BeforeAll
    static void setUp() {
        REDIS.start();

        RedisURI redisUri = RedisURI.builder()
                .withHost(REDIS.getHost())
                .withPort(REDIS.getRedisPort())
                .withTimeout(Duration.ofSeconds(5))
                .build();

        redisClient = RedisClient.create(redisUri);
    }

    @AfterAll
    static void tearDown() {
        if (redisClient != null) {
            redisClient.shutdown();
        }
        REDIS.stop();
    }

    @Test
    void shouldPublishAndReceiveMessage() {
        try (StatefulRedisConnection<String, String> redisConnection =
                     redisClient.connect()) {
            RedisCommands<String, String> sync = redisConnection.sync();

            playWithHash(sync);
            playWithList(sync);
            playWithSet(sync);
            playWithZSet(sync);

        }
    }

    private void playWithZSet(RedisSortedSetCommands<String, String> sync) {
        String key = "myzset";

        //RedisCommandBuilder.zadd(K, io.lettuce.core.ZAddArgs, java.lang.Object...) cast the scores into Double
        Long zadd = sync.zadd(key, 1D, "value10",1D, "value11", 2D, "value2", 3D, "value3");
        log.info("zadd: " + zadd);

        List<String> myzset = sync.zrange(key, 0, -1);
        log.info("myzset: " + myzset);

        Long zcount = sync.zcount(key, Range.create(1D, 2D));
        log.info("zcount: " + zcount);

        Range<Double> range = Range.create(1D, -1D);
        List<ScoredValue<String>> scoredValues = sync.zrangebyscoreWithScores(key, range);
        log.info("zrangebyscoreWithScores: " + scoredValues);
        List<String> zrevrangebyscore = sync.zrevrangebyscore(key, range);
        log.info("zrevrangebyscore: " + zrevrangebyscore);

        ScoredValueScanCursor<String> zscan = sync.zscan(key);
        log.info("zscan: " + zscan.getCursor()+" "+zscan.getValues());
        Long zcard = sync   .zcard(key);
        log.info("zcard: " + zcard);

        ScoredValue<String> myzset1 = sync.zpopmax(key);
        log.info("myzset1: " + myzset1);

        List<ScoredValue<String>> myzset2 = sync.zpopmin(key, 20);
        log.info("myzset2: " + myzset2);
        List<String> myzsetAfterPopMax = sync.zrange(key, 0, -1);
        log.info("myzset after zpopmax: " + myzsetAfterPopMax);
    }

    private void playWithSet(RedisSetCommands<String, String> sync) {
        String key = "myset";
        Long sadd = sync.sadd(key, "value1", "value2", "value3");
        log.info("sadd: " + sadd);
        Set<String> myset = sync.smembers(key);
        log.info("myset: " + myset);

        Long scard = sync.scard(key);
        log.info("scard: " + scard);

        Boolean sismember = sync.sismember(key, "value2");
        log.info("sismember: " + sismember);

        String spop = sync.spop(key);
        log.info("spop: " + spop);
        Set<String> mysetAfterSpop = sync.smembers(key);
        log.info("myset after spop: " + mysetAfterSpop);
    }

    private void playWithList(RedisListCommands<String, String> sync) {
        String key = "mylist";
        Long lpush = sync.lpush(key, "value1", "value2", "value3");
        log.info("lpush: " + lpush);
        List<String> mylist = sync.lrange(key, 0, -1);
        log.info("mylist: " + mylist);
        Long llen = sync.llen(key);
        log.info("llen: " + llen);

        Long rpush = sync.rpush(key, "value4", "value5");
        log.info("rpush: " + rpush);
        List<String> mylist2 = sync.lrange(key, 0, -1);
        log.info("mylist after rpush: " + mylist2);

        String mylist1 = sync.lpop(key);
        log.info("mylist1: " + mylist1);
        List<String> mylist3 = sync.lrange(key, 0, -1);
        log.info("mylist after lpop: " + mylist3);

        Long lrem = sync.lrem(key, 1, "value2");
        log.info("lrem: " + lrem);
    }

    private static void playWithHash(RedisHashCommands<String, String> sync) {
        String key = "myhash";
        Long hset = sync.hset(key, Map.of("field1", "value1", "field2", "value2", "field3", "value3"));
        String hget = sync.hget(key, "field1");

        Boolean hset1 = sync.hset(key, "field4", "value4");
        log.info("hset1: " + hset1);
        Map<String, String> hgetall = sync.hgetall(key);
        log.info("hset: " + hset);
        log.info("hget: " + hget);
        log.info("hgetall: " + hgetall);
        List<String> myhash = sync.hkeys(key);
        List<String> myhash1 = sync.hvals(key);
        log.info("hkeys: " + myhash);
        log.info("hvals: " + myhash1);
        Long hlen = sync.hlen(key);
        log.info("hlen: " + hlen);
    }

}
