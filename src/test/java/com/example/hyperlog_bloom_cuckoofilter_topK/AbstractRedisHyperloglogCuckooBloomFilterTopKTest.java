package com.example.hyperlog_bloom_cuckoofilter_topK;

import com.example.ContainerUtils;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.*;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.ProtocolKeyword;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.containers.GenericContainer;

import java.time.Duration;
import java.util.List;

@Slf4j
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class AbstractRedisHyperloglogCuckooBloomFilterTopKTest {

    protected GenericContainer<?> redis;

    protected abstract GenericContainer<?> createContainer();

    private RedisClient redisClient;

    @BeforeAll
    void beforeAll() {
        redis = ContainerUtils.enrich( createContainer());
        log.info("Redis container image: " + redis.getDockerImageName());
        System.out.flush();
        redis.addExposedPort(6379);
        redis.start();

        RedisURI redisUri = RedisURI.builder().withHost(redis.getHost()).withPort(redis.getFirstMappedPort()).withTimeout(Duration.ofSeconds(5)).build();

        redisClient = RedisClient.create(redisUri);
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
    void shouldPublishAndReceiveMessage() {
        try (StatefulRedisConnection<String, String> redisConnection = redisClient.connect()) {
            RedisCommands<String, String> syncCommands = redisConnection.sync();

            String lowerCase = redis.getDockerImageName().toLowerCase();
            if (!lowerCase.contains("keydb") && !lowerCase.contains("valkey")) {
                bf(syncCommands);
            }
            if (!lowerCase.contains("dragon") && !lowerCase.contains("keydb") && !lowerCase.contains("valkey")) {
                cf(syncCommands);
            }
            hyperloglog(syncCommands);
//            try {
                if( !lowerCase.contains("keydb") && !lowerCase.contains("valkey")){
                    cms(syncCommands);
                    topK(syncCommands);
                }
//            } catch (Exception e) {
//                throw new RuntimeException(redis.getDockerImageName(), e);
//            }
        }
    }

    private void topK(RedisCommands<String, String> syncCommands) {
        String products = syncCommands.dispatch(//                CommandType.valueOf("TOPK.RESERVE"),
                TopKComamnd.TOPK_RESERVE,
                new StatusOutput<>(StringCodec.UTF8),
                new CommandArgs<>(StringCodec.UTF8)
                        .addKey("products")
                        .add(10)
                        .add(2000)
                        .add(7)
                        .add(0.9)
        );
        log.info(products);

        List<String> v = syncCommands.dispatch(//                CommandType.valueOf("TOPK.ADD"),
                TopKComamnd.TOPK_ADD,
                new ValueListOutput<>(StringCodec.UTF8),
                new CommandArgs<>(StringCodec.UTF8)
                        .addKey("products")
                        .add("apple")
                        .add("apple")
                        .add("banana")
                        .add("orange")
                        .add("apple")
                        .add("banana")
        );
        log.info("v:{}", v);

        List<String> dispatch = syncCommands.dispatch(//                CommandType.valueOf("TOPK.INCRBY"),
                TopKComamnd.TOPK_INCRBY,
                new ValueListOutput<>(StringCodec.UTF8),
                new CommandArgs<>(StringCodec.UTF8)
                        .addKey("products")
                        .add("apple").add(5)
                        .add("banana").add(2)
        );
        log.info("dispatch:{}", dispatch);

        List<Boolean> result =
                syncCommands.dispatch(//                        CommandType.valueOf("TOPK.QUERY"),
                        TopKComamnd.TOPK_QUERY,
                        new BooleanListOutput<>(StringCodec.UTF8),
                        new CommandArgs<>(StringCodec.UTF8)
                                .addKey("products")
                                .add("apple")
                                .add("orange")
                                .add("pear")
                );
        log.info("result:{}", result);

        List<String> top =
                syncCommands.dispatch(//                        CommandType.valueOf("TOPK.LIST"),
                        TopKComamnd.TOPK_LIST,
                        new ValueListOutput<>(StringCodec.UTF8),
                        new CommandArgs<>(StringCodec.UTF8)
                                .addKey("products")
                );
        log.info("top:{}", top);
    }

    private void cms(RedisCommands<String, String> commands) {
        String key = "pure_lettuce_cms";

        // 1. CMS.INITBYPROB key error probability
        CommandArgs<String, String> initArgs =
                new CommandArgs<>(StringCodec.UTF8).addKey(key).add(0.001) // error
                .add(0.01); // probability
        String initResult = commands.dispatch(CmsCommand.INITBYPROB,
                new StatusOutput<>(StringCodec.UTF8), initArgs);
        log.info("Init status: " + initResult);

        // 2. CMS.INCRBY key item increment [item increment ...]
        String key1 = "user_123";
        CommandArgs<String, String> incrArgs = new CommandArgs<>(StringCodec.UTF8).addKey(key)
                .add(key1).add(5).add("user_456").add(1);
        commands.dispatch(CmsCommand.INCRBY, new IntegerListOutput<>(StringCodec.UTF8), incrArgs);

        // 3. CMS.QUERY key item [item ...]
        CommandArgs<String, String> queryArgs = new CommandArgs<>(StringCodec.UTF8)
                .addKey(key).add(key1);
        List<Long> counts = commands.dispatch(CmsCommand.QUERY, new IntegerListOutput<>(StringCodec.UTF8), queryArgs);

        log.info("User 123 approximate frequency: " + counts);
    }

    private static void hyperloglog(RedisCommands<String, String> syncCommands) {
        String key1 = "cards";
        syncCommands.pfadd(key1, "1234");
        syncCommands.pfadd(key1, "2345");
        syncCommands.pfadd(key1, "1234");
        syncCommands.pfadd(key1, "2345");
        syncCommands.pfadd(key1, "1235");
        syncCommands.pfadd(key1, "2345");

        String type = syncCommands.type(key1);
        log.info("Type of '" + key1 + "' key: " + type);

        long uniqueCards = syncCommands.pfcount(key1);
        log.info("Unique cards: " + uniqueCards);


        // 1. Add elements (PFADD)
        String key = "website:traffic:2026-07-19_hll";
        syncCommands.pfadd(key, "user_123", "user_456", "user_123");
// 2. Count unique elements (PFCOUNT) -> Returns 2
        long uniqueViews = syncCommands.pfcount(key);
        log.info("Unique views on 2026-07-19: " + uniqueViews);

// 3. Merge multiple HLL structures (PFMERGE)
        String pfmerge = syncCommands.pfmerge("website:traffic:weekly", "traffic:day1", "traffic:day2");
        log.info("Merged HLL structures into weekly traffic." + pfmerge);
    }

    private static void cf(RedisCommands<String, String> syncCommands) {

        BooleanOutput<String, String> booleanOutput = new BooleanOutput<>(StringCodec.UTF8);
//        String key1 = "user_123";
        String key = "abc_cf";
        extracted(syncCommands, RedisCuckooCommand.CF_ADD, booleanOutput, key, "Added " + key + " to Cuckoo filter: ");

        String type = syncCommands.type(key);
        log.info("Type of '" + key + "' key: " + type);

// 1. Reserve/Create a custom filter (Optional - Redis will auto-create if skipped)
        String userFilter = syncCommands.dispatch(RedisCuckooCommand.CF_RESERVE,//CommandType.valueOf("BF.RESERVE"),
                new StatusOutput<>(StringCodec.UTF8), new CommandArgs<>(StringCodec.UTF8).add(key)/*.add("0.01")*/.add("100000"));
        log.info("Created Cuckoo filter: " + userFilter);

// 2. Add an element (CF.ADD)
// Returns 1 if added, 0 if it already existed
//        BooleanOutput<String, String> booleanOutput = new BooleanOutput<>(StringCodec.UTF8);
        String key1 = "user_123_cf";
        extracted(syncCommands, RedisCuckooCommand.CF_ADD, booleanOutput, key1, "Added " + key1 + " to Cuckoo filter: ");


// 3. Check membership (CF.EXISTS)
// Returns 1 if it might exist, 0 if it definitely does not
        extracted(syncCommands, RedisCuckooCommand.CF_EXISTS, booleanOutput, key1, key1 + " exists in Cuckoo filter: ");

        extracted(syncCommands, RedisCuckooCommand.CF_EXISTS, new IntegerOutput<>(StringCodec.UTF8) {
            @Override
            public void set(boolean value) {
                myPrint(new Throwable("set:" + value));
                set(value ? 1 : 0);
            }
        }, key1, key1 + " exists in Cuckoo filter: ");
        extracted(syncCommands, RedisCuckooCommand.CF_EXISTS, booleanOutput, key1 + "_", key1 + "_ exists in Cuckoo filter: ");
    }

    static void myPrint(Throwable throwable) {
      //  throwable.printStackTrace(System.out);
        log.error("throwable:", throwable);
    }


    private static void bf(RedisCommands<String, String> syncCommands) {
        // Because Lettuce lacks .bfadd(), you dispatch raw commands:

        BooleanOutput<String, String> booleanOutput = new BooleanOutput<>(StringCodec.UTF8);
        String key = "user_123_bf";
        extracted(syncCommands, RedisBloomCommand.BF_ADD, booleanOutput, key, "Added " + key + " to Bloom filter: ");


// 1. Reserve/Create a custom filter (Optional - Redis will auto-create if skipped)
        try {
            String userFilter = syncCommands.dispatch(RedisBloomCommand.BF_RESERVE,//CommandType.valueOf("BF.RESERVE"),
                    new StatusOutput<>(StringCodec.UTF8), new CommandArgs<>(StringCodec.UTF8).add(key).add("0.01").add("100000"));
            log.info("Created Bloom filter: {}", userFilter);
        } catch (Exception e) {
            myPrint(e);
        }

// 2. Add an element (BF.ADD)
// Returns 1 if added, 0 if it already existed
//        BooleanOutput<String, String> booleanOutput = new BooleanOutput<>(StringCodec.UTF8);

        extracted(syncCommands, RedisBloomCommand.BF_ADD, booleanOutput, key, "Added " + key + " to Bloom filter: ");

        String type = syncCommands.type(key);
        log.info("Type of '{}' key: {}", key, type);

// 3. Check membership (BF.EXISTS)
// Returns 1 if it might exist, 0 if it definitely does not
        extracted(syncCommands, RedisBloomCommand.BF_EXISTS, booleanOutput, key, key + " exists in Bloom filter: ");

        extracted(syncCommands, RedisBloomCommand.BF_EXISTS, new IntegerOutput<>(StringCodec.UTF8) {
            @Override
            public void set(boolean value) {
                myPrint(new Throwable("set:" + value));
                set(value ? 1 : 0);
            }
        }, key, key + " exists in Bloom filter: ");
        extracted(syncCommands, RedisBloomCommand.BF_EXISTS, booleanOutput, key + "_", key + "_ exists in Bloom filter: ");
    }

    private static <V> void extracted(RedisCommands<String, String> syncCommands, ProtocolKeyword protocolKeyword, CommandOutput<String, String, V> output, String user123, String x) {
        V exists = syncCommands.dispatch(protocolKeyword, output, new CommandArgs<>(StringCodec.UTF8).add(x).add(user123));
        log.info(x + exists);
    }


}