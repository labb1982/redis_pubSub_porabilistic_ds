package com.example.pubsub;

import com.example.ContainerUtils;
import com.redis.testcontainers.RedisContainer;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.pubsub.RedisPubSubAdapter;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import io.lettuce.core.pubsub.api.sync.RedisPubSubCommands;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Slf4j
class RedisPubSubTest {

    private static final RedisContainer REDIS =
            ContainerUtils.enrich(  new RedisContainer("redis:latest"));

    private static RedisClient publishersClient;

    @BeforeAll
    static void setUp() {
        REDIS.start();

        RedisURI redisUri = RedisURI.builder()
                .withHost(REDIS.getHost())
                .withPort(REDIS.getRedisPort())
                .withTimeout(Duration.ofSeconds(5))
                .build();

        publishersClient = RedisClient.create(redisUri);
    }

    @AfterAll
    static void tearDown() {
            if (publishersClient != null) {
                publishersClient.shutdown();
        }
        REDIS.stop();
    }

    @Test
    void shouldPublishAndReceiveMessage() throws InterruptedException {
        try (StatefulRedisConnection<String, String> publisher =
                         publishersClient.connect();
             StatefulRedisPubSubConnection<String, String> subscriber1 =
                     publishersClient.connectPubSub();
             StatefulRedisPubSubConnection<String, String> subscriber2 =
                     publishersClient.connectPubSub();
             StatefulRedisPubSubConnection<String, String> subscriber3 =
                     publishersClient.connectPubSub()) {
            String channel1 = "orders1";
            CountDownLatch latch = new CountDownLatch(3);
            Map<StatefulRedisPubSubConnection<String, String> , String> channelRef1 = new ConcurrentHashMap<>();
            Map<StatefulRedisPubSubConnection<String, String> , String>  channelRef2 = new ConcurrentHashMap<>();
            Map<StatefulRedisPubSubConnection<String, String> , String>  payloadRef = new ConcurrentHashMap<>();

            handleSubscriber(subscriber1, channelRef1, payloadRef, latch, channel1);
            String channel2 = "orders2";
            handleSubscriber(subscriber2, channelRef2, payloadRef, latch, channel2);
            handleSubscriber(subscriber3, channelRef2, payloadRef, latch, channel2);

            RedisCommands<String, String> pubCommand = publisher.sync();
            String message = "order-123";
            Long orders1 = pubCommand.publish(channel1, channel1 + ":" + message);
            log.info("Published " + orders1    + " messages to 'orders1' channel");

            Long orders2 = pubCommand.publish(channel2, channel2 + ":" + message);
            log.info("Published " + orders2 + " messages to 'orders2' channel");

            boolean awaited = latch.await(5, TimeUnit.SECONDS);
            assertTrue(
                    awaited,
                    "Timed out waiting for Pub/Sub message"
            );

            assertEquals(channel1, channelRef1.get(subscriber1));
            assertEquals(channel2, channelRef2.get(subscriber2));
            assertEquals(channel2, channelRef2.get(subscriber3));
            assertTrue(payloadRef.get(subscriber1).contains(message));
            assertTrue(payloadRef.get(subscriber2).contains(message));
            assertTrue(payloadRef.get(subscriber3).contains(message));
        }
    }

    private static void handleSubscriber(StatefulRedisPubSubConnection<String, String> subscriber1,
                                         Map<StatefulRedisPubSubConnection<String, String>, String> channelRef,
                                         Map<StatefulRedisPubSubConnection<String, String>, String> payloadRef,
                                         CountDownLatch latch,
                                         String channel) {
        subscriber1.addListener(new RedisPubSubAdapter<>() {
            @Override
            public void message(String ch, String msg) {
                log.error("", new Throwable(Thread.currentThread()+ ":message:"+ch+" "+msg));
                channelRef.put(subscriber1, ch);
                payloadRef.put(subscriber1, msg);
                latch.countDown();
            }
        });

        RedisPubSubCommands<String, String> subCommands = subscriber1.sync();
        subCommands.subscribe(channel);
    }
}