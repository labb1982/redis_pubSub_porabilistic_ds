package com.customer.events.repository.redis;

import com.customer.events.config.NativeThreadEngine;
import com.customer.events.model.CoreBankingEvent;
import io.lettuce.core.KeyValue;
import io.lettuce.core.Range;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.IntegerListOutput;
import io.lettuce.core.output.IntegerOutput;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.RedisCommand;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;
import io.lettuce.core.resource.EventLoopGroupProvider;
import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.ImmediateEventExecutor;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class NativeRedisService {
    public static final String NOT_FOUND = "not found";
    public static final String NOT_FOUND1 = "key is not found";
    private final StatefulRedisConnection<String, String> connection; // Retain explicit connection reference
    private final RedisAsyncCommands<String, String> asyncCommands;
    private static final StringCodec codec = StringCodec.UTF8;

    public NativeRedisService(String redisHost, int redisPort) {
        ClientResources resources = DefaultClientResources.builder()
                .eventLoopGroupProvider(new EventLoopGroupProvider() {
                    @Override
                    public Future<Boolean> release(EventExecutorGroup eventLoopGroup,
                                                   long quietPeriod, long timeout, TimeUnit unit) {
                        // Handled globally by NativeThreadEngine lifecycle; do not allow Lettuce to destroy shared threads prematurely
                        return ImmediateEventExecutor.INSTANCE.newSucceededFuture(true);
                    }

                    @Override
                    public Future<Boolean> shutdown(long quietPeriod, long timeout, TimeUnit timeUnit) {
                        // No-op to protect shared native loops from sudden thread crashes or restarts
                        return null;
                    }

                    @Override
                    public <T extends EventLoopGroup> T allocate(Class<T> type) {
                        // Instantly inject our pre-allocated, shared high-performance Netty thread engine
                        return type.cast(NativeThreadEngine.getSharedEventLoop());
                    }

                    @Override
                    public int threadPoolSize() {
                        return Runtime.getRuntime().availableProcessors() * 2;
                    }

                }).build();

        RedisClient client = RedisClient.create(resources, RedisURI.create(redisHost, redisPort));
        this.connection = client.connect();
        this.asyncCommands = connection.async();
    }

    /**
     * Executes a true, single-pass pipeline dispatch. It queues all probabilistic
     * metadata commands directly onto the Netty channel ring in a single block,
     * completely eliminating sequential loop bottlenecks within Java threads.
     */



    public ProbabilisticMetricsBatch fetchAllProbabilisticMetrics(String perspectiveType, String entityId,
                                                                  CoreBankingEvent event) throws Exception {
        String pType = perspectiveType.toUpperCase();
        String cfKey = "cuckoo:" + pType + ":" + entityId;
        String cmsKey = "cms:" + pType + ":" + entityId;
        String hllKey = "hll:" + pType + ":" + entityId;
        String counterpartyId = event.getCounterpartyId();
        String eventType = event.getEventType();

        // 1. Pre-allocate all command parameters
        CommandArgs<String, String> cfArgs = new CommandArgs<>(codec).addKey(cfKey).add(counterpartyId);
        CommandArgs<String, String> cmsIncrArgs = new CommandArgs<>(codec).addKey(cmsKey).add(eventType).add(1);
        CommandArgs<String, String> cmsQueryArgs = new CommandArgs<>(codec).addKey(cmsKey).add(eventType);
        CommandArgs<String, String> hllAddArgs = new CommandArgs<>(codec).addKey(hllKey).add(counterpartyId);
        CommandArgs<String, String> hllCountArgs = new CommandArgs<>(codec).addKey(hllKey);

        // 2. Wrap operations inside raw Command instances
        Command<String, String, Long> cfCmd = new Command<>(ProbabilisticCommand.CF_EXISTS, new IntegerOutput<>(codec), cfArgs);
        Command<String, String, List<Long>> cmsIncrCmd = new Command<>(ProbabilisticCommand.CMS_INCRBY, new IntegerListOutput<>(codec), cmsIncrArgs);
        Command<String, String, List<Long>> cmsQueryCmd = new Command<>(ProbabilisticCommand.CMS_QUERY, new IntegerListOutput<>(codec), cmsQueryArgs);
        Command<String, String, Long> hllAddCmd = new Command<>(ProbabilisticCommand.PF_ADD, new IntegerOutput<>(codec), hllAddArgs);
        Command<String, String, Long> hllCountCmd = new Command<>(ProbabilisticCommand.PF_COUNT, new IntegerOutput<>(codec), hllCountArgs);

        // 3. Promote to AsyncCommand instances to capture the Netty compilation futures
        AsyncCommand<String, String, Long> cfAsync = new AsyncCommand<>(cfCmd);
        AsyncCommand<String, String, List<Long>> cmsQueryAsync = new AsyncCommand<>(cmsQueryCmd);
        AsyncCommand<String, String, Long> hllCountAsync = new AsyncCommand<>(hllCountCmd);

        // 4. Build a SINGLE batch collection array of RedisCommands to feed Lettuce natively [1]
        List<RedisCommand<String, String, ?>> nativeBatchPipeline = new ArrayList<>(5);
        nativeBatchPipeline.add(cfAsync);
        nativeBatchPipeline.add(new AsyncCommand<>(cmsIncrCmd));
        nativeBatchPipeline.add(cmsQueryAsync);
        nativeBatchPipeline.add(new AsyncCommand<>(hllAddCmd));
        nativeBatchPipeline.add(hllCountAsync);

        // Extract native JDK CompletableFutures to establish synchronization contracts
        CompletableFuture<Long> cfFuture = cfAsync.toCompletableFuture();
        CompletableFuture<List<Long>> cmsFuture = cmsQueryAsync.toCompletableFuture();
        CompletableFuture<Long> hllFuture = hllCountAsync.toCompletableFuture();

        // 5. Register non-blocking exception fallbacks for auto-provisioning
        cfFuture.handle((res, ex) -> {
            if (ex != null && ex.getMessage() != null && (ex.getMessage().contains(NOT_FOUND) 
                    || ex.getMessage().contains(NOT_FOUND1))) {
                CommandArgs<String, String> init = new CommandArgs<>(codec).addKey(cfKey).add("10000");
                asyncCommands.dispatch(ProbabilisticCommand.CF_RESERVE, new StatusOutput<>(codec), init);
            }
            return res;
        });

        cmsFuture.handle((res, ex) -> {
            if (ex != null && ex.getMessage() != null && (ex.getMessage().contains(NOT_FOUND) || ex.getMessage().contains(NOT_FOUND1))) {
                CommandArgs<String, String> init = new CommandArgs<>(codec).addKey(cmsKey).add("0.001").add("0.99");
                asyncCommands.dispatch(ProbabilisticCommand.CMS_INITBY, new StatusOutput<>(codec), init);
            }
            return res;
        });

        // 6. TRUE BATCH INVOCATION PASS: Fire the entire batch collection into the connection directly
        // This is loop-free and uses Lettuce's native low-level channel flushing mechanism [1]
        connection.dispatch(nativeBatchPipeline);

        // 7. Await the aggregate completions using a single network wait constraint (6ms SLA budget)
        try {
            CompletableFuture.allOf(cfFuture, cmsFuture, hllFuture).get(6, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            System.err.println("Pipelined database batch lookups exceeded 6ms boundary limit.");
        }

        long cfResult = cfFuture.isDone() && !cfFuture.isCompletedExceptionally() ? cfFuture.join() : 0L;
        List<Long> cmsResult = cmsFuture.isDone() && !cmsFuture.isCompletedExceptionally() ? cmsFuture.join() : Collections.singletonList(0L);
        long hllResult = hllFuture.isDone() && !hllFuture.isCompletedExceptionally() ? hllFuture.join() : 0L;

        boolean isNewConnection = (cfResult == 0L);
        if (isNewConnection) {
            CommandArgs<String, String> addArgs = new CommandArgs<>(codec).addKey(cfKey).add(counterpartyId);
            asyncCommands.dispatch(ProbabilisticCommand.CF_ADD, new IntegerOutput<>(codec), addArgs);
        }

        long velocityEstimate = (cmsResult != null && !cmsResult.isEmpty()) ? cmsResult.getFirst() : 0L;
        return new ProbabilisticMetricsBatch(isNewConnection, velocityEstimate, hllResult);
    }



    public boolean checkAndAddBloomFilter(String listName, String trackingElementId) throws ExecutionException, InterruptedException, TimeoutException {
        String bfKey = "bloom:" + listName.toUpperCase();
        CommandArgs<String, String> args = new CommandArgs<>(codec).addKey(bfKey).add(trackingElementId);
        CompletableFuture<Long> checkFuture = asyncCommands.dispatch(ProbabilisticCommand.BF_EXISTS, new IntegerOutput<>(codec), args).toCompletableFuture();

        CompletableFuture<Long> recoveredFuture = checkFuture.handle((result, throwable) -> {
            if (throwable != null) {
                String msg = throwable.getMessage();
                if (msg != null && (msg.contains(NOT_FOUND) || msg.contains(NOT_FOUND1))) {
                    CommandArgs<String, String> initArgs = new CommandArgs<>(codec).addKey(bfKey).add("0.001").add("500000");
                    asyncCommands.dispatch(ProbabilisticCommand.BF_RESERVE, new StatusOutput<>(codec), initArgs);
                }
                return 0L;
            }
            return result != null ? result : 0L;
        });

        Long matchResult = recoveredFuture.get(5, TimeUnit.MILLISECONDS);
        boolean isMember = (matchResult == 1L);

        if (!isMember) {
            CommandArgs<String, String> addArgs = new CommandArgs<>(codec).addKey(bfKey).add(trackingElementId);
            asyncCommands.dispatch(ProbabilisticCommand.BF_ADD, new IntegerOutput<>(codec), addArgs);
            connection.flushCommands();
        }
        return isMember;
    }

    public void updateGenericTimelineAsync(String perspectiveType, String entityId, CoreBankingEvent event, long lookbackWindowSec) {
        if (perspectiveType == null || entityId == null || event == null) return;
        String timelineKey = "timeline:" + perspectiveType.toUpperCase() + ":" + entityId;
        String metadataKey = "metadata:event:" + event.getEventId();
        long now = event.getEventTimestamp();
        long cutoff = now - (lookbackWindowSec * 1000);

        String serializedMeta = String.format("{\"event_type\":\"%s\",\"timestamp\":%d,\"payload\":%s}", event.getEventType(), now, event.getPayload());
        Range<Double> evictionRange = Range.from(Range.Boundary.unbounded(), Range.Boundary.excluding((double) cutoff));

        asyncCommands.multi().thenRun(() -> {
            asyncCommands.zremrangebyscore(timelineKey, evictionRange);
            asyncCommands.zadd(timelineKey, (double) now, event.getEventId());
            asyncCommands.zremrangebyrank(timelineKey, 0, -101);
            asyncCommands.setex(metadataKey, lookbackWindowSec, serializedMeta);
            asyncCommands.exec();
        });
    }

    public List<String> getTimelineEventIds(String redisKey) throws ExecutionException, InterruptedException, TimeoutException {
        return asyncCommands.zrange(redisKey, 0, -1).toCompletableFuture().get(10, TimeUnit.MILLISECONDS);
    }

    public long getTimelineCard(String redisKey) throws ExecutionException, InterruptedException, TimeoutException {
        Long card = asyncCommands.zcard(redisKey).toCompletableFuture().get(10, TimeUnit.MILLISECONDS);
        return card != null ? card : 0L;
    }

    public Map<String, String> getBulkEventMetadata(List<String> eventIds) throws ExecutionException, InterruptedException, TimeoutException {
        if (eventIds == null || eventIds.isEmpty()) return Collections.emptyMap();
        String[] keys = eventIds.stream().map(id -> "metadata:event:" + id).toArray(String[]::new);
        List<KeyValue<String, String>> keyValues = asyncCommands.mget(keys).toCompletableFuture().get(15, TimeUnit.MILLISECONDS);
        Map<String, String> resultMap = new HashMap<>(keyValues.size(), 1F);
        for (KeyValue<String, String> kv : keyValues) {
            if (kv.hasValue()) resultMap.put(kv.getKey(), kv.getValue());
        }
        return resultMap;
    }

    // Add this method into your com.banking.scoring.redis.NativeRedisService class:

    /**
     * Checks if an entity (Payer, Payee, or Device) is brand new to the entire bank ecosystem.
     * If the element is unknown, it registers it asynchronously for subsequent occurrences.
     *
     * @param entityType The entity dimension category (e.g., "PAYER", "BENEFICIARY", "DEVICE")
     * @param entityId   The unique value being validated (CIF, Merchant ID, or Fingerprint)
     * @return           true if the entity is completely new to the banking ecosystem.
     */
    public boolean checkAndRegisterEcosystemNovelty(String entityType, String entityId) throws ExecutionException, InterruptedException, TimeoutException {
        if (entityType == null || entityId == null) return false;

        // Generate explicit target keys: bloom:ecosystem:payer, bloom:ecosystem:device, etc.
        String filterKey = "bloom:ecosystem:" + entityType.toLowerCase();

        // 1. Build check membership arguments via native module commands (BF.EXISTS)
        CommandArgs<String, String> args = new CommandArgs<>(codec)
                .addKey(filterKey)
                .add(entityId);

        // 2. Dispatch command directly down into the Netty channel ring
        RedisFuture<Long> checkFuture = asyncCommands.dispatch(
                ProbabilisticCommand.BF_EXISTS, new IntegerOutput<>(codec), args
        );

        // 3. Break type-ambiguity and use handle() to catch empty keys block-free
        CompletableFuture<Long> recoveredFuture = checkFuture.toCompletableFuture().handle((result, throwable) -> {
            if (throwable != null) {
                String msg = throwable.getMessage();
                if (msg != null && (msg.contains(NOT_FOUND) || msg.contains(NOT_FOUND1))) {
                    // Auto-provision a massive global filter: Error-rate 0.001 (99.9% accuracy), Initial Capacity: 10,000,000 items
                    CommandArgs<String, String> initArgs = new CommandArgs<>(codec)
                            .addKey(filterKey).add("0.001").add("10000000");
                    asyncCommands.dispatch(ProbabilisticCommand.BF_RESERVE, new StatusOutput<>(codec), initArgs);
                }
                return 0L; // Fallback to 0 (Not seen before) if database is cold
            }
            return result != null ? result : 0L;
        });

        // 4. Block precisely ONCE within a strict 4ms SLA budget
        Long matchResult = recoveredFuture.get(4, TimeUnit.MILLISECONDS);
        boolean existsInEcosystem = (matchResult == 1L);

        // 5. Fire-and-Forget Registration: If the entity is brand new, register it asynchronously
        if (!existsInEcosystem) {
            CommandArgs<String, String> addArgs = new CommandArgs<>(codec)
                    .addKey(filterKey)
                    .add(entityId);
            // Non-blocking write pass onto Netty, bypassing future tracking handles
            asyncCommands.dispatch(ProbabilisticCommand.BF_ADD, new IntegerOutput<>(codec), addArgs);
        }

        // Returns true if the entity is NEW (does not exist in the global ecosystem filter)
        return !existsInEcosystem;
    }

}
