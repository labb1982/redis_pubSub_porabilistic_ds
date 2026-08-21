package com.customer.events.repository.redis;

import com.customer.events.config.NativeThreadEngine;
import com.customer.events.model.CoreBankingEvent;
import io.lettuce.core.KeyValue;
import io.lettuce.core.Range;
import io.lettuce.core.RedisClient;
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


    /**
     * PIPELINE A (READS): Single network invocation pass utilizing Lettuce low-level batching.
     * Consolidates Cuckoo, Count-Min Sketch, HyperLogLog, AND Ecosystem Bloom Filter checks into 1 packet.
     */
    public ProbabilisticMetricsBatch fetchAllProbabilisticMetrics(String perspectiveType, String entityId,
                                                                  CoreBankingEvent event, String targetUniqueElement)  {
        String pType = perspectiveType.toUpperCase();
        String cfKey = "cuckoo:" + pType + ":" + entityId;
        String cmsKey = "cms:" + pType + ":" + entityId;
        String hllKey = "hll:" + pType + ":" + entityId;
        String ecoKey = "bloom:ecosystem:" + pType.toLowerCase();

        String counterpartyId = event.getCounterpartyId();
        String eventType = event.getEventType();

        List<RedisCommand<String, String, ?>> nativeBatchPipeline = new ArrayList<>(6);

        // 1. Static Core Metrics Allocations (Cuckoo Filter + Count-Min Sketch)
        CommandArgs<String, String> cfArgs = new CommandArgs<>(codec).addKey(cfKey).add(counterpartyId);
        Command<String, String, Long> cfCmd = new Command<>(ProbabilisticCommand.CF_EXISTS, new IntegerOutput<>(codec), cfArgs);
        AsyncCommand<String, String, Long> cfAsync = new AsyncCommand<>(cfCmd);
        nativeBatchPipeline.add(cfAsync);

        CommandArgs<String, String> cmsIncrArgs = new CommandArgs<>(codec).addKey(cmsKey).add(eventType).add(1);
        nativeBatchPipeline.add(new AsyncCommand<>(new Command<>(ProbabilisticCommand.CMS_INCRBY, new IntegerListOutput<>(codec), cmsIncrArgs)));

        CommandArgs<String, String> cmsQueryArgs = new CommandArgs<>(codec).addKey(cmsKey).add(eventType);
        Command<String, String, List<Long>> cmsQueryCmd = new Command<>(ProbabilisticCommand.CMS_QUERY, new IntegerListOutput<>(codec), cmsQueryArgs);
        AsyncCommand<String, String, List<Long>> cmsQueryAsync = new AsyncCommand<>(cmsQueryCmd);
        nativeBatchPipeline.add(cmsQueryAsync);

        // 2. Global Ecosystem Presence Check (Bloom Filter Integration)
        CommandArgs<String, String> ecoArgs = new CommandArgs<>(codec).addKey(ecoKey).add(entityId);
        Command<String, String, Long> ecoCmd = new Command<>(ProbabilisticCommand.BF_EXISTS, new IntegerOutput<>(codec), ecoArgs);
        AsyncCommand<String, String, Long> ecoAsync = new AsyncCommand<>(ecoCmd);
        nativeBatchPipeline.add(ecoAsync);

        CompletableFuture<Long> cfFuture = cfAsync.toCompletableFuture();
        CompletableFuture<List<Long>> cmsFuture = cmsQueryAsync.toCompletableFuture();
        CompletableFuture<Long> ecoFuture = ecoAsync.toCompletableFuture();

        // 3. Dynamic Configurable Cardinality Hook Allocation (HyperLogLog)
        CompletableFuture<Long> hllFuture = null;
        if (targetUniqueElement != null && !targetUniqueElement.trim().isEmpty()) {
            CommandArgs<String, String> hllAddArgs = new CommandArgs<>(codec).addKey(hllKey).add(targetUniqueElement);
            nativeBatchPipeline.add(new AsyncCommand<>(new Command<>(ProbabilisticCommand.PF_ADD, new IntegerOutput<>(codec), hllAddArgs)));

            CommandArgs<String, String> hllCountArgs = new CommandArgs<>(codec).addKey(hllKey);
            Command<String, String, Long> hllCountCmd = new Command<>(ProbabilisticCommand.PF_COUNT, new IntegerOutput<>(codec), hllCountArgs);
            AsyncCommand<String, String, Long> hllCountAsync = new AsyncCommand<>(hllCountCmd);
            nativeBatchPipeline.add(hllCountAsync);

            hllFuture = hllCountAsync.toCompletableFuture();
        }

        // 4. Register Netty thread callbacks to automatically reserve missing keys
        cfFuture.handle((res, ex) -> {
            if (ex != null && ex.getMessage() != null && (ex.getMessage().contains("not found") || ex.getMessage().contains("key is not found"))) {
                CommandArgs<String, String> init = new CommandArgs<>(codec).addKey(cfKey).add("10000");
                asyncCommands.dispatch(ProbabilisticCommand.CF_RESERVE, new StatusOutput<>(codec), init);
            }
            return res;
        });

        cmsFuture.handle((res, resEx) -> {
            if (resEx != null && resEx.getMessage() != null && (resEx.getMessage().contains("not found") || resEx.getMessage().contains("key is not found"))) {
                CommandArgs<String, String> init = new CommandArgs<>(codec).addKey(cmsKey).add("0.001").add("0.99");
                asyncCommands.dispatch(ProbabilisticCommand.CMS_INITBY, new StatusOutput<>(codec), init);
            }
            return res;
        });

        ecoFuture.handle((res, ecoEx) -> {
            if (ecoEx != null && ecoEx.getMessage() != null && (ecoEx.getMessage().contains("not found") || ecoEx.getMessage().contains("key is not found"))) {
                CommandArgs<String, String> init = new CommandArgs<>(codec).addKey(ecoKey).add("0.001").add("10000000");
                asyncCommands.dispatch(ProbabilisticCommand.BF_RESERVE, new StatusOutput<>(codec), init);
            }
            return res;
        });

        // 5. TRUE BATCH NETWORK DISPATCH
        connection.dispatch(nativeBatchPipeline);

        // 6. Await execution sync barrier under 6ms SLA budget
        try {
            if (hllFuture != null) {
                CompletableFuture.allOf(cfFuture, cmsFuture, ecoFuture, hllFuture).get(6, TimeUnit.MILLISECONDS);
            } else {
                CompletableFuture.allOf(cfFuture, cmsFuture, ecoFuture).get(6, TimeUnit.MILLISECONDS);
            }
        } catch (Exception e) {
            System.err.println("Pipelined database batch lookups exceeded 6ms boundary limit.");
        }

        long cfResult = cfFuture.isDone() && !cfFuture.isCompletedExceptionally() ? cfFuture.join() : 0L;
        List<Long> cmsResult = cmsFuture.isDone() && !cmsFuture.isCompletedExceptionally() ? cmsFuture.join() : Collections.singletonList(0L);
        long ecoResult = ecoFuture.isDone() && !ecoFuture.isCompletedExceptionally() ? ecoFuture.join() : 1L;
        long hllResult = (hllFuture != null && hllFuture.isDone() && !hllFuture.isCompletedExceptionally()) ? hllFuture.join() : 0L;

        // 7. Fire-and-forget async updates for new elements
        boolean isNewConnection = (cfResult == 0L);
        if (isNewConnection) {
            CommandArgs<String, String> addArgs = new CommandArgs<>(codec).addKey(cfKey).add(counterpartyId);
            asyncCommands.dispatch(ProbabilisticCommand.CF_ADD, new IntegerOutput<>(codec), addArgs);
        }

        boolean isNewToEcosystem = (ecoResult == 0L);
        if (isNewToEcosystem) {
            CommandArgs<String, String> addArgs = new CommandArgs<>(codec).addKey(ecoKey).add(entityId);
            asyncCommands.dispatch(ProbabilisticCommand.BF_ADD, new IntegerOutput<>(codec), addArgs);
        }

        long velocityEstimate = (cmsResult != null && !cmsResult.isEmpty()) ? cmsResult.getFirst() : 0L;
        return new ProbabilisticMetricsBatch(isNewConnection, velocityEstimate, hllResult, isNewToEcosystem);

    }
    /**
     * PIPELINE B (WRITES - REAL-TIME SERVICE PATH): Synchronous memory state updater to commit
     * heterogeneous tracking markers before the payment gateway finalizes the transaction response.
     */
    public void updateGenericTimelineAsync(String perspectiveType, String entityId,
                                           CoreBankingEvent event, long lookbackWindowSec) throws ExecutionException, InterruptedException, TimeoutException {
        if (perspectiveType == null || entityId == null || event == null) return;
        String timelineKey = "timeline:" + perspectiveType.toUpperCase() + ":" + entityId;
        String metadataKey = "metadata:event:" + event.getEventId();
        long now = event.getEventTimestamp();
        long cutoff = now - (lookbackWindowSec * 1000);

        String serializedMeta = String.format("{\"event_type\":\"%s\",\"timestamp\":%d,\"payload\":%s}",
                event.getEventType(), now, event.getPayload());

        Range<Double> evictionRange = Range.from(Range.Boundary.unbounded(), Range.Boundary.excluding((double) cutoff));

        asyncCommands.multi().thenRun(() -> {
            asyncCommands.zremrangebyscore(timelineKey, evictionRange); // Type-safe eviction boundary
            asyncCommands.zadd(timelineKey, (double) now, event.getEventId());
            asyncCommands.zremrangebyrank(timelineKey, 0, -101);
            asyncCommands.setex(metadataKey, lookbackWindowSec, serializedMeta);
            asyncCommands.exec();
        }).toCompletableFuture().get(5, TimeUnit.MILLISECONDS); // Hard 5ms constraint for real-time thread safety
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



}
