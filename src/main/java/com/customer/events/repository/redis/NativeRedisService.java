package com.customer.events.repository.redis;

import com.customer.events.config.NativeThreadEngine;
import com.customer.events.config.RedisKeys;
import com.customer.events.model.CoreBankingEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.Range;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScriptOutputType;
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
import lombok.extern.slf4j.Slf4j;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
public class NativeRedisService {
    public static final String NOT_FOUND = "not found";
    public static final String NOT_FOUND1 = "key is not found";
    private final StatefulRedisConnection<String, String> connection; // Retain explicit connection reference
    private final RedisAsyncCommands<String, String> asyncCommands;
    private static final StringCodec STRING_CODEC_UTF8 = StringCodec.UTF8;
    private final ObjectMapper mapper = new ObjectMapper();
    private final long pipelineReadTimeoutMs;
    private final long evalTimeoutMs;
    private final long persistTimeoutMs;
    private final long zcardTimeoutMs;

    // Loop-Free Lua Script executing dynamic Lookback Bounds Pruning & Merging inside Redis C-Kernel
    private static final String LUA_MULTI_INDEX_HYDRATION_SCRIPT =
            "--!df flags=allow-undeclared-keys\n" +
            """
                    -- Lua Script: Multi-Index Pointer & Document Hydration Engine (Optimized)
                    
                    -- KEYS[1]: profile:{payerCif}:events
                    -- KEYS[2]: profile:{payeeCif}:events
                    -- KEYS[3]: device:{deviceId}:events
                    -- KEYS[4]: global:cuckoo:beneficiaries
                    -- KEYS[5]: profile:{payerCif}:hll:bens
                    ---------------------------------------
                    
                    -- ARGV[1]: Minimum Allowed Timestamp Boundary
                    -- ARGV[2]: Maximum Allowed Timestamp Boundary
                    -- ARGV[3]: Target Counterparty Element String
                    
                    local min_s = ARGV[1]
                    local max_s = ARGV[2]
                    local target_el = ARGV[3]
                    
                    -- ============================================================
                    -- 1. FETCH ORDERED EVENT IDs
                    -----------------------------
                    
                    -- ZRANGEBYSCORE returns an empty array for missing keys,
                    -- so no EXISTS check is required.
                    -- ============================================================
                    
                    local payer_ids = redis.call( 'ZRANGEBYSCORE', KEYS[1], min_s, max_s )
                    
                    local payee_ids = redis.call( 'ZRANGEBYSCORE', KEYS[2], min_s, max_s )
                    
                    local device_ids = redis.call( 'ZRANGEBYSCORE', KEYS[3], min_s, max_s )
                    
                    -- ============================================================
                    -- 2. BUILD UNIQUE METADATA KEYS
                    --------------------------------
                    
                    -- First-seen ordering is deterministic:
                    -- payer -> payee -> device
                    ---------------------------
                    
                    -- This avoids:
                    --   - separate unique_ids -> meta_keys transformation
                    --   - unordered pairs() iteration
                    -- ============================================================
                    
                    local meta_keys = {}
                    local seen = {}
                    local event_ids = {}
                    
                    local function collect_unique_meta_keys(ids)
                    for i = 1, #ids do
                    local id = ids[i]
                        if not seen[id] then
                            seen[id] = true
                            event_ids[#event_ids + 1] = id
                            meta_keys[#meta_keys + 1] = 'metadata:event:' .. id
                        end
                    end
                    end
                    
                    collect_unique_meta_keys(payer_ids)
                    collect_unique_meta_keys(payee_ids)
                    collect_unique_meta_keys(device_ids)
                    
                    -- ============================================================
                    -- 3. EVALUATE PROBABILISTIC TIERS
                    -- ============================================================
                    
                    local cuckoo_ex = 0
                    
                    if target_el ~= "" then
                      cuckoo_ex = redis.call( 'CF.EXISTS', KEYS[4], target_el )
                    end
                    
                    if target_el ~= "" then
                      redis.call( 'PFADD', KEYS[5], target_el )
                    end
                    
                    local hll_cnt = redis.call( 'PFCOUNT', KEYS[5] )
                    
                    -- ============================================================
                    -- 4. HYDRATE UNIQUE DOCUMENTS WITH ONE MGET
                    -- ============================================================
                    
                    -- MGET returns values in exactly the same order as meta_keys.
                    
                    -- Build:
                    -- hydrated_documents[event_id] = event_data
                    -- ============================================================
                    
                    local hydrated_documents = {}
                    
                    if #meta_keys > 0 then
                      local documents = redis.call('MGET', unpack(meta_keys) )
                    
                    for i = 1, #event_ids do
                        local event_data = documents[i]
                    
                        if event_data then
                            -- Flat interleaved map so Redis/Dragonfly can return it as an array:
                            -- [ event_id_1, document_1, event_id_2, document_2, ... ]
                            hydrated_documents[#hydrated_documents + 1] = event_ids[i]
                            hydrated_documents[#hydrated_documents + 1] = event_data
                        end
                    end
                    
                    end
                    
                    -- Lua tables returned to Redis are represented as arrays.
                    -- Therefore hydrated_documents is a flat interleaved map.
                    --
                    
                    -- ============================================================
                    -- 5. PACKAGE MULTI-INDEXED FLAT RESPONSE MATRIX
                    ------------------------------------------------
                    
                    -- Example:
                        -- [
                        -- "cuckoo_novelty", "1",
                        -- "hll_cardinality", "42",
                        -- "payer_ids", {"101", "102"},
                        -- "payee_ids", {"102", "103"},
                        -- "device_ids", {"104"},
                        -- "hydrated_documents", {
                        -- "101", "{...}",
                        -- "102", "{...}",
                        -- "103", "{...}",
                        -- "104", "{...}"
                        -- }
                     -- ]
                    -- ============================================================
                    
                    return {
                    "cuckoo_novelty", tostring(cuckoo_ex),
                    "hll_cardinality", tostring(hll_cnt),
                    "payer_ids", payer_ids,
                    "payee_ids", payee_ids,
                    "device_ids", device_ids,
                    "hydrated_documents", hydrated_documents
                    }
                    
                    """;


    public NativeRedisService(String redisHost, int redisPort) {
        this(redisHost, redisPort, 6L, 15L, 5L, 10L);
    }

    /**
     * Uses one barrier timeout for every Redis future wait. Intended for Testcontainers
     * and other higher-latency environments where the production SLA waits are too tight.
     */
    public NativeRedisService(String redisHost, int redisPort, long commandTimeoutMs) {
        this(redisHost, redisPort, commandTimeoutMs, commandTimeoutMs, commandTimeoutMs, commandTimeoutMs);
    }

    private NativeRedisService(String redisHost, int redisPort,
                               long pipelineReadTimeoutMs, long evalTimeoutMs,
                               long persistTimeoutMs, long zcardTimeoutMs) {
        this.pipelineReadTimeoutMs = pipelineReadTimeoutMs;
        this.evalTimeoutMs = evalTimeoutMs;
        this.persistTimeoutMs = persistTimeoutMs;
        this.zcardTimeoutMs = zcardTimeoutMs;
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
     * INDEPENDENT METHOD: PROBABILISTIC PARALLEL LOOKUP (PIPELINE A)
     * Executes atomic probabilistic checking across a single connection-level dispatch array pass.
     */
    public ProbabilisticMetricsBatch fetchAllProbabilisticMetrics(String perspectiveType, String entityId,
                                                                  CoreBankingEvent event, String targetUniqueElement) {
        String pType = RedisKeys.lens(perspectiveType);
        String cmsKey = RedisKeys.cms(pType, entityId);
        String hllKey = RedisKeys.hllBens(entityId);
        String cuckooKey = RedisKeys.cuckooBeneficiaries();
        String counterpartyId = event.getCounterpartyId();
        String eventType = event.getEventType();

        List<RedisCommand<String, String, ?>> nativeBatchPipeline = new ArrayList<>(5);

        CommandArgs<String, String> cfArgs = new CommandArgs<>(STRING_CODEC_UTF8).addKey(cuckooKey).add(counterpartyId);
        Command<String, String, Long> cfCmd = new Command<>(ProbabilisticCommand.CF_EXISTS, new IntegerOutput<>(STRING_CODEC_UTF8), cfArgs);
        AsyncCommand<String, String, Long> cfAsync = new AsyncCommand<>(cfCmd);
        nativeBatchPipeline.add(cfAsync);

        CommandArgs<String, String> cmsIncrArgs = new CommandArgs<>(STRING_CODEC_UTF8).addKey(cmsKey).add(eventType).add(1);
        nativeBatchPipeline.add(new AsyncCommand<>(new Command<>(ProbabilisticCommand.CMS_INCRBY, new IntegerListOutput<>(STRING_CODEC_UTF8), cmsIncrArgs)));

        CommandArgs<String, String> cmsQueryArgs = new CommandArgs<>(STRING_CODEC_UTF8).addKey(cmsKey).add(eventType);
        Command<String, String, List<Long>> cmsQueryCmd = new Command<>(ProbabilisticCommand.CMS_QUERY, new IntegerListOutput<>(STRING_CODEC_UTF8), cmsQueryArgs);
        AsyncCommand<String, String, List<Long>> cmsQueryAsync = new AsyncCommand<>(cmsQueryCmd);
        nativeBatchPipeline.add(cmsQueryAsync);

        CompletableFuture<Long> cfFuture = cfAsync.toCompletableFuture();
        CompletableFuture<List<Long>> cmsFuture = cmsQueryAsync.toCompletableFuture();
        CompletableFuture<Long> hllFuture = null;

        if (RedisKeys.tracksHyperLogLog(pType) && targetUniqueElement != null && !targetUniqueElement.trim().isEmpty()) {
            CommandArgs<String, String> hllAddArgs = new CommandArgs<>(STRING_CODEC_UTF8).addKey(hllKey).add(targetUniqueElement);
            nativeBatchPipeline.add(new AsyncCommand<>(new Command<>(ProbabilisticCommand.PF_ADD, new IntegerOutput<>(STRING_CODEC_UTF8), hllAddArgs)));

            CommandArgs<String, String> hllCountArgs = new CommandArgs<>(STRING_CODEC_UTF8).addKey(hllKey);
            Command<String, String, Long> hllCountCmd = new Command<>(ProbabilisticCommand.PF_COUNT, new IntegerOutput<>(STRING_CODEC_UTF8), hllCountArgs);
            AsyncCommand<String, String, Long> hllCountAsync = new AsyncCommand<>(hllCountCmd);
            nativeBatchPipeline.add(hllCountAsync);
            hllFuture = hllCountAsync.toCompletableFuture();
        }

        cfFuture.handle((res, ex) -> {
            if (ex != null && ex.getMessage() != null && (ex.getMessage().contains(NOT_FOUND)
                    || ex.getMessage().contains(NOT_FOUND1))) {
                CommandArgs<String, String> init = new CommandArgs<>(STRING_CODEC_UTF8).addKey(cuckooKey).add("10000000");
                asyncCommands.dispatch(ProbabilisticCommand.CF_RESERVE, new StatusOutput<>(STRING_CODEC_UTF8), init);
            }
            return res;
        });

        cmsFuture.handle((res, resEx) -> {
            if (resEx != null && resEx.getMessage() != null && (resEx.getMessage().contains(NOT_FOUND)
                    || resEx.getMessage().contains(NOT_FOUND1))) {
                CommandArgs<String, String> init = new CommandArgs<>(STRING_CODEC_UTF8).addKey(cmsKey).add("0.001").add("0.99");
                asyncCommands.dispatch(ProbabilisticCommand.CMS_INITBY, new StatusOutput<>(STRING_CODEC_UTF8), init);
            }
            return res;
        });

        connection.dispatch(nativeBatchPipeline);

        try {
            if (hllFuture != null) {
                CompletableFuture.allOf(cfFuture, cmsFuture, hllFuture).get(pipelineReadTimeoutMs, TimeUnit.MILLISECONDS);
            } else {
                CompletableFuture.allOf(cfFuture, cmsFuture).get(pipelineReadTimeoutMs, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Pipelined database batch lookups timed out at read barrier.", e);
        } catch (ExecutionException | TimeoutException e) {
            log.error("Pipelined database batch lookups timed out at read barrier.", e);
        }

        long cfResult = cfFuture.isDone() && !cfFuture.isCompletedExceptionally() ? cfFuture.join() : 0L;
        List<Long> cmsResult = cmsFuture.isDone() && !cmsFuture.isCompletedExceptionally() ? cmsFuture.join() : Collections.singletonList(0L);
        long hllResult = (hllFuture != null && hllFuture.isDone() && !hllFuture.isCompletedExceptionally()) ? hllFuture.join() : 0L;

        boolean isNewConnection = (cfResult == 0L);
        if (isNewConnection) {
            CommandArgs<String, String> addArgs = new CommandArgs<>(STRING_CODEC_UTF8).addKey(cuckooKey).add(counterpartyId);
            asyncCommands.dispatch(ProbabilisticCommand.CF_ADD, new IntegerOutput<>(STRING_CODEC_UTF8), addArgs);
        }

        long velocityEstimate = (cmsResult != null && !cmsResult.isEmpty()) ? cmsResult.getFirst() : 0L;
        return new ProbabilisticMetricsBatch(isNewConnection, velocityEstimate, hllResult, isNewConnection);
    }


    /**
     * INDEPENDENT MONOLITHIC CONTEXT RETRIEVER:
     * Pulls chronological mapping pointer lists alongside a flat, deduplicated JSON document array in exactly 1 RTT pass.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> getMultiIndexedContextMatrix(String payerCif, String payeeCif, String deviceId,
                                                            String uniqueTargetCounterparty, long lookbackWindowSeconds) throws Exception {
        String payerTimelineKey = RedisKeys.timeline("PAYER", payerCif);
        String payeeTimelineKey = (payeeCif != null && !payeeCif.isBlank()) ? RedisKeys.timeline("PAYEE", payeeCif) : "";
        String deviceTimelineKey = (deviceId != null && !deviceId.isBlank()) ? RedisKeys.timeline("DEVICE", deviceId) : "";
        String cuckooRegistryKey = RedisKeys.cuckooBeneficiaries();
        String payerHllKey = RedisKeys.hllBens(payerCif);

        long maxTimestamp = System.currentTimeMillis();
        long minTimestamp = maxTimestamp - (lookbackWindowSeconds * 1000);

        String[] targetKeys = new String[]{ payerTimelineKey, payeeTimelineKey, deviceTimelineKey, cuckooRegistryKey, payerHllKey };
        String[] scriptArgs = new String[]{ String.valueOf(minTimestamp), String.valueOf(maxTimestamp), (uniqueTargetCounterparty != null ? uniqueTargetCounterparty : "") };

        List<Object> rawOutputList = (List<Object>) asyncCommands.eval(
                LUA_MULTI_INDEX_HYDRATION_SCRIPT, ScriptOutputType.MULTI, targetKeys, scriptArgs
        ).toCompletableFuture().get(evalTimeoutMs, TimeUnit.MILLISECONDS);

        Map<String, Object> executionResultMap = new HashMap<>(6, 1F);
        Iterator<Object> iterator = rawOutputList.iterator();
        while (iterator.hasNext()) {
            String coordinateLabel = (String) iterator.next();
            Object dataPayload = iterator.next();
            executionResultMap.put(coordinateLabel, dataPayload);
        }


        // Async non-blocking background ecosystem update step
        if ("0".equals(executionResultMap.get("cuckoo_novelty"))) {
            if (uniqueTargetCounterparty != null && !uniqueTargetCounterparty.isBlank()) {
                CommandArgs<String, String> addArgs = new CommandArgs<>(STRING_CODEC_UTF8).addKey(cuckooRegistryKey).add(uniqueTargetCounterparty);
                asyncCommands.dispatch(ProbabilisticCommand.CF_ADD, new IntegerOutput<>(STRING_CODEC_UTF8), addArgs);
            }
        }

        return executionResultMap;
    }




    /**
     * INDEPENDENT METHOD: ATOMIC MULTI-KEY PERSISTENCE ROUTINE (PIPELINE B WRITES)
     * Commits individual rules score maps into the event document envelope while modifying profile risk vectors.
     * PIPELINE B (WRITES - CRITICAL SYNC PATH COMMIT)
     */
    public void persistScoredEventStateAsync(String perspectiveType, String entityId, CoreBankingEvent event, long maxRetentionWindowSeconds, double calculatedCompositeScore) throws Exception {
        if (perspectiveType == null || entityId == null || event == null) return;
        String timelineKey = RedisKeys.timeline(perspectiveType, entityId);
        String metadataKey = RedisKeys.metadata(event.getEventId());
        String riskProfileKey = RedisKeys.risk(event.getPayerCif());
        long now = event.getEventTimestamp();
        long cutoff = now - (maxRetentionWindowSeconds * 1000);
        Map<String, Object> metadataEnvelope = new LinkedHashMap<>();
        metadataEnvelope.put("event_id", event.getEventId());
        metadataEnvelope.put("event_type", event.getEventType());
        metadataEnvelope.put("timestamp", now);
        metadataEnvelope.put("event_score", calculatedCompositeScore);
        metadataEnvelope.put("rule_scores", event.getRuleScores());
        metadataEnvelope.put("payload", event.getPayload());
        String serializedMeta = mapper.writeValueAsString(metadataEnvelope);
        Range<Double> evictionRange = Range.from(Range.Boundary.unbounded(), Range.Boundary.excluding((double) cutoff));
        asyncCommands.multi().thenRun(() -> {
            asyncCommands.zremrangebyscore(timelineKey, evictionRange);
            asyncCommands.zadd(timelineKey, now, event.getEventId());
            asyncCommands.zremrangebyrank(timelineKey, 0, -101);
            asyncCommands.setex(metadataKey, maxRetentionWindowSeconds, serializedMeta);
            asyncCommands.hset(riskProfileKey, "current_score", String.valueOf(event.getTotalCompositeScore()));
            asyncCommands.hset(riskProfileKey, "last_evaluated_event", event.getEventId());
            asyncCommands.hset(riskProfileKey, "last_updated_ts", String.valueOf(now));
            asyncCommands.exec();
        }).toCompletableFuture().get(persistTimeoutMs, TimeUnit.MILLISECONDS);
    }


    /**
     * Lua cannot return a string-keyed table as a Redis map, so hydration is a flat
     * interleaved array: [eventId, document, eventId, document, ...].
     */
    public static Map<String, String> toEventDocumentMap(Object hydratedDocuments) {
        if (!(hydratedDocuments instanceof List<?> pairs) || pairs.isEmpty()) {
            return Map.of();
        }

        int size = pairs.size();
        Map<String, String> documentsByEventId = new LinkedHashMap<>(size, 1F);
        Iterator<?> iterator = pairs.iterator();
        while(iterator.hasNext()){
            Object eventId = iterator.next();
            Object document = iterator.next();
            if (eventId instanceof String k1 && document instanceof String v1) {
                documentsByEventId.put(k1, v1);
            }
        }
        return documentsByEventId;
    }

    public long getTimelineCard(String redisKey) throws ExecutionException, InterruptedException, TimeoutException {
        Long card = asyncCommands.zcard(redisKey).toCompletableFuture().get(zcardTimeoutMs, TimeUnit.MILLISECONDS);
        return card != null ? card : 0L;
    }


}
