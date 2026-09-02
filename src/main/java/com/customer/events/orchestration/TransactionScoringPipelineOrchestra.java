package com.customer.events.orchestration;

import com.customer.events.config.MultiPerspectiveExtractor;
import com.customer.events.config.RedisKeys;
import com.customer.events.eval.IntegratedScoringEvaluator;
import com.customer.events.model.CoreBankingEvent;
import com.customer.events.model.RuleConfig;
import com.customer.events.model.TimelineEvent;
import com.customer.events.persistence.PerspectiveContext;
import com.customer.events.repository.RuleCacheService;
import com.customer.events.repository.redis.NativeRedisService;
import com.customer.events.repository.redis.ProbabilisticMetricsBatch;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.*;

public class TransactionScoringPipelineOrchestra {
    private final MultiPerspectiveExtractor perspectiveExtractor;
    private final RuleCacheService ruleCacheService;
    private final IntegratedScoringEvaluator scoringEvaluator;
    private final NativeRedisService redisService;
    private final ObjectMapper mapper = new ObjectMapper();
//    private final ExecutorService virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();

    // Configurable Lookback Retrieval Metric Context Bounds (Last 24 Hours)
    private static final long TIME_RETRIEVAL_LOOKBACK_SEC = 86400;

    public TransactionScoringPipelineOrchestra(MultiPerspectiveExtractor pe, RuleCacheService rc,
                                               IntegratedScoringEvaluator se, NativeRedisService rs) {
        this.perspectiveExtractor = pe;
        this.ruleCacheService = rc;
        this.scoringEvaluator = se;
        this.redisService = rs;
    }


    /**
     * Unified Synchronous Process Conductor. Binds both Real-Time payment paths
     * and Kafka streaming event notifications seamlessly.
     * Orchestrates data retrieval and custom in-house validation rules execution.
     */
//    public CoreBankingEvent orchestrateTransactionScoring(CoreBankingEvent event) {
//        if (event == null) return null;
//
//        try {
//            // STEP 1: RESOLVE CORE LOOKUP ASSIGNMENTS
//            String currentPayerCif = event.getPayerCif();
//            String currentPayeeCif = event.getCounterpartyId();
//            String currentDeviceId = event.getDeviceFingerprint();
//
//            // STEP 2: MASTER SINGLE-ROUNDTRIP HYDRATION & PROBABILISTIC PASS
//            // Extracts all 24-hour histories AND executes Cuckoo/HLL checks inside 1 database operation block
//            Map<String, Object> masterHydrationContextMap = redisService.getCompleteHydratedContextMatrix(
//                    currentPayerCif, currentPayeeCif, currentDeviceId, currentPayeeCif, TIME_RETRIEVAL_LOOKBACK_SEC
//            );
//
//            // STEP 3: EXTRACT AND HYDRATE DISCRETE METADATA PAYLOADS
//            List<JsonNode> payerEventNodes = hydrateJsonStringCollection((List<String>) masterHydrationContextMap.get("payer_events"));
//            List<JsonNode> payeeEventNodes = hydrateJsonStringCollection((List<String>) masterHydrationContextMap.get("payee_events"));
//            List<JsonNode> deviceEventNodes = hydrateJsonStringCollection((List<String>) masterHydrationContextMap.get("device_events"));
//
//            // STEP 4: EXTRACT PROBABILISTIC COUNTERS COMPILED BY THE REDIS KERNEL
//            String cuckooMarker = (String) masterHydrationContextMap.get("cuckoo_novelty");
//            String hllCardMarker = (String) masterHydrationContextMap.get("hll_cardinality");
//
//            boolean isNewToEcosystem = "0".equals(cuckooMarker);
//            long runningDistinctBeneficiaryCount = 0L;
//            try {
//                if (hllCardMarker != null) runningDistinctBeneficiaryCount = Long.parseLong(hllCardMarker);
//            } catch (Exception e) {}
//
//            // STEP 5: DELEGATE ENTIRE DATA MATRIX TO YOUR IN-HOUSE SCRIPT ENGINE
//            // Your custom logic has instant, loop-free visibility over all histories and metrics parameters
//            double scriptComputedRiskScore = executeInHouseRuleScriptEngine(
//                    event,
//                    isNewToEcosystem,
//                    runningDistinctBeneficiaryCount,
//                    payerEventNodes,
//                    payeeEventNodes,
//                    deviceEventNodes
//            );
//            event.addScore("in_house_master_monolithic_script", scriptComputedRiskScore);
//
//            // STEP 6: ASYNCHRONOUS STATE ADVANCEMENT (Pipeline B Writes Pass)
//            List<PerspectiveContext> contexts = perspectiveExtractor.extract(event);
//            for (PerspectiveContext context : contexts) {
//                redisService.persistScoredEventStateAsync(
//                        context.getType(), context.getEntityId(), event, TIME_RETRIEVAL_LOOKBACK_SEC, scriptComputedRiskScore
//                );
//            }
//        } catch (Exception e) {
//            System.err.println("Critical breakdown inside execution loop: " + e.getMessage());
//        }
//
//        return event;
//    }

//    private List<JsonNode> hydrateJsonStringCollection(List<String> rawJsonStrings) {
//        if (rawJsonStrings == null || rawJsonStrings.isEmpty()) return Collections.emptyList();
//        List<JsonNode> nodes = new ArrayList<>(rawJsonStrings.size());
//        for (String json : rawJsonStrings) {
//            if (json != null) {
//                try { nodes.add(mapper.readTree(json)); } catch (Exception e) {}
//            }
//        }
//        return nodes;
//    }

//    boolean isNewToEcosystem,
//    long distinctBeneficiaryCount,
//    List<JsonNode> payerEvents,
//    List<JsonNode> payeeEvents,
//    List<JsonNode> deviceEvents
    private double executeInHouseRuleScriptEngine(CoreBankingEvent currentEvent,
                                                  Map<String, Object> contextMatrix) throws JsonProcessingException {

        // STEP 2: BUILD POINTER LOOKUP ENGINE MAP FOR UNIFIED OBJECTS
        // hydrated_documents is event_id -> JSON document, matching persistScoredEventStateAsync + Lua
        Map<String, String> rawJsonDocuments = asEventDocumentMap(contextMatrix.get("hydrated_documents"));
        Map<String, JsonNode> masterDocumentDictionary = new HashMap<>(Math.max(rawJsonDocuments.size(), 1), 1F);
        for (Map.Entry<String, String> entry : rawJsonDocuments.entrySet()) {
            if (entry.getValue() != null) {
                JsonNode node = mapper.readTree(entry.getValue());
                masterDocumentDictionary.put(entry.getKey(), node);
            }
        }

        // STEP 3: HIGH-SPEED IN-MEMORY RESOLUTION & TRACK PARTITIONING
        // Maps the flat document pool back to their respective keys using the raw pointer arrays
        List<JsonNode> payerEvents = mapPointersToDocuments((List<String>) contextMatrix.get("payer_ids"), masterDocumentDictionary);
        List<JsonNode> payeeEvents = mapPointersToDocuments((List<String>) contextMatrix.get("payee_ids"), masterDocumentDictionary);
        List<JsonNode> deviceEvents = mapPointersToDocuments((List<String>) contextMatrix.get("device_ids"), masterDocumentDictionary);

        // STEP 4: EXTRACT STATISTICAL PROBABILISTIC MARKERS
        boolean isNewToEcosystem = "0".equals(contextMatrix.get("cuckoo_novelty"));
        long distinctBeneficiaryCount = 0L;
        try {
            String hllStr = (String) contextMatrix.get("hll_cardinality");
            if (hllStr != null) distinctBeneficiaryCount = Long.parseLong(hllStr);
        } catch (Exception e) {}


        // Your custom in-house script runs validation logic over this clean data frame:
        // - isNewToEcosystem: Sourced directly from global:cuckoo:beneficiaries filter pass
        // - distinctBeneficiaryCount: Sourced dynamically from profile:{cif}:hll:bens counter
        // - payerEvents / payeeEvents / deviceEvents: 24-hour JSON histories
        return 0.0;
    }
    /**
     * Unified Synchronous Process Conductor. Binds both Real-Time payment paths
     * and Kafka streaming event notifications seamlessly.
     */
//    public CoreBankingEvent orchestrateTransactionScoring(CoreBankingEvent event) {
//        if (event == null) return null;
//
//        try {
//            // 1. DATA EXTRACTION STEP: Fetch 24-Hour Timeline via a Single-Pass Lua script
//            List<String> comprehensiveMetadataBlobs = redisService.getCompleteHydratedTimelineMatrix(
//                    event.getPayerCif(),
//                    event.getCounterpartyId(),
//                    event.getDeviceFingerprint(),
//                    TIME_RETRIEVAL_LOOKBACK_SEC
//            );
//
//            // Hydrate string payloads into JVM memory maps for script logic evaluation
//            List<TimelineEvent> sharedHydratedTimeline = new ArrayList<>(comprehensiveMetadataBlobs.size());
//            for (String rawJson : comprehensiveMetadataBlobs) {
//                if (rawJson != null) {
//                    JsonNode root = mapper.readTree(rawJson);
//                    sharedHydratedTimeline.add(new TimelineEvent(root.get("event_type").asText(), root.get("timestamp").asLong()));
//                }
//            }
//
//            // 2. POLYMORPHIC LENS EXTRACTION
//            List<PerspectiveContext> contexts = perspectiveExtractor.extract(event);
//            List<CompletableFuture<Void>> parallelTracks = new ArrayList<>(contexts.size());
//
//            // 3. FAN-OUT IN-MEMORY SCORING TRAVERSALS (Project Loom Virtual Tasks Engine)
//            for (PerspectiveContext context : contexts) {
//                CompletableFuture<Void> track = CompletableFuture.runAsync(() -> {
//                    try {
//                        evaluatePerspectiveThreatMatrix(context, event, sharedHydratedTimeline);
//                    } catch (Exception e) {
//                        System.err.printf("Local scoring trace failed on lens %s: %s%n", context.getType(), e.getMessage());
//                    }
//                }, virtualThreadExecutor);
//                parallelTracks.add(track);
//            }
//
//            // Synchronize cross-track evaluations with a hard circuit breaker at 35ms
//            CompletableFuture.allOf(parallelTracks.toArray(new CompletableFuture[0])).get(35, TimeUnit.MILLISECONDS);
//
//        } catch (Exception e) {
//            System.err.println("Critical pipeline orchestration sync path failure: " + e.getMessage());
//        }
//
//        return event;
//    }


    /**
     * Unified Orchestration Execution Pass.
     */
    public CoreBankingEvent orchestrateTransactionScoring(CoreBankingEvent event) {
        if (event == null) return null;

        try {
            // STEP 1: EXECUTE MASTER MULTI-INDEX RETRIEVAL PASS
            Map<String, Object> contextMatrix = redisService.getMultiIndexedContextMatrix(
                    event.getPayerCif(), event.getCounterpartyId(), event.getDeviceFingerprint(),
                    event.getCounterpartyId(), TIME_RETRIEVAL_LOOKBACK_SEC
            );

            // STEP 5: DELEGATE THE CLEAN, INDEPENDENT TRACKS TO YOUR IN-HOUSE SCRIPT ENGINE
            double scriptRiskScore = executeInHouseRuleScriptEngine(
                    event, contextMatrix
            );
            event.addScore("in_house_multi_index_script", scriptRiskScore);

            // STEP 6: ASYNCHRONOUS STATE ADVANCEMENT (Pipeline B Writes Pass)
            List<PerspectiveContext> contexts = perspectiveExtractor.extract(event);
            for (PerspectiveContext context : contexts) {
                redisService.persistScoredEventStateAsync(
                        context.getType(), context.getEntityId(), event, TIME_RETRIEVAL_LOOKBACK_SEC, scriptRiskScore
                );
            }
        } catch (Exception e) {
            System.err.println("Critical breakdown inside execution loop: " + e.getMessage());
        }

        return event;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> asEventDocumentMap(Object hydratedDocuments) {
        if (hydratedDocuments instanceof Map<?, ?> alreadyMapped) {
            Map<String, String> documents = new LinkedHashMap<>(alreadyMapped.size(), 1F);
            alreadyMapped.forEach((eventId, document) -> {
                if (eventId != null && document != null) {
                    documents.put(String.valueOf(eventId), String.valueOf(document));
                }
            });
            return documents;
        }
        return Map.of();
    }

    private List<JsonNode> mapPointersToDocuments(List<String> eventIds, Map<String, JsonNode> dictionary) {
        if (eventIds == null || eventIds.isEmpty()) return Collections.emptyList();
        List<JsonNode> orderedLenseNodes = new ArrayList<>(eventIds.size());
        for (String id : eventIds) {
            JsonNode matchingDoc = dictionary.get(id);
            if (matchingDoc != null) {
                orderedLenseNodes.add(matchingDoc);
            }
        }
        return orderedLenseNodes;
    }




    /**
     * TODO: need utilise the logic in actual rule engine
     *
     * @param ctx
     * @param event
     * @param sharedTimeline
     * @throws Exception
     */
    private void evaluatePerspectiveThreatMatrix(PerspectiveContext ctx, CoreBankingEvent event,
                                                 List<TimelineEvent> sharedTimeline) throws Exception {
        String pType = ctx.getType();
        String entityId = ctx.getEntityId();

        List<RuleConfig> activeRules = ruleCacheService.getRulesByAffectedEvent(event.getEventType());
        List<RuleConfig> targetedRules = new ArrayList<>();
        for (RuleConfig r : activeRules) {
            if (RedisKeys.lens(r.getTargetPerspective()).equals(pType)) targetedRules.add(r);
        }
        if (targetedRules.isEmpty()) return;

        // 1. Resolve dynamic analyst-driven parameters from heap configuration caches
        boolean trackCardinality = false;
        String mappingTokenField = null;
        for (RuleConfig rule : targetedRules) {
            if (rule.isTrackDistinctCardinality()) {
                trackCardinality = true;
                mappingTokenField = rule.getCardinalityTrackingKey();
                break;
            }
        }

        String resolvedUniqueElement = null;
        if (trackCardinality && mappingTokenField != null) {
            if ("counterparty_id".equalsIgnoreCase(mappingTokenField)) {
                resolvedUniqueElement = event.getCounterpartyId();
            } else if ("payer_cif".equalsIgnoreCase(mappingTokenField)) {
                resolvedUniqueElement = event.getPayerCif();
            } else {
                try {
                    JsonNode payloadTree = mapper.readTree(event.getPayload());
                    if (payloadTree.has(mappingTokenField)) {
                        resolvedUniqueElement = payloadTree.get(mappingTokenField).asText();
                    }
                } catch (Exception e) {
                }
            }
        }

        // 2. RUN INDEPENDENT RETRIEVAL PASS: Fetch O(1) Probabilistic Metrics using your direct Lettuce client
        ProbabilisticMetricsBatch probBatch = redisService.fetchAllProbabilisticMetrics(pType, entityId, event, resolvedUniqueElement);
        ctx.addMetric("COUNTERPARTY_NOVELTY", probBatch.isNewConnection() ? "NEW_CONNECTION" : "EXISTING");
        ctx.addMetric("VELOCITY_ESTIMATE", probBatch.getEstimatedVelocity());
        ctx.addMetric("DISTINCT_ENTITY_COUNT", probBatch.getDistinctCounterpartyCount());

        long totalCounterInCache = redisService.getTimelineCard(RedisKeys.timeline(pType, entityId));

        // 3. EVALUATOR COMPUTE: Map points out-of-band over the shared memory timeline matrix
        long maxLookbackSeconds = 0;
        for (RuleConfig rule : targetedRules) {
            double calculatedRiskScore = scoringEvaluator.evaluateIntegratedRule(rule, sharedTimeline, event, totalCounterInCache);
            if (calculatedRiskScore > 0.0) {
                event.addScore(rule.getRuleId(), calculatedRiskScore);
                if (rule.getVolumeCounterCache() != null && calculatedRiskScore >= rule.getBaseScore()) {
                    ctx.setTriggerGraphCheck(true);
                }
            }
            if (rule.getMaxTotalWindowSeconds() > maxLookbackSeconds)
                maxLookbackSeconds = rule.getMaxTotalWindowSeconds();
        }

        // 4. RUN INDEPENDENT PERSISTENCE PASS: Write-back data shapes cleanly via Pipeline B writes
        long windowSize = (maxLookbackSeconds > 0) ? maxLookbackSeconds : TIME_RETRIEVAL_LOOKBACK_SEC;
        double dynamicCompositeScore = event.getTotalCompositeScore();

        redisService.persistScoredEventStateAsync(pType, entityId, event, windowSize, dynamicCompositeScore);
    }

}
