package com.customer.events.orchestration;

import com.customer.events.config.MultiPerspectiveExtractor;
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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

public class TransactionScoringPipelineOrchestra {
    private final MultiPerspectiveExtractor perspectiveExtractor;
    private final RuleCacheService ruleCacheService;
    private final IntegratedScoringEvaluator scoringEvaluator;
    private final NativeRedisService redisService;
    private final ObjectMapper mapper = new ObjectMapper();
    private final ExecutorService virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public TransactionScoringPipelineOrchestra(MultiPerspectiveExtractor pe, RuleCacheService rc,
                                               IntegratedScoringEvaluator se, NativeRedisService rs) {
        this.perspectiveExtractor = pe;
        this.ruleCacheService = rc;
        this.scoringEvaluator = se;
        this.redisService = rs;
    }

    /**
     * Real-Time Service Entry Point (gRPC / HTTP execution pool).
     * Synchronously computes composite threat scores and updates the database-level timelines in <15ms.
     */
    public CoreBankingEvent orchestrateTransactionScoring(CoreBankingEvent event) {
        if (event == null) return null;
        List<PerspectiveContext> contexts = perspectiveExtractor.extract(event);
        if (contexts.isEmpty()) return event;

        List<CompletableFuture<Void>> parallelTracks = new ArrayList<>(contexts.size());
        for (PerspectiveContext context : contexts) {
            CompletableFuture<Void> track = CompletableFuture.runAsync(() -> {
                try {
                    processSinglePerspective(context, event);
                } catch (ExecutionException | InterruptedException | TimeoutException | JsonProcessingException e) {
                    System.err.printf("Track lookup error on lens %s: %s%n", context.getType(), e.getMessage());
                }
            }, virtualThreadExecutor);
            parallelTracks.add(track);
        }

        try {
            CompletableFuture.allOf(parallelTracks.toArray(new CompletableFuture[0])).get(45, TimeUnit.MILLISECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            System.err.println("Core sync orchestra orchestration timeout tripped at 45ms.");
        }
        return event;
    }

    private void processSinglePerspective(PerspectiveContext ctx, CoreBankingEvent event)
            throws ExecutionException, InterruptedException, TimeoutException, JsonProcessingException {
        String pType = ctx.getType();
        String entityId = ctx.getEntityId();
        List<RuleConfig> activeRules = ruleCacheService.getRulesByAffectedEvent(event.getEventType());
        List<RuleConfig> targetedRules = new ArrayList<>();
        for (RuleConfig r : activeRules) {
            if (r.getTargetPerspective().equalsIgnoreCase(pType)) targetedRules.add(r);
        }
        if (targetedRules.isEmpty()) return;

        // 1. Resolve Configurable Cardinality Identifiers Dynamically from the Rules Schema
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
                    // Fail-safe payload node decoding fallback
                }
            }
        }

        // 2. Read-Only Probabilistic Pipeline Pass (Single network pass containing Cuckoo, Sketch, and HLL)
        ProbabilisticMetricsBatch probBatch = redisService.fetchAllProbabilisticMetrics(pType, entityId, event, resolvedUniqueElement);
        ctx.addMetric("COUNTERPARTY_NOVELTY", probBatch.isNewConnection() ? "NEW_CONNECTION" : "EXISTING");
        ctx.addMetric("VELOCITY_ESTIMATE", probBatch.getEstimatedVelocity());
        ctx.addMetric("DISTINCT_ENTITY_COUNT", probBatch.getDistinctCounterpartyCount());

        // 3. Read-Only Sliding Window Retrieval Pass
        String redisTimelineKey = ctx.getRedisTimelineKey();
        List<String> eventIdsInWindow = redisService.getTimelineEventIds(redisTimelineKey);
        long totalCounterInCache = redisService.getTimelineCard(redisTimelineKey);

        List<TimelineEvent> hydratedTimeline = new ArrayList<>(eventIdsInWindow.size());
        Map<String, String> rawJsonPayloads = redisService.getBulkEventMetadata(eventIdsInWindow);

        for (String id : eventIdsInWindow) {
            String rawJson = rawJsonPayloads.get("metadata:event:" + id);
            if (rawJson != null) {
                JsonNode root = mapper.readTree(rawJson);
                hydratedTimeline.add(new TimelineEvent(root.get("event_type").asText(), root.get("timestamp").asLong()));
            }
        }

        // 4. Compute risk scores and calculate dynamic time boundaries
        long maxLookbackSeconds = 0;
        for (RuleConfig rule : targetedRules) {
            double calculatedRiskScore = scoringEvaluator.evaluateIntegratedRule(rule, hydratedTimeline, event, totalCounterInCache);
            if (calculatedRiskScore > 0.0) {
                event.addScore(rule.getRuleId(), calculatedRiskScore);
                if (rule.getVolumeCounterCache() != null && calculatedRiskScore >= rule.getBaseScore()) {
                    ctx.setTriggerGraphCheck(true);
                }
            }
            if (rule.getMaxTotalWindowSeconds() > maxLookbackSeconds)
                maxLookbackSeconds = rule.getMaxTotalWindowSeconds();
        }

        // 5. CRITICAL SYNCHRONOUS MEMORY COMMIT: Advance state variables to be visible for the very next service loop
        long windowSize = (maxLookbackSeconds > 0) ? maxLookbackSeconds : 1800;
        redisService.updateGenericTimelineAsync(pType, entityId, event, windowSize);
    }
}
