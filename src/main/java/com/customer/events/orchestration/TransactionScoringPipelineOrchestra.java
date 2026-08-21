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
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class TransactionScoringPipelineOrchestra {
    private final MultiPerspectiveExtractor perspectiveExtractor;
    private final RuleCacheService ruleCacheService;
    private final IntegratedScoringEvaluator scoringEvaluator;
    private final NativeRedisService redisService;
    private final ObjectMapper mapper = new ObjectMapper();
    private final ExecutorService virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public TransactionScoringPipelineOrchestra(MultiPerspectiveExtractor pe, RuleCacheService rc, IntegratedScoringEvaluator se, NativeRedisService rs) {
        this.perspectiveExtractor = pe;
        this.ruleCacheService = rc;
        this.scoringEvaluator = se;
        this.redisService = rs;
    }

    public CoreBankingEvent orchestrateTransactionScoring(CoreBankingEvent event) {
        if (event == null) return null;
        List<PerspectiveContext> contexts = perspectiveExtractor.extract(event);
        if (contexts.isEmpty()) return event;

        List<CompletableFuture<Void>> parallelTracks = new ArrayList<>(contexts.size());
        for (PerspectiveContext context : contexts) {
            CompletableFuture<Void> track = CompletableFuture.runAsync(() -> {
                try {
                    processSinglePerspective(context, event);
                } catch (Exception e) {
                    System.err.printf("Track lookup error on lens %s: %s%n", context.getType(), e.getMessage());
                }
            }, virtualThreadExecutor);
            parallelTracks.add(track);
        }

        try {
            CompletableFuture.allOf(parallelTracks.toArray(new CompletableFuture[0])).get(45, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            System.err.println("Core sync orchestra orchestration timeout tripped at 45ms.");
        }
        return event;
    }

    private void processSinglePerspective(PerspectiveContext ctx, CoreBankingEvent event) throws Exception {
        String pType = ctx.getType();
        String entityId = ctx.getEntityId();
        List<RuleConfig> activeRules = ruleCacheService.getRulesByAffectedEvent(event.getEventType());
        List<RuleConfig> targetedRules = new ArrayList<>();
        for (RuleConfig r : activeRules) {
            if (r.getTargetPerspective().equalsIgnoreCase(pType)) targetedRules.add(r);
        }
        if (targetedRules.isEmpty()) return;

        ProbabilisticMetricsBatch probBatch = redisService.fetchAllProbabilisticMetrics(pType, entityId, event);
        ctx.addMetric(pType +":COUNTERPARTY_NOVELTY", probBatch.isNewConnection() ? "NEW_CONNECTION" : "EXISTING");
        ctx.addMetric(pType +":VELOCITY_ESTIMATE", probBatch.getEstimatedVelocity());
        ctx.addMetric(pType +":UNIQUE_COUNTERPARTY_COUNT", probBatch.getDistinctCounterpartyCount());

        // Inside TransactionScoringPipelineOrchestra.java -> processSinglePerspective() thread track:

// 1. Invoke the O(1) global ecosystem check
        boolean isBrandNewToEcosystem = redisService.checkAndRegisterEcosystemNovelty(pType, entityId);

// 2. Hydrate the metrics map block instantly before running rules evaluations
        ctx.addMetric(pType +":IS_NEW_TO_ECOSYSTEM", isBrandNewToEcosystem);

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

        for (RuleConfig rule : targetedRules) {
            double calculatedRiskScore = scoringEvaluator.evaluateIntegratedRule(rule, hydratedTimeline, event, totalCounterInCache);
            if (calculatedRiskScore > 0.0) {
                event.addScore(rule.getRuleId(), calculatedRiskScore);
                if (rule.getVolumeCounterCache() != null && calculatedRiskScore >= rule.getBaseScore())
                    ctx.setTriggerGraphCheck(true);
            }
        }
    }
}
