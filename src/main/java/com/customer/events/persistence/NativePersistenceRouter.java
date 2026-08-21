package com.customer.events.persistence;

import com.customer.events.model.CoreBankingEvent;
import com.customer.events.model.RuleConfig;
import com.customer.events.repository.RuleCacheService;
import com.customer.events.repository.cassandra.NativeCassandraService;
import com.customer.events.repository.redis.NativeRedisService;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

// Holding type & entityId

public class NativePersistenceRouter {

    private final RuleCacheService ruleCacheService;
    private final NativeRedisService redisService;
    private final NativeCassandraService cassandraService;

    public NativePersistenceRouter(RuleCacheService ruleCacheService,
                                   NativeRedisService redisService,
                                   NativeCassandraService cassandraService) {
        this.ruleCacheService = ruleCacheService;
        this.redisService = redisService;
        this.cassandraService = cassandraService;
    }

    /**
     * Executes post-scoring asynchronous persistence routines across all extracted lenses.
     */
    public void dispatch(CoreBankingEvent event, List<PerspectiveContext> activeContexts) throws ExecutionException, InterruptedException, TimeoutException {
        for (PerspectiveContext ctx : activeContexts) {
            String perspectiveType = ctx.getType(); // "PAYER", "BENEFICIARY", or "DEVICE"
            String entityId = ctx.getEntityId();

            // 1. Fetch rules monitoring this perspective to find the target sliding-window size
            List<RuleConfig> matchingRules = ruleCacheService.getRulesByAffectedEvent(event.getEventType());

            boolean routeToRedis = false;
            boolean routeToCassandra = false;
            long maxLookbackSeconds = 0;

            for (RuleConfig rule : matchingRules) {
                if (rule.getTargetPerspective().equalsIgnoreCase(perspectiveType)) {
                    if (rule.getSequencePattern() != null || rule.getVolumeCounterCache() != null) {
                        routeToRedis = true;

                        // Extract the maximum memory boundary size required by analysts
                        if (rule.getMaxTotalWindowSeconds() > maxLookbackSeconds) {
                            maxLookbackSeconds = rule.getMaxTotalWindowSeconds();
                        }
                        if (rule.getVolumeCounterCache() != null &&
                                rule.getVolumeCounterCache().getLookbackWindowSeconds() > maxLookbackSeconds) {
                            maxLookbackSeconds = rule.getVolumeCounterCache().getLookbackWindowSeconds();
                        }
                    }

                    if (rule.getStrictExclusionEvents() != null && rule.getStrictExclusionEvents().contains(event.getEventType())) {
                        routeToCassandra = true;
                    }
                }
            }

            // 2. INVOCATION: Update the generic timeline JSON structures in Redis asynchronously
            if (routeToRedis) {
                // Default sliding window fallback to 30 minutes (1800s) if unconfigured
                long windowSize = (maxLookbackSeconds > 0) ? maxLookbackSeconds : 1800;

                // Updates 'timeline:PAYER:id' or 'timeline:DEVICE:id' using type-safe Lettuce Ranges
                redisService.updateGenericTimelineAsync(perspectiveType, entityId, event, windowSize);
            }

            // 3. INVOCATION: Persist structured document records to Cassandra asynchronously
            if (routeToCassandra) {
                cassandraService.persistCumulativeRrdAsync(event);
            }
        }
    }
}
