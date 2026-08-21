package com.customer.events.repository.redis;

import lombok.Getter;

public class ProbabilisticMetricsBatch {
    private final boolean relationshipExists;
    @Getter
    private final long estimatedVelocity;
    @Getter
    private final long distinctCounterpartyCount;

    public ProbabilisticMetricsBatch(boolean relationshipExists, long estimatedVelocity, long distinctCounterpartyCount) {
        this.relationshipExists = relationshipExists;
        this.estimatedVelocity = estimatedVelocity;
        this.distinctCounterpartyCount = distinctCounterpartyCount;
    }

    public boolean isNewConnection() { return !relationshipExists; }
}

