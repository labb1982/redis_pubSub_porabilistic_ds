package com.customer.events.repository.redis;

import lombok.Getter;

import java.io.Serializable;

public class ProbabilisticMetricsBatch implements Serializable {
    private static final long serialVersionUID = 1L;

    private final boolean relationshipExists;
    @Getter
    private final long estimatedVelocity;
    @Getter
    private final long distinctCounterpartyCount;
    @Getter
    private final boolean newToEcosystem; // Added field

    public ProbabilisticMetricsBatch(boolean isNewConnection, long estimatedVelocity,
                                     long distinctCounterpartyCount, boolean isNewToEcosystem) {
        this.relationshipExists = !isNewConnection;
        this.estimatedVelocity = estimatedVelocity;
        this.distinctCounterpartyCount = distinctCounterpartyCount;
        this.newToEcosystem = isNewToEcosystem;
    }

    public boolean isNewConnection() {
        return !relationshipExists;
    }

}

