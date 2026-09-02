package com.customer.events.config;

import com.customer.events.model.CoreBankingEvent;
import com.customer.events.persistence.PerspectiveContext;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class MultiPerspectiveExtractor {

    public MultiPerspectiveExtractor() {
        // Explicit default constructor for clean initialization in native runtime setups
    }

    /**
     * Inspects an inbound raw transaction event and extracts all applicable
     * entity perspectives. If a specific perspective is missing from the payload
     * (e.g., an event has no beneficiary), it skips it gracefully.
     *
     * @param event The decoded raw core banking event.
     * @return A list of populated PerspectiveContext tokens ready for rules processing.
     */
    public List<PerspectiveContext> extract(CoreBankingEvent event) {
        if (event == null) {
            return Collections.emptyList();
        }

        // Initialize with an optimized default array capacity to prevent underlying list resizing churn
        List<PerspectiveContext> contexts = new ArrayList<>(3);

        // 1. Process Payer Perspective (Tracks credential tampering, limit alterations, security sequences)
        String payerCif = event.getPayerCif();
        if (payerCif != null && !payerCif.trim().isEmpty()) {
            contexts.add(new PerspectiveContext(RedisKeys.PAYER, payerCif.trim()));
        }

        // 2. Process Payee Perspective (Tracks accumulation ceilings, sudden deposit spikes)
        String beneficiaryCif = event.getBeneficiaryCif();
        if (beneficiaryCif != null && !beneficiaryCif.trim().isEmpty()) {
            contexts.add(new PerspectiveContext(RedisKeys.PAYEE, beneficiaryCif.trim()));
        }

        // 3. Process Device Perspective (Tracks hardware flooding, emulator footprints, bot scripting)
        String deviceFingerprint = event.getDeviceFingerprint();
        if (deviceFingerprint != null && !deviceFingerprint.trim().isEmpty()) {
            contexts.add(new PerspectiveContext(RedisKeys.DEVICE, deviceFingerprint.trim()));
        }

        return contexts;
    }
}
