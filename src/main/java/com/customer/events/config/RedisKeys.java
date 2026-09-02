package com.customer.events.config;

/**
 * Event-Redis key grammar. Every key includes lens token PAYER, PAYEE, or DEVICE.
 * BENEFICIARY is accepted as an alias for PAYEE (legacy rule rows / older extractors).
 */
public final class RedisKeys {
    public static final String PAYER = "PAYER";
    public static final String PAYEE = "PAYEE";
    public static final String DEVICE = "DEVICE";
    public static final String GLOBAL_CUCKOO_BENEFICIARIES = "global:cuckoo:beneficiaries";
    public static final String PROFILE = "profile:";

    private RedisKeys() {}

    /** Canonical lens: PAYER, PAYEE, or DEVICE. {@code BENEFICIARY} maps to PAYEE. */
    public static String lens(String perspectiveType) {
        if (perspectiveType == null || perspectiveType.isBlank()) {
            throw new IllegalArgumentException("perspectiveType is required");
        }
        String token = perspectiveType.trim().toUpperCase();
        if ("BENEFICIARY".equals(token)) {
            return PAYEE;
        }
        return token;
    }

    public static boolean tracksHyperLogLog(String perspectiveType) {
        return !PAYEE.equals(lens(perspectiveType));
    }

    public static String timeline(String perspectiveType, String entityId) {
        String cleanLens = lens(perspectiveType);
        if (PAYER.equals(cleanLens) || PAYEE.equals(cleanLens)) {
            return PROFILE + entityId + ":events";
        }
        return "device:" + entityId + ":events";
    }


//
//    public static String timeline(String perspectiveType, String entityId) {
//        return "timeline:" + lens(perspectiveType) + ':' + entityId;
//    }

//    public static String metadata(String perspectiveType, String eventId) {
//        return "metadata:" + lens(perspectiveType) + ":event:" + eventId;
//    }
    /**
     * Perspective-Agnostic Metadata Storage Coordinate.
     * Prevents data duplication across parallel context evaluation lenses.
     */
    public static String metadata(String eventId) {
        return "metadata:event:" + eventId;
    }

    public static String cuckoo(String perspectiveType, String entityId) {
        return "cuckoo:" + lens(perspectiveType) + ':' + entityId;
    }

    public static String cuckooBeneficiaries() {
        return GLOBAL_CUCKOO_BENEFICIARIES;
    }


    public static String cms(String perspectiveType, String entityId) {
        return "cms:" + lens(perspectiveType) + ':' + entityId;
    }

    public static String hll(String perspectiveType, String entityId) {
        return "hll:" + lens(perspectiveType) + ':' + entityId;
    }

    public static String hllBens(String cif) {
        return PROFILE + cif + ":hll:bens";
    }


    public static String ecosystemBloom(String perspectiveType) {
        return "bloom:ecosystem:" + lens(perspectiveType);
    }

    public static String risk(String perspectiveType, String eventId) {
        return "risk:" + lens(perspectiveType) + ":event:" + eventId;
    }

    public static String risk(String cif) {
        return PROFILE + cif + ":risk";
    }

    public static String payerScoreCard(String payerCif) {
        return PROFILE + payerCif + ":scorecard";
    }

    public static String deviceCifs(String fingerprint) {
        return "set:DEVICE:cifs:" + fingerprint;
    }

}
