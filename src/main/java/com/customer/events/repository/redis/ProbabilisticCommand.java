package com.customer.events.repository.redis;

import io.lettuce.core.protocol.ProtocolKeyword;
import java.nio.charset.StandardCharsets;

public enum ProbabilisticCommand implements ProtocolKeyword {
    BF_RESERVE("BF.RESERVE"),
    BF_ADD("BF.ADD"),
    BF_EXISTS("BF.EXISTS"),
    CF_ADD("CF.ADD"),
    CF_EXISTS("CF.EXISTS"),
    CF_RESERVE("CF.RESERVE"),
    CMS_INITBY("CMS.INITBY"),
    CMS_INCRBY("CMS.INCRBY"),
    CMS_QUERY("CMS.QUERY"),
    PF_ADD("PFADD"),          // Native HyperLogLog Add
    PF_COUNT("PFCOUNT"),      // Native HyperLogLog Distinct Count
    TOPK_ADD("TOPK.ADD"),     // Redis Stack Top-K Add / Increment
    TOPK_QUERY("TOPK.QUERY"); // Redis Stack Top-K Ranking Query

    private final byte[] bytes;

    ProbabilisticCommand(String name) {
        this.bytes = name.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public byte[] getBytes() {
        return bytes;
    }
}
