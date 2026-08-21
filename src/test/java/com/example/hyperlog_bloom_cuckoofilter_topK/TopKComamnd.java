package com.example.hyperlog_bloom_cuckoofilter_topK;

import io.lettuce.core.protocol.ProtocolKeyword;

import java.nio.charset.StandardCharsets;

public enum TopKComamnd implements ProtocolKeyword {

    TOPK_RESERVE("TOPK.RESERVE"),
    TOPK_ADD("TOPK.ADD"),
    TOPK_INCRBY("TOPK.INCRBY"),
    TOPK_QUERY("TOPK.QUERY"),
    TOPK_LIST("TOPK.LIST"),
    TOPK_INFO("TOPK.INFO");

    private final byte[] bytes;

    TopKComamnd(String command) {
        this.bytes = command.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public byte[] getBytes() {
        return bytes;
    }
}