package com.example.hyperlog_bloom_cuckoofilter_topK;

import io.lettuce.core.protocol.ProtocolKeyword;

import java.nio.charset.StandardCharsets;

public enum RedisBloomCommand implements ProtocolKeyword {

    BF_RESERVE("BF.RESERVE"), BF_ADD("BF.ADD"), BF_EXISTS("BF.EXISTS"), BF_MADD("BF.MADD"), BF_MEXISTS("BF.MEXISTS");

    public static boolean printed;

    private final byte[] bytes;

    RedisBloomCommand(String command) {
        this.bytes = command.getBytes(StandardCharsets.US_ASCII);
    }

    @Override
    public byte[] getBytes() {
        if (!printed) {
            AbstractRedisHyperloglogCuckooBloomFilterTopKTest.myPrint(new Throwable("getByte:" + name()));
            printed = true;
        }
        return bytes;
    }
}
