package com.example.hyperlog_bloom_cuckoofilter_topK;

import io.lettuce.core.protocol.ProtocolKeyword;

import java.nio.charset.StandardCharsets;

enum RedisCuckooCommand implements ProtocolKeyword {

    CF_RESERVE("CF.RESERVE"), CF_ADD("CF.ADD"), CF_EXISTS("CF.EXISTS"), CF_MADD("CF.MADD"), CF_MEXISTS("CF.MEXISTS");

    private static boolean printed;

    private final byte[] bytes;

    RedisCuckooCommand(String command) {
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
