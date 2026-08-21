package com.example.hyperlog_bloom_cuckoofilter_topK;

import io.lettuce.core.protocol.ProtocolKeyword;

import java.nio.charset.StandardCharsets;

// Define custom enum or wrapper for CMS protocol keywords
enum CmsCommand implements ProtocolKeyword {
    INITBYPROB, INCRBY, QUERY;

    @Override
    public byte[] getBytes() {
        return ("CMS." + name()).getBytes(StandardCharsets.US_ASCII);
    }
}
