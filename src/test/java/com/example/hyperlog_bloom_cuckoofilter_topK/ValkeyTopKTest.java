package com.example.hyperlog_bloom_cuckoofilter_topK;

import io.github.ss_bhatt.testcontainers.valkey.ValkeyContainer;
import org.testcontainers.containers.GenericContainer;

class ValkeyTopKTest extends AbstractRedisHyperloglogCuckooBloomFilterTopKTest {

    @Override
    protected GenericContainer<?> createContainer() {
        return new ValkeyContainer("docker.io/valkey/valkey:latest");
    }
}