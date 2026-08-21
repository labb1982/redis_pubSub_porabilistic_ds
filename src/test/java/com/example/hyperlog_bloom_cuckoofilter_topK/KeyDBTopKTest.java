package com.example.hyperlog_bloom_cuckoofilter_topK;

import org.testcontainers.containers.GenericContainer;

class KeyDBTopKTest extends AbstractRedisHyperloglogCuckooBloomFilterTopKTest {

    @Override
    protected GenericContainer<?> createContainer() {
        return new GenericContainer<>("eqalpha/keydb:latest");
    }
}