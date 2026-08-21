package com.example.hyperlog_bloom_cuckoofilter_topK;

import org.testcontainers.containers.GenericContainer;

class DragonflyTopKTest extends AbstractRedisHyperloglogCuckooBloomFilterTopKTest {

    @Override
    protected GenericContainer<?> createContainer() {
        return new GenericContainer<>("docker.dragonflydb.io/dragonflydb/dragonfly:latest");
    }
}