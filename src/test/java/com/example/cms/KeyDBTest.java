package com.example.cms;

import org.testcontainers.containers.GenericContainer;

class KeyDBTest extends AbstractCountMinSketchTest {

    @Override
    protected GenericContainer<?> createContainer() {
        return new GenericContainer<>("eqalpha/keydb:latest");
    }
}