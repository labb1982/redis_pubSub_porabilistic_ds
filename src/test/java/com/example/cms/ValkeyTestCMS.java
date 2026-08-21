package com.example.cms;

import io.github.ss_bhatt.testcontainers.valkey.ValkeyContainer;
import org.testcontainers.containers.GenericContainer;

class ValkeyTestCMS extends AbstractCountMinSketchTest {

    @Override
    protected GenericContainer<?> createContainer() {
        return
                new ValkeyContainer("docker.io/valkey/valkey:latest");
    }
}