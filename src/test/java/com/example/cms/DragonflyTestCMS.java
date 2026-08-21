package com.example.cms;

import org.testcontainers.containers.GenericContainer;

class DragonflyTestCMS extends AbstractCountMinSketchTest {

    @Override
    protected GenericContainer<?> createContainer() {
        return new GenericContainer<>("docker.dragonflydb.io/dragonflydb/dragonfly:latest");
    }


}