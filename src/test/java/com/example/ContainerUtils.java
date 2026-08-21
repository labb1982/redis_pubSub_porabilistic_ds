package com.example;


import lombok.experimental.UtilityClass;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.time.Duration;

@UtilityClass
public class ContainerUtils {
    public <T extends GenericContainer<?>> T enrich(T genericContainer) {
        genericContainer.waitingFor(
                Wait.forListeningPort()
                        .withStartupTimeout(Duration.ofSeconds(60)));
        return genericContainer;

    }
}
