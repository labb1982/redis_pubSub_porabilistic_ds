package com.example;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Paths;

@Slf4j
class SmokeTest {

    public static void configureEngine() {
        String envDockerHost = System.getenv("DOCKER_HOST");
        String sysDockerHost = System.getProperty("docker.host");

        boolean isExplicitPodman = (envDockerHost != null && envDockerHost.toLowerCase().contains("podman")) ||
                (sysDockerHost != null && sysDockerHost.toLowerCase().contains("podman"));

        boolean isExplicitDocker = (envDockerHost != null && !isExplicitPodman) ||
                (sysDockerHost != null && !isExplicitPodman);

        // If explicit non-Podman Docker engine is set (e.g., in CI/CD), do nothing
        if (isExplicitDocker) {
            log.info("--> Testcontainers: Using explicitly configured Docker host: {}",
                    envDockerHost != null ? envDockerHost : sysDockerHost);
            return;
        }

        boolean isPodman = isExplicitPodman;

        // Auto-detect Podman if not explicitly configured in environment
        if (!isPodman) {
            // 1. Check for Windows Podman Named Pipe
            File podmanPipe = new File("\\\\.\\pipe\\podman-machine-default");
            if (podmanPipe.exists()) {
                log.info("Found Podman Pipe: {}", podmanPipe.getAbsolutePath());
                System.setProperty("docker.host", "npipe:////./pipe/podman-machine-default");
                isPodman = true;
            }
            // 2. Check for Linux / WSL Podman Unix Socket
            else {
                String userUid = System.getenv().getOrDefault("UID", "1000");
                String podmanSockPath = "/run/user/" + userUid + "/podman/podman.sock";
                if (Files.exists(Paths.get(podmanSockPath))) {
                    log.info("Found Podman Socket: {}", podmanSockPath);
                    System.setProperty("docker.host", "unix://" + podmanSockPath);
                    isPodman = true;
                }
            }
        }

        if (isPodman) {
            // Set properties recognized by Testcontainers Java API
            System.setProperty("testcontainers.ryuk.disabled", "true");
            System.setProperty("testcontainers.checks.disable", "true");

            // Keep legacy env-style properties for compatibility
            System.setProperty("TESTCONTAINERS_RYUK_DISABLED", "true");
            System.setProperty("TESTCONTAINERS_CHECKS_DISABLE", "true");

            log.info("--> Testcontainers: Configured for Podman engine (Ryuk disabled).");
        } else {
            log.info("--> Testcontainers: Defaulting to standard Docker configuration.");
        }
    }
    static void configureEngine1() {
        // Only run detection if DOCKER_HOST isn't explicitly set by CI/CD
        String dockerHost = System.getenv("DOCKER_HOST");
        if (dockerHost != null) {
            log.warn("docker:{}", dockerHost);
            if (!dockerHost.contains("podman"))
                return;
        } else {
            String dockerHost2 = System.getProperty("docker.host");
            if (dockerHost2 != null) {
                if (!dockerHost2.contains("podman"))
                    return;
            }
        }
        boolean isPodman = false;

        // 1. Check for Windows Podman Named Pipe
        File podmanPipe = new File("\\\\.\\pipe\\podman-machine-default");
        if (podmanPipe.exists()) {
            log.info("podmanPipe:{}, {}", podmanPipe.getAbsolutePath(), podmanPipe.getName());
            System.setProperty("docker.host", "npipe:////./pipe/podman-machine-default");
            isPodman = true;
        }
        // 2. Check for Linux / WSL Podman Unix Socket
        else {
            String userUid = System.getenv().getOrDefault("UID", "1000");
            String podmanSockPath = "/run/user/" + userUid + "/podman/podman.sock";
            if (Files.exists(Paths.get(podmanSockPath))) {
                log.info("sock:{}, {}", podmanSockPath, podmanSockPath);
                System.setProperty("docker.host", "unix://" + podmanSockPath);
                isPodman = true;
            }
        }

        // If Podman was detected, disable Ryuk (which fails on Podman's rootless permissions)
        if (isPodman) {
            System.setProperty("TESTCONTAINERS_RYUK_DISABLED", "true");
            System.setProperty("TESTCONTAINERS_CHECKS_DISABLE", "true");
            log.info("--> Testcontainers: Auto-detected Podman engine.");
        } else {
            log.info("--> Testcontainers: Falling back to standard Docker runtime.");
        }
    }

    @Test
    void smoke() {
//        configureEngine();
        try (GenericContainer<?> c =
                     ContainerUtils.enrich(new GenericContainer<>("alpine:latest")
                             .withCommand("sleep", "300")
                            )) {
            c.start();
        }
    }
}
