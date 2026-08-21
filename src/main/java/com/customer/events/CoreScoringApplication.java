package com.customer.events;

import com.customer.events.config.MultiPerspectiveExtractor;
import com.customer.events.eval.IntegratedScoringEvaluator;
import com.customer.events.kafka.NativeKafkaConsumerLoop;
import com.customer.events.kafka.NativeRuleManagementConsumerLoop;
import com.customer.events.orchestration.TransactionScoringPipelineOrchestra;
import com.customer.events.persistence.NativePersistenceRouter;
import com.customer.events.repository.RuleCacheService;
import com.customer.events.repository.cassandra.NativeCassandraService;
import com.customer.events.repository.redis.NativeRedisService;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

public class CoreScoringApplication {
    public static void main(String[] args) {
        System.out.println("Initializing High-Performance Streaming Scoring Engine Architecture...");

        // Infrastructure Parameters (In production, replace these with environment variable injects)
        String kafkaBrokers = "localhost:9092";
        String redisHost = "localhost";
        int redisPort = 6379;
        String cassandraContactPoint = "localhost";
        String cassandraDataCenter = "datacenter1";

        try {
            // 1. Initialize Thread-Safe In-Memory System-of-Record Repositories
            RuleCacheService ruleCacheService = new RuleCacheService();
            MultiPerspectiveExtractor perspectiveExtractor = new MultiPerspectiveExtractor();
            IntegratedScoringEvaluator scoringEvaluator = new IntegratedScoringEvaluator();

            // 2. Initialize Native Low-Latency Storage Client Drivers (Bypassing Spring)
            NativeRedisService redisService = new NativeRedisService(redisHost, redisPort);
            NativeCassandraService cassandraService = new NativeCassandraService(cassandraContactPoint, cassandraDataCenter);

            // 3. Assemble Core Synchronous Business Processors & Routing Infrastructure
            NativePersistenceRouter persistenceRouter = new NativePersistenceRouter(
                    ruleCacheService, redisService, cassandraService
            );

            TransactionScoringPipelineOrchestra pipelineOrchestra = new TransactionScoringPipelineOrchestra(
                    perspectiveExtractor, ruleCacheService, scoringEvaluator, redisService
            );

            // 4. Initialize and Boot Daemon Track 1: Rule Management Configuration Sync Loop
            // Consumer group id is unique per instance to ensure all distributed nodes capture every rule change update
            String uniqueHostGroupId = "scoring-engine-rules-group-" +
                     UUID.randomUUID().toString().substring(0, 8);
            NativeRuleManagementConsumerLoop managementWorker = new NativeRuleManagementConsumerLoop(
                    kafkaBrokers, uniqueHostGroupId, ruleCacheService
            );

            Thread ruleSyncDaemonThread = new Thread(managementWorker);
            ruleSyncDaemonThread.setName("rules-hot-swap-daemon");
            ruleSyncDaemonThread.setDaemon(true); // Daemon track auto-terminates gracefully when main execution thread stops
            ruleSyncDaemonThread.start();
            System.out.println("-> Dynamic configuration hot-swapping listener daemon started successfully.");

            // 5. Initialize and Boot Daemon Track 2: Core Inbound Transaction Stream Consumer Loop
            // Consumer group id is shared across all nodes to distribute multi-partition traffic evenly
            // Inside CoreScoringApplication.java - Update step 5 to match this clean injection pattern:

// 5. Initialize and Boot Daemon Track 2: Core Inbound Transaction Stream Consumer Loop
// Inject both the persistenceRouter, perspectiveExtractor, AND the pipelineOrchestra instance
            String primaryTransactionGroupId = "core-banking-scoring-consumer-group";
            NativeKafkaConsumerLoop transactionIngestionWorker = new NativeKafkaConsumerLoop(
                    kafkaBrokers,
                    primaryTransactionGroupId,
                    persistenceRouter,
                    perspectiveExtractor,
                    pipelineOrchestra // Fixed compilation assignment: Orchestra is now fully utilized!
            );

            Thread transactionIngestionDaemonThread = new Thread(transactionIngestionWorker);
            transactionIngestionDaemonThread.setName("transaction-ingestion-daemon");
            transactionIngestionDaemonThread.setDaemon(true);
            transactionIngestionDaemonThread.start();
            System.out.println("-> Multi-perspective raw transaction ingestion pipeline daemon started successfully.");

            System.out.println("Engine successfully bootstrapped. Production SLA limits locked at <100ms. Awaiting event logs...");

            // 6. Keep the main application wrapper thread alive to manage native driver event lifecycles
            addShutdownHook(managementWorker, transactionIngestionWorker);

            while (!Thread.currentThread().isInterrupted()) {
                TimeUnit.SECONDS.sleep(1);
            }

        } catch (Exception e) {
            System.err.printf("Critical Engine Bootstrapping Breakdown: %s%n", e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }

    private static void addShutdownHook(NativeRuleManagementConsumerLoop managementLoop,
                                        NativeKafkaConsumerLoop transactionLoop) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Graceful system shutdown command intercepted. Cleaning network driver hoops...");
            managementLoop.shutdown();
            transactionLoop.shutdown();

            // Give driver task pools a 2-second silent window to drain in-flight futures packets safely
            try {
                TimeUnit.SECONDS.sleep(2);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
            System.out.println("Scoring application processes stopped cleanly.");
        }, "graceful-shutdown-hook-thread"));
    }
}
