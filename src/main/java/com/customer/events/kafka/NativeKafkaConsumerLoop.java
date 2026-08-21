package com.customer.events.kafka;

import com.customer.events.config.MultiPerspectiveExtractor;
import com.customer.events.model.CoreBankingEvent;
import com.customer.events.orchestration.TransactionScoringPipelineOrchestra;
import com.customer.events.persistence.NativePersistenceRouter;
import com.customer.events.persistence.PerspectiveContext;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

public class NativeKafkaConsumerLoop implements Runnable {
    private final KafkaConsumer<String, String> consumer;
    private final NativePersistenceRouter persistenceRouter;
    private final MultiPerspectiveExtractor perspectiveExtractor;
    private final TransactionScoringPipelineOrchestra pipelineOrchestra; // Added dependency
    private final ObjectMapper mapper = new ObjectMapper();
    private volatile boolean running = true;

    public NativeKafkaConsumerLoop(String bootstrapServers, String groupId,
                                   NativePersistenceRouter router,
                                   MultiPerspectiveExtractor extractor,
                                   TransactionScoringPipelineOrchestra orchestra) { // Added constructor parameter
        this.persistenceRouter = router;
        this.perspectiveExtractor = extractor;
        this.pipelineOrchestra = orchestra;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1");
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "5");

        this.consumer = new KafkaConsumer<>(props);
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(Collections.singletonList("core-banking-events"));

            while (running) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(10));

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        CoreBankingEvent event = mapper.readValue(record.value(), CoreBankingEvent.class);

//                         PHASE 1 (Synchronous Evaluation): Compute risk scores across parallel Virtual Threads
                        CoreBankingEvent scoredEvent = pipelineOrchestra.orchestrateTransactionScoring(event);
//
//                        // Telemetry Intercept Hook: If the score breaks business thresholds, route an immediate block alert here
//                        if (scoredEvent.getTotalCompositeScore() >= 90.0) {
//                            System.out.printf("[CRITICAL ALERT] Event %s blocked. Composite Score: %.2f%n",
//                                    scoredEvent.getEventId(), scoredEvent.getTotalCompositeScore());
//                        }
//
//                        // PHASE 2 (Asynchronous Persistence): Extract perspectives and update your database stores
//                        List<PerspectiveContext> activeContexts = perspectiveExtractor.extract(scoredEvent);
//                        persistenceRouter.dispatch(scoredEvent, activeContexts);


                        // PHASE 2: Asynchronous Mutation Path (Extracts perspectives and executes background storage changes)
                        List<PerspectiveContext> activeContexts = perspectiveExtractor.extract(scoredEvent);

                        // This invocation updates updateGenericTimelineWithJsonAsync across Payer, Beneficiary, and Device tracks
                        persistenceRouter.dispatch(scoredEvent, activeContexts);

                    } catch (Exception e) {
                        handleParsingFailure(record, e);
                    }
                }

                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        } finally {
            consumer.close();
        }
    }

    public void shutdown() {
        this.running = false;
    }

    private void handleParsingFailure(ConsumerRecord<String, String> record, Exception e) {
        System.err.printf("Error handling event processing message loop payload: %s%n", e.getMessage());
    }
}
