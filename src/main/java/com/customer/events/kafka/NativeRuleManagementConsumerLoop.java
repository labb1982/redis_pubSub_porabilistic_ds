package com.customer.events.kafka;


import com.customer.events.model.RuleConfig;
import com.customer.events.repository.RuleCacheService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class NativeRuleManagementConsumerLoop implements Runnable {
    private final KafkaConsumer<String, String> consumer;
    private final RuleCacheService ruleCacheService;
    private final ObjectMapper mapper = new ObjectMapper();
    private volatile boolean running = true;

    public NativeRuleManagementConsumerLoop(String bootstrapServers, String groupId,
                                            RuleCacheService ruleCacheService) {
        this.ruleCacheService = ruleCacheService;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true"); // Auto-commit is safe for config sync
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // Ensure new nodes fetch all active rules on boot
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        this.consumer = new KafkaConsumer<>(props);
    }

    @Override
    public void run() {
        try {
            // Listen to the rule distribution channel broadcasted by the admin web portal
            consumer.subscribe(Collections.singletonList("rule-updates-broadcast"));

            while (running) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode rootNode = mapper.readTree(record.value());
                        String command = rootNode.get("command").asText().toUpperCase();
                        String ruleId = rootNode.get("rule_id").asText();

                        switch (command) {
                            case "UPSERT":
                                // Extract the nested rule structure schema
                                JsonNode configPayload = rootNode.get("rule_config_payload");
                                RuleConfig updatedRule = mapper.treeToValue(configPayload, RuleConfig.class);

                                // INVOCATION: Hot-swaps the memory state machine inside the JVM heap
                                ruleCacheService.updateRuleInCache(updatedRule);
                                System.out.printf("Successfully hot-swapped active rule: %s%n", ruleId);
                                break;

                            case "DELETE":
                                // INVOCATION: Instantly purges rule and indices from the runtime path
                                ruleCacheService.purgeRuleFromCache(ruleId);
                                System.out.printf("Successfully purged rule from cache: %s%n", ruleId);
                                break;

                            default:
                                System.err.printf("Unknown rule management command type: %s%n", command);
                        }
                    } catch (Exception e) {
                        System.err.printf("Failed to sync rule configuration update payload: %s%n", e.getMessage());
                    }
                }
            }
        } finally {
            consumer.close();
        }
    }

    public void shutdown() {
        this.running = false;
    }
}
