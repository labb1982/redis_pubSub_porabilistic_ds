package com.customer.events.repository.redis;

import com.customer.events.config.RedisKeys;
import com.customer.events.model.CoreBankingEvent;
import com.example.ContainerUtils;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.IntegerOutput;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.ProtocolKeyword;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.GenericContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

@Slf4j
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class NativeRedisServiceDragonflyTest {

    private static final long COMMAND_TIMEOUT_MS = 5_000L;
    private static final long RETENTION_SECONDS = 1_800L;
    private static final String DRAGONFLY_IMAGE = "docker.dragonflydb.io/dragonflydb/dragonfly:latest";

    private GenericContainer<?> dragonfly;
    private NativeRedisService redisService;
    private RedisClient verifyClient;
    private StatefulRedisConnection<String, String> verifyConnection;
    private RedisCommands<String, String> redis;

    @BeforeAll
    void startDragonfly() {
        dragonfly = ContainerUtils.enrich(new GenericContainer<>(DRAGONFLY_IMAGE)
                .withCommand("--logtostderr", "--default_lua_flags=allow-undeclared-keys"));
        log.info("Dragonfly container image: {}", dragonfly.getDockerImageName());
        dragonfly.addExposedPort(6379);
        dragonfly.start();

        redisService = new NativeRedisService(dragonfly.getHost(), dragonfly.getFirstMappedPort(), COMMAND_TIMEOUT_MS);

        RedisURI redisUri = RedisURI.builder()
                .withHost(dragonfly.getHost())
                .withPort(dragonfly.getFirstMappedPort())
                .withTimeout(Duration.ofSeconds(5))
                .build();
        verifyClient = RedisClient.create(redisUri);
        verifyConnection = verifyClient.connect();
        redis = verifyConnection.sync();
    }

    @AfterAll
    void stopDragonfly() {
        if (verifyConnection != null) {
            verifyConnection.close();
        }
        if (verifyClient != null) {
            verifyClient.shutdown();
        }
        if (dragonfly != null) {
            dragonfly.stop();
        }
    }

    @BeforeEach
    void flushAndReserveCuckoo() {
        redis.flushall();
        redis.dispatch(DragonflyCommand.CF_RESERVE, new StatusOutput<>(StringCodec.UTF8),
                new CommandArgs<>(StringCodec.UTF8).addKey(RedisKeys.cuckooBeneficiaries()).add(10_000));
    }

    @Test
    void persistScoredEventState_writesTimelineMetadataAndRiskHash() throws Exception {
        CoreBankingEvent event = event("PAYER-CIF", "PAYEE-CIF", "DEV-1", "BEN-1", "UPI_TRANSFER");
        event.addScore("RULE_VEL", 12.5);
        event.addScore("RULE_NEW", 7.5);

        redisService.persistScoredEventStateAsync(RedisKeys.PAYER, event.getPayerCif(), event, RETENTION_SECONDS, 20.0);

        String timelineKey = RedisKeys.timeline(RedisKeys.PAYER, event.getPayerCif());
        awaitUntil(() -> redis.zcard(timelineKey) == 1L, Duration.ofSeconds(3), "payer timeline member");

        assertEquals(1L, redisService.getTimelineCard(timelineKey));
        assertEquals(event.getEventId(), redis.zrange(timelineKey, 0, -1).getFirst());
        assertEquals((double) event.getEventTimestamp(), redis.zscore(timelineKey, event.getEventId()));

        String metadata = redis.get(RedisKeys.metadata(event.getEventId()));
        assertNotNull(metadata);
        assertTrue(metadata.contains("\"event_id\":\"" + event.getEventId() + "\""));
        assertTrue(metadata.contains("\"event_type\":\"" + event.getEventType() + "\""));
        assertTrue(metadata.contains("\"event_score\":20.0"));
        assertTrue(metadata.contains("RULE_VEL"));
        assertTrue(metadata.contains("channel"));

        Map<String, String> risk = redis.hgetall(RedisKeys.risk(event.getPayerCif()));
        assertEquals(String.valueOf(event.getTotalCompositeScore()), risk.get("current_score"));
        assertEquals(event.getEventId(), risk.get("last_evaluated_event"));
        assertEquals(String.valueOf(event.getEventTimestamp()), risk.get("last_updated_ts"));
    }

    @Test
    void persistScoredEventState_nullArgs_isNoOp() throws Exception {
        redisService.persistScoredEventStateAsync(null, "cif", event("P", "Y", "D", "B", "LOGIN"), RETENTION_SECONDS, 1.0);
        redisService.persistScoredEventStateAsync(RedisKeys.PAYER, null, event("P", "Y", "D", "B", "LOGIN"), RETENTION_SECONDS, 1.0);
        redisService.persistScoredEventStateAsync(RedisKeys.PAYER, "cif", null, RETENTION_SECONDS, 1.0);

        assertEquals(0L, redis.exists(
                RedisKeys.timeline(RedisKeys.PAYER, "cif"),
                RedisKeys.metadata("unused"),
                RedisKeys.risk("cif")));
    }

    @Test
    void persistScoredEventState_evictsEventsOutsideRetentionWindow() throws Exception {
        String payerCif = "EVICT-CIF";
        long now = System.currentTimeMillis();
        CoreBankingEvent stale = event(payerCif, "PAYEE", "DEV", "BEN", "LOGIN");
        stale.setEventTimestamp(now - 10_000L);
        CoreBankingEvent fresh = event(payerCif, "PAYEE", "DEV", "BEN", "LOGIN");
        fresh.setEventTimestamp(now);

        redisService.persistScoredEventStateAsync(RedisKeys.PAYER, payerCif, stale, 5L, 1.0);
        String timelineKey = RedisKeys.timeline(RedisKeys.PAYER, payerCif);
        awaitUntil(() -> redis.zcard(timelineKey) == 1L, Duration.ofSeconds(3), "stale event persisted");

        redisService.persistScoredEventStateAsync(RedisKeys.PAYER, payerCif, fresh, 5L, 2.0);
        awaitUntil(() -> redis.zrange(timelineKey, 0, -1).equals(List.of(fresh.getEventId())),
                Duration.ofSeconds(3), "stale event evicted");

        assertEquals(1L, redisService.getTimelineCard(timelineKey));
    }

    @Test
    void persistScoredEventState_deviceLens_usesDeviceTimelineKey() throws Exception {
        CoreBankingEvent event = event("PAYER-CIF", "PAYEE-CIF", "fingerprint-9", "BEN-1", "DEVICE_BIND");
        redisService.persistScoredEventStateAsync(RedisKeys.DEVICE, event.getDeviceFingerprint(), event, RETENTION_SECONDS, 3.0);

        String deviceTimeline = RedisKeys.timeline(RedisKeys.DEVICE, event.getDeviceFingerprint());
        awaitUntil(() -> redis.zcard(deviceTimeline) == 1L, Duration.ofSeconds(3), "device timeline member");
        assertEquals(event.getEventId(), redis.zrange(deviceTimeline, 0, -1).getFirst());
        assertFalse(deviceTimeline.contains("profile:"));
        assertTrue(deviceTimeline.startsWith("device:"));
    }

    @Test
    void getTimelineCard_returnsZeroForMissingKey() throws Exception {
        assertEquals(0L, redisService.getTimelineCard("profile:missing:events"));
    }

    @Test
    void fetchAllProbabilisticMetrics_firstSightingIsNewThenKnown() {
        CoreBankingEvent event = event("PAYER-A", "PAYEE-A", "DEV-A", "BEN-NEW", "UPI_TRANSFER");
        initCms(RedisKeys.cms(RedisKeys.PAYER, event.getPayerCif()));

        ProbabilisticMetricsBatch first = redisService.fetchAllProbabilisticMetrics(
                RedisKeys.PAYER, event.getPayerCif(), event, event.getCounterpartyId());

        assertTrue(first.isNewConnection());
        assertTrue(first.isNewToEcosystem());
        assertTrue(first.getEstimatedVelocity() >= 1L);
        assertTrue(first.getDistinctCounterpartyCount() >= 1L);

        awaitUntil(() -> cuckooExists(event.getCounterpartyId()) == 1L,
                Duration.ofSeconds(3), "cuckoo add of first counterparty");

        ProbabilisticMetricsBatch second = redisService.fetchAllProbabilisticMetrics(
                RedisKeys.PAYER, event.getPayerCif(), event, event.getCounterpartyId());

        assertFalse(second.isNewConnection());
        assertFalse(second.isNewToEcosystem());
        assertTrue(second.getEstimatedVelocity() >= first.getEstimatedVelocity());
        assertEquals(first.getDistinctCounterpartyCount(), second.getDistinctCounterpartyCount());
    }

    @Test
    void fetchAllProbabilisticMetrics_payerTracksHyperLogLogDistinctCount() {
        String payerCif = "HLL-PAYER";
        initCms(RedisKeys.cms(RedisKeys.PAYER, payerCif));

        CoreBankingEvent first = event(payerCif, "PAYEE-1", "DEV", "BEN-ONE", "UPI_TRANSFER");
        redisService.fetchAllProbabilisticMetrics(RedisKeys.PAYER, payerCif, first, first.getCounterpartyId());

        CoreBankingEvent second = event(payerCif, "PAYEE-2", "DEV", "BEN-TWO", "UPI_TRANSFER");
        ProbabilisticMetricsBatch batch = redisService.fetchAllProbabilisticMetrics(
                RedisKeys.PAYER, payerCif, second, second.getCounterpartyId());

        assertEquals(2L, batch.getDistinctCounterpartyCount());
        assertEquals(2L, redis.pfcount(RedisKeys.hllBens(payerCif)));
    }

    @Test
    void fetchAllProbabilisticMetrics_payeeAndBeneficiarySkipHyperLogLog() {
        CoreBankingEvent event = event("PAYER-B", "PAYEE-B", "DEV-B", "BEN-SKIP", "UPI_TRANSFER");
        initCms(RedisKeys.cms(RedisKeys.PAYEE, event.getBeneficiaryCif()));
        assertEquals(RedisKeys.cms(RedisKeys.PAYEE, event.getBeneficiaryCif()),
                RedisKeys.cms("BENEFICIARY", event.getBeneficiaryCif()));

        ProbabilisticMetricsBatch payeeBatch = redisService.fetchAllProbabilisticMetrics(
                RedisKeys.PAYEE, event.getBeneficiaryCif(), event, event.getCounterpartyId());
        assertEquals(0L, payeeBatch.getDistinctCounterpartyCount());
        assertEquals(0L, redis.exists(RedisKeys.hllBens(event.getBeneficiaryCif())));

        ProbabilisticMetricsBatch beneficiaryBatch = redisService.fetchAllProbabilisticMetrics(
                "BENEFICIARY", event.getBeneficiaryCif(), event, event.getCounterpartyId());
        assertEquals(0L, beneficiaryBatch.getDistinctCounterpartyCount());
    }

    @Test
    void getMultiIndexedContextMatrix_hydratesDeduplicatedDocumentsAcrossLenses() throws Exception {
        long now = System.currentTimeMillis();
        CoreBankingEvent shared = event("PAYER-X", "PAYEE-X", "DEV-X", "BEN-X", "UPI_TRANSFER");
        shared.setEventTimestamp(now);
        shared.addScore("RULE_A", 11.0);
        CoreBankingEvent deviceOnly = event("PAYER-X", "PAYEE-X", "DEV-X", "BEN-Y", "DEVICE_BIND");
        deviceOnly.setEventTimestamp(now + 1);

        redisService.persistScoredEventStateAsync(RedisKeys.PAYER, shared.getPayerCif(), shared, RETENTION_SECONDS, 11.0);
        redisService.persistScoredEventStateAsync(RedisKeys.PAYEE, shared.getBeneficiaryCif(), shared, RETENTION_SECONDS, 11.0);
        redisService.persistScoredEventStateAsync(RedisKeys.DEVICE, shared.getDeviceFingerprint(), shared, RETENTION_SECONDS, 11.0);
        redisService.persistScoredEventStateAsync(RedisKeys.DEVICE, deviceOnly.getDeviceFingerprint(), deviceOnly, RETENTION_SECONDS, 4.0);

        awaitUntil(() -> redis.zcard(RedisKeys.timeline(RedisKeys.PAYER, shared.getPayerCif())) == 1L
                        && redis.zcard(RedisKeys.timeline(RedisKeys.DEVICE, shared.getDeviceFingerprint())) == 2L,
                Duration.ofSeconds(3), "all timeline writes visible");

        Map<String, Object> matrix = redisService.getMultiIndexedContextMatrix(
                shared.getPayerCif(), shared.getBeneficiaryCif(), shared.getDeviceFingerprint(),
                shared.getCounterpartyId(), 3_600L);

        assertTrue(matrix.keySet().containsAll(List.of(
                "cuckoo_novelty", "hll_cardinality", "payer_ids", "payee_ids", "device_ids", "hydrated_documents")));
        assertEquals("0", String.valueOf(matrix.get("cuckoo_novelty")));
        assertTrue(Long.parseLong(String.valueOf(matrix.get("hll_cardinality"))) >= 1L);

        List<String> payerIds = stringList(matrix.get("payer_ids"));
        List<String> payeeIds = stringList(matrix.get("payee_ids"));
        List<String> deviceIds = stringList(matrix.get("device_ids"));
        String eventId = shared.getEventId();
        assertEquals(List.of(eventId), payerIds);
        assertEquals(List.of(eventId), payeeIds);
        assertEquals(2, deviceIds.size());
        assertTrue(deviceIds.contains(eventId));
        assertTrue(deviceIds.contains(deviceOnly.getEventId()));

        Map<String, String> documents = NativeRedisService.toEventDocumentMap(matrix.get("hydrated_documents"));
        assertEquals(2, documents.size());
        assertTrue(documents.containsKey(eventId));
        assertTrue(documents.containsKey(deviceOnly.getEventId()));
        assertTrue(documents.get(eventId).contains(shared.getEventType()));
        assertTrue(documents.get(eventId).contains("\"event_id\":\"" + eventId + "\""));
        assertTrue(documents.get(deviceOnly.getEventId()).contains(deviceOnly.getEventType()));
    }

    @Test
    void getMultiIndexedContextMatrix_blankPayeeAndDevice_stillReturnsPayerTimeline() throws Exception {
        CoreBankingEvent event = event("PAYER-ONLY", "PAYEE-ONLY", "DEV-ONLY", "BEN-ONLY", "LOGIN");
        redisService.persistScoredEventStateAsync(RedisKeys.PAYER, event.getPayerCif(), event, RETENTION_SECONDS, 1.0);
        awaitUntil(() -> redis.zcard(RedisKeys.timeline(RedisKeys.PAYER, event.getPayerCif())) == 1L,
                Duration.ofSeconds(3), "payer-only timeline");

        Map<String, Object> matrix = redisService.getMultiIndexedContextMatrix(
                event.getPayerCif(), "  ", "", event.getCounterpartyId(), 3_600L);

        assertEquals(List.of(event.getEventId()), stringList(matrix.get("payer_ids")));
        assertTrue(stringList(matrix.get("payee_ids")).isEmpty());
        assertTrue(stringList(matrix.get("device_ids")).isEmpty());
        Map<String, String> documents = NativeRedisService.toEventDocumentMap(matrix.get("hydrated_documents"));
        assertEquals(1, documents.size());
        assertTrue(documents.containsKey(event.getEventId()));
        assertTrue(documents.get(event.getEventId()).contains("\"event_id\":\"" + event.getEventId() + "\""));
    }

    @Test
    void getMultiIndexedContextMatrix_respectsLookbackWindow() throws Exception {
        String payerCif = "LOOKBACK-CIF";
        long now = System.currentTimeMillis();
        CoreBankingEvent stale = event(payerCif, "PAYEE", "DEV", "BEN", "LOGIN");
        stale.setEventTimestamp(now - 120_000L);
        CoreBankingEvent fresh = event(payerCif, "PAYEE", "DEV", "BEN", "LOGIN");
        fresh.setEventTimestamp(now);

        redis.zadd(RedisKeys.timeline(RedisKeys.PAYER, payerCif), (double) stale.getEventTimestamp(), stale.getEventId());
        redis.set(RedisKeys.metadata(stale.getEventId()),
                "{\"event_id\":\"" + stale.getEventId() + "\",\"event_type\":\"LOGIN\",\"stale\":true}");
        redis.zadd(RedisKeys.timeline(RedisKeys.PAYER, payerCif), (double) fresh.getEventTimestamp(), fresh.getEventId());
        redis.set(RedisKeys.metadata(fresh.getEventId()),
                "{\"event_id\":\"" + fresh.getEventId() + "\",\"event_type\":\"LOGIN\",\"fresh\":true}");

        Map<String, Object> matrix = redisService.getMultiIndexedContextMatrix(
                payerCif, "PAYEE", "DEV", "", 30L);

        List<String> payerIds = stringList(matrix.get("payer_ids"));
        assertEquals(List.of(fresh.getEventId()), payerIds);
        Map<String, String> documents = NativeRedisService.toEventDocumentMap(matrix.get("hydrated_documents"));
        assertEquals(1, documents.size());
        assertTrue(documents.containsKey(fresh.getEventId()));
        assertTrue(documents.get(fresh.getEventId()).contains("fresh\":true"));
    }

    @Test
    void getMultiIndexedContextMatrix_secondPassMarksCuckooMemberKnown() throws Exception {
        CoreBankingEvent event = event("PAYER-CF", "PAYEE-CF", "DEV-CF", "BEN-CF", "UPI_TRANSFER");
        redisService.persistScoredEventStateAsync(RedisKeys.PAYER, event.getPayerCif(), event, RETENTION_SECONDS, 1.0);
        awaitUntil(() -> redis.zcard(RedisKeys.timeline(RedisKeys.PAYER, event.getPayerCif())) == 1L,
                Duration.ofSeconds(3), "cuckoo novelty setup");

        Map<String, Object> first = redisService.getMultiIndexedContextMatrix(
                event.getPayerCif(), event.getBeneficiaryCif(), event.getDeviceFingerprint(),
                event.getCounterpartyId(), 3_600L);
        assertEquals("0", String.valueOf(first.get("cuckoo_novelty")));

        awaitUntil(() -> cuckooExists(event.getCounterpartyId()) == 1L,
                Duration.ofSeconds(3), "lua path cuckoo add");

        Map<String, Object> second = redisService.getMultiIndexedContextMatrix(
                event.getPayerCif(), event.getBeneficiaryCif(), event.getDeviceFingerprint(),
                event.getCounterpartyId(), 3_600L);
        assertEquals("1", String.valueOf(second.get("cuckoo_novelty")));
    }

    private static CoreBankingEvent event(String payerCif, String payeeCif, String deviceId,
                                          String counterpartyId, String eventType) {
        CoreBankingEvent event = new CoreBankingEvent();
        event.setEventId("evt-" + UUID.randomUUID());
        event.setEventType(eventType);
        event.setEventTimestamp(System.currentTimeMillis());
        event.setPayerCif(payerCif);
        event.setBeneficiaryCif(payeeCif);
        event.setDeviceFingerprint(deviceId);
        event.setCounterpartyId(counterpartyId);
        event.setPayload("{\"channel\":\"UPI\"}");
        return event;
    }

    private void initCms(String key) {
        redis.dispatch(DragonflyCommand.CMS_INITBYPROB, new StatusOutput<>(StringCodec.UTF8),
                new CommandArgs<>(StringCodec.UTF8).addKey(key).add(0.001).add(0.01));
    }

    private long cuckooExists(String item) {
        Long exists = redis.dispatch(DragonflyCommand.CF_EXISTS, new IntegerOutput<>(StringCodec.UTF8),
                new CommandArgs<>(StringCodec.UTF8).addKey(RedisKeys.cuckooBeneficiaries()).add(item));
        return exists != null ? exists : 0L;
    }

    private enum DragonflyCommand implements ProtocolKeyword {
        CF_RESERVE("CF.RESERVE"),
        CF_EXISTS("CF.EXISTS"),
        CMS_INITBYPROB("CMS.INITBYPROB");

        private final byte[] bytes;

        DragonflyCommand(String name) {
            this.bytes = name.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public byte[] getBytes() {
            return bytes;
        }
    }

    @SuppressWarnings("unchecked")
    private static List<String> stringList(Object value) {
        return switch (value) {
            case null -> List.of();
            case Collection<?> collection ->
                    collection.stream().map(item -> item == null ? null : String.valueOf(item)).toList();
            default -> List.of(String.valueOf(value));
        };
    }

    private static void awaitUntil(BooleanSupplier condition, Duration timeout, String description) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(25L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("Interrupted while waiting for " + description);
            }
        }
        fail("Timed out waiting for " + description);
    }
}
