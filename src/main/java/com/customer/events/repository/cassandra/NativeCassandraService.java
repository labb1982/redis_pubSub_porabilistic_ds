package com.customer.events.repository.cassandra;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.customer.events.model.CoreBankingEvent;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;

public class NativeCassandraService {
    private final CqlSession session;
    private final PreparedStatement insertRrdStatement;

    public NativeCassandraService(String contactPoint, String datacenter) {
        // Wire driver directly to the shared Netty thread engine
        DriverConfigLoader loader = DriverConfigLoader.programmaticBuilder()
                .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofMillis(50))
                .withBoolean(DefaultDriverOption.NETTY_DAEMON, true)
                .build();

        this.session = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(contactPoint, 9042))
                .withLocalDatacenter(datacenter)
                .withConfigLoader(loader)
                .build();

        // Precompile query statements to maximize driver routing performance
        // Precompiled statement inside NativeCassandraService constructor
        this.insertRrdStatement = session.prepare(
                "INSERT INTO risk_keyspace.cumulative_rrd (cif, event_type, event_time, event_id, event_payload)" +
                        " VALUES (?, ?, ?, ?, ?)"
        );
    }

    public void persistCumulativeRrdAsync(CoreBankingEvent event) {
        BoundStatement bound = insertRrdStatement.bind(
                event.getPayerCif(),
                event.getEventType(),
                Instant.ofEpochMilli(event.getEventTimestamp()), // Explicit timestamp mapping
                event.getEventId(),
                event.getPayload() // Persists the unstructured text directly
        );

        // Fires non-blocking into driver event loops
        session.executeAsync(bound);
    }

}

