CREATE TABLE risk_keyspace.cumulative_rrd (
                                              cif text,
                                              event_type text,
                                              event_time timestamp,
                                              event_id text,
                                              event_payload text, -- Stores the raw arbitrary string/JSON document directly
                                              PRIMARY KEY ((cif), event_type, event_time)
) WITH CLUSTERING ORDER BY (event_type ASC, event_time DESC);
