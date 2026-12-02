package com.iot.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.Transformer;
import org.apache.kafka.streams.kstream.TransformerSupplier;
import org.apache.kafka.streams.processor.ProcessorContext;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorSupplier;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.Stores;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class HeatPumpStreamsApp {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final double ANTIFREEZE_TEMP = 12.0;

    public static void main(String[] args) {
        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String applicationId = System.getenv().getOrDefault("KAFKA_APPLICATION_ID", "heatpump-streams-app");
        String rawTopic = System.getenv().getOrDefault("KAFKA_RAW_TOPIC", "raw-readings");
        String cleanTopic = System.getenv().getOrDefault("KAFKA_CLEAN_TOPIC", "clean-readings");
        String alertTopic = System.getenv().getOrDefault("KAFKA_ALERT_TOPIC", "sensor-alerts");
        String unifiedAlertTopic = System.getenv().getOrDefault("KAFKA_UNIFIED_ALERT_TOPIC", "alerts");
        String sensorHealthTopic = System.getenv().getOrDefault("KAFKA_SENSOR_HEALTH_TOPIC", "sensor-health");
        String settingsTopic = System.getenv().getOrDefault("KAFKA_USER_SETTINGS_TOPIC", "user-settings");
        String commandsTopic = System.getenv().getOrDefault("KAFKA_COMMANDS_TOPIC", "heatpump-commands");
        String statsTopic = System.getenv().getOrDefault("KAFKA_STATS_TOPIC", "home-statistics");
        String billTopic = System.getenv().getOrDefault("KAFKA_BILL_TOPIC", "energy-bill");
        String leaderboardTopic = System.getenv().getOrDefault("KAFKA_LEADERBOARD_TOPIC", "leaderboard");
        int errorThreshold = Integer.parseInt(System.getenv().getOrDefault("ERROR_THRESHOLD", "3"));
        long actuateSleepMs = Long.parseLong(System.getenv().getOrDefault("ACTUATE_SLEEP_MS", "0"));
        int numStreamThreads = Integer.parseInt(System.getenv().getOrDefault("NUM_STREAM_THREADS", "1"));
        String maxPollIntervalMs = System.getenv().getOrDefault("MAX_POLL_INTERVAL_MS", "");
        long leaderboardIntervalSeconds =
                Long.parseLong(System.getenv().getOrDefault("LEADERBOARD_INTERVAL_SECONDS", "1440"));

        double pumpPowerKw = Double.parseDouble(System.getenv().getOrDefault("HEATPUMP_POWER_KW", "2.0"));
        double pricePerKwh = Double.parseDouble(System.getenv().getOrDefault("ENERGY_PRICE_PER_KWH", "0.18"));
        double reportIntervalHours = Double.parseDouble(System.getenv().getOrDefault("REPORT_INTERVAL_HOURS", "0.0166667"));

        InfluxWriter influxWriter = InfluxWriter.fromEnv();

        System.out.println("Starting HeatPumpStreamsApp...");
        System.out.println("Bootstrap servers: " + bootstrapServers);
        System.out.println("Application ID: " + applicationId);
        System.out.println("Topics -> raw: " + rawTopic + ", clean: " + cleanTopic + ", alerts: " + alertTopic
                + ", settings: " + settingsTopic + ", commands: " + commandsTopic
                + ", stats: " + statsTopic + ", bill: " + billTopic);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, numStreamThreads);
        if (!maxPollIntervalMs.isBlank()) {
            props.put(
                    StreamsConfig.consumerPrefix(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG),
                    Integer.parseInt(maxPollIntervalMs)
            );
        }

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> rawStream = builder.stream(
                rawTopic,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Raw sensor records use user/room keys so one room's events stay ordered together.
        // P7: Track all raw room messages, including invalid readings, to detect silent sensors.
        String sensorLastSeenStoreName = "sensor-last-seen-store";
        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(sensorLastSeenStoreName),
                        Serdes.String(),
                        Serdes.String()
                )
        );
        rawStream.transform(new DeadSensorAlertSupplier(sensorLastSeenStoreName), sensorLastSeenStoreName)
                .filter((key, alert) -> alert != null)
                .to(unifiedAlertTopic, Produced.with(Serdes.String(), Serdes.String()));

        KStream<String, ValidationResult> validatedStream = rawStream.transform(
                new TransformerSupplier<>() {
                    @Override
                    public Transformer<String, String, KeyValue<String, ValidationResult>> get() {
                        return new Transformer<>() {
                            private ProcessorContext context;

                            @Override
                            public void init(ProcessorContext context) {
                                this.context = context;
                            }

                            @Override
                            public KeyValue<String, ValidationResult> transform(String key, String rawValue) {
                                return validateReading(key, rawValue, context.timestamp());
                            }

                            @Override
                            public void close() {
                            }
                        };
                    }
                }
        );

        KStream<String, String> cleanStream = validatedStream
                .filter((k, res) -> res != null && res.valid)
                .map((k, res) -> {
                    System.out.println("[CLEAN_READING] key=" + k + " payload=" + res.cleanJson);
                    influxWriter.writeCleanReading(k, res.cleanJson);
                    return KeyValue.pair(k, res.cleanJson);
                });

        cleanStream.to(cleanTopic, Produced.with(Serdes.String(), Serdes.String()));

        // P7: Remember each room's range state so alerts fire only on entry into an unsafe range.
        String rangeStateStoreName = "range-state-store";
        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(rangeStateStoreName),
                        Serdes.String(),
                        Serdes.String()
                )
        );
        cleanStream
                .filter((key, json) -> isTemperatureReading(json))
                .processValues(new RangeAlertProcessorSupplier(rangeStateStoreName), rangeStateStoreName)
                .filter((key, alert) -> alert != null)
                .to(unifiedAlertTopic, Produced.with(Serdes.String(), Serdes.String()));

        // P2: Count errors per sensor and simulated day; emit threshold alerts and health reports.
        KStream<String, ValidationResult> invalidStream = validatedStream
                .filter((k, res) -> res != null && !res.valid);

        Serde<ValidationResult> validationSerde = new ValidationResultSerde();

        KTable<String, Long> errorCounts = invalidStream
                .selectKey((key, result) -> key + "|" + result.day)
                .groupByKey(Grouped.with(Serdes.String(), validationSerde))
                .count(Materialized.as("sensor-error-counts-store"));

        KStream<String, Long> errorCountUpdates = errorCounts.toStream();

        KStream<String, String> alertsStream = errorCountUpdates
                .filter((k, count) -> count != null && count >= errorThreshold)
                .map((k, count) -> {
                    int daySeparator = k.lastIndexOf('|');
                    String sensorKey = daySeparator < 0 ? k : k.substring(0, daySeparator);
                    String day = daySeparator < 0 ? "" : k.substring(daySeparator + 1);
                    ObjectNode alert = MAPPER.createObjectNode();
                    alert.put("key", sensorKey);
                    alert.put("day", day);
                    alert.put("error_count", count);
                    alert.put("threshold", errorThreshold);
                    alert.put("alert", "SENSOR_ERROR_THRESHOLD_EXCEEDED");
                    alert.put("timestamp", Instant.now().toString());
                    String json = alert.toString();
                    System.out.println("[ALERT] " + json);
                    return KeyValue.pair(sensorKey, json);
                });

        alertsStream.to(alertTopic, Produced.with(Serdes.String(), Serdes.String()));

        alertsStream
                .map((key, json) -> {
                    try {
                        JsonNode source = MAPPER.readTree(json);
                        String sensorKey = source.path("key").asText(key);
                        String[] parts = sensorKey.split("/", 2);
                        ObjectNode alert = MAPPER.createObjectNode();
                        alert.put("type", "NEEDS_MAINTENANCE");
                        alert.put("user", parts.length > 0 ? parts[0] : "unknown");
                        alert.put("room", parts.length > 1 ? parts[1] : "unknown");
                        alert.put("message", "Sensor error threshold exceeded");
                        alert.put("value", source.path("error_count").asLong());
                        alert.put("timestamp", source.path("timestamp").asText(Instant.now().toString()));
                        alert.put("error_count", source.path("error_count").asLong());
                        alert.put("threshold", source.path("threshold").asInt(errorThreshold));
                        alert.put("day", source.path("day").asText());
                        return KeyValue.pair(sensorKey, alert.toString());
                    } catch (Exception e) {
                        throw new IllegalStateException("Could not format maintenance alert", e);
                    }
                })
                .to(unifiedAlertTopic, Produced.with(Serdes.String(), Serdes.String()));

        errorCountUpdates
                .map((k, count) -> {
                    int daySeparator = k.lastIndexOf('|');
                    String sensorKey = daySeparator < 0 ? k : k.substring(0, daySeparator);
                    String day = daySeparator < 0 ? "" : k.substring(daySeparator + 1);
                    ObjectNode report = MAPPER.createObjectNode();
                    report.put("key", sensorKey);
                    report.put("day", day);
                    report.put("error_count", count);
                    report.put("threshold", errorThreshold);
                    report.put("status", count >= errorThreshold ? "NEEDS_MAINTENANCE" : "OK");
                    report.put("timestamp", Instant.now().toString());
                    String json = report.toString();
                    System.out.println("[SENSOR_HEALTH] " + json);
                    return KeyValue.pair(sensorKey, json);
                })
                .to(sensorHealthTopic, Produced.with(Serdes.String(), Serdes.String()));

        // P3: Settings use the user key because one mode and comfort range apply to the whole home.
        KTable<String, String> userSettingsTable = builder.table(
                settingsTopic,
                Consumed.with(Serdes.String(), Serdes.String()),
                Materialized.as("user-settings-store")
        );

        // P4: Re-key and repartition by user so each home's readings co-partition with its settings.
        KStream<String, String> tempCleanByUser = cleanStream
                .filter((k, json) -> {
                    try {
                        JsonNode n = MAPPER.readTree(json);
                        String ev = n.hasNonNull("event_type") ? n.get("event_type").asText() : "temperature";
                        return "temperature".equals(ev) && n.has("value") && n.get("value").isNumber();
                    } catch (Exception e) {
                        return false;
                    }
                })
                .selectKey((k, json) -> extractUser(k, json))
                .repartition(Repartitioned.with(Serdes.String(), Serdes.String()));

        String pumpStateStoreName = "heatpump-last-state-store";
        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(pumpStateStoreName),
                        Serdes.String(),
                        Serdes.String()
                )
        );

        KStream<String, String> joinedReadings = tempCleanByUser
                .leftJoin(
                        userSettingsTable,
                        HeatPumpStreamsApp::buildJoinedPayload
                );

        // Actuation state stays keyed by user/room so every heat pump changes independently.
        KStream<String, String> commandStream = joinedReadings
                .processValues(new ActuateProcessorSupplier(pumpStateStoreName, actuateSleepMs), pumpStateStoreName)
                .filter((k, cmdJson) -> cmdJson != null);

        commandStream.to(commandsTopic, Produced.with(Serdes.String(), Serdes.String()));

        // P5: User-keyed hourly statistics combine all rooms in one home and window.
        String statsStoreName = "home-stats-store";
        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(statsStoreName),
                        Serdes.String(),
                        Serdes.String()
                )
        );

        KStream<String, String> statsStream = tempCleanByUser
                .processValues(new StatsProcessorSupplier(statsStoreName), statsStoreName)
                .filter((k, statsJson) -> statsJson != null);

        statsStream.to(statsTopic, Produced.with(Serdes.String(), Serdes.String()));

        // P6: Re-key by user so pump status from every room contributes to one daily bill.
        String billStoreName = "energy-bill-store";
        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(billStoreName),
                        Serdes.String(),
                        Serdes.String()
                )
        );

        KStream<String, String> billStream = cleanStream
                .selectKey((key, json) -> extractUser(key, json))
                .repartition(Repartitioned.with(Serdes.String(), Serdes.String()))
                .processValues(
                        new EnergyBillProcessorSupplier(billStoreName, pumpPowerKw, pricePerKwh, reportIntervalHours),
                        billStoreName
                )
                .filter((k, billJson) -> billJson != null);

        billStream.to(billTopic, Produced.with(Serdes.String(), Serdes.String()));

        // P8: Count in-range readings per user and simulated day using the joined settings.
        String comfortStoreName = "comfort-counts-store";
        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(comfortStoreName),
                        Serdes.String(),
                        Serdes.String()
                )
        );
        KStream<String, String> comfortStream = joinedReadings
                .processValues(new ComfortProcessorSupplier(comfortStoreName), comfortStoreName)
                .filter((key, value) -> value != null);

        String leaderboardStoreName = "leaderboard-store";
        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(leaderboardStoreName),
                        Serdes.String(),
                        Serdes.String()
                )
        );
        // The single "all" key joins every user's scores; it is a deliberate global scalability bottleneck.
        KStream<String, String> leaderboardInputs = billStream
                .mapValues(value -> leaderboardEvent("cost", value))
                .merge(comfortStream.mapValues(value -> leaderboardEvent("comfort", value)))
                .selectKey((key, value) -> "all")
                .repartition(Repartitioned.with(Serdes.String(), Serdes.String()));

        leaderboardInputs
                .transform(
                        new LeaderboardProcessorSupplier(leaderboardStoreName, leaderboardIntervalSeconds),
                        leaderboardStoreName
                )
                .to(leaderboardTopic, Produced.with(Serdes.String(), Serdes.String()));

        Topology topology = builder.build();
        System.out.println("=== TOPOLOGY DESCRIBE ===");
        System.out.println(topology.describe());
        System.out.println("==========================");

        KafkaStreams streams = new KafkaStreams(topology, props);
        streams.setStateListener((newState, oldState) ->
                System.out.println("[KAFKA_STREAMS_STATE] " + oldState + " -> " + newState)
        );

        streams.setUncaughtExceptionHandler(ex -> {
        System.err.println("[KAFKA_STREAMS_UNCAUGHT_EXCEPTION] " + ex);
        ex.printStackTrace(System.err);
        return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        });

        CountDownLatch latch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down KafkaStreams...");
            streams.close();
            latch.countDown();
        }));

        try {
            streams.start();
            latch.await();
        } catch (Throwable e) {
            e.printStackTrace();
            System.exit(1);
        }
    }

    private static KeyValue<String, ValidationResult> validateReading(String key, String rawValue, long kafkaTimestamp) {
        String effectiveKey = (key != null && !key.isBlank()) ? key : "unknown";
        String day = extractSimulatedDay(rawValue, kafkaTimestamp);
        if (rawValue == null || rawValue.isBlank()) {
            return KeyValue.pair(effectiveKey,
                    ValidationResult.invalid(effectiveKey, "empty_payload", rawValue, day));
        }

        try {
            JsonNode node = MAPPER.readTree(rawValue);
            String room = node.hasNonNull("room") ? node.get("room").asText() : effectiveKey;
            String eventType = node.hasNonNull("event_type") ? node.get("event_type").asText() : "temperature";
            String resolvedKey = node.hasNonNull("user") && node.hasNonNull("room")
                    ? node.get("user").asText() + "/" + room
                    : effectiveKey;

            if ("heatpump_status".equals(eventType)) {
                if (!node.has("status") || !node.get("status").canConvertToInt()) {
                    return KeyValue.pair(resolvedKey,
                            ValidationResult.invalid(resolvedKey, "invalid_status", rawValue, day));
                }
                int status = node.get("status").asInt();
                if (status != 0 && status != 1) {
                    return KeyValue.pair(resolvedKey,
                            ValidationResult.invalid(resolvedKey, "status_out_of_range", rawValue, day));
                }
                return KeyValue.pair(resolvedKey, ValidationResult.valid(resolvedKey, rawValue));
            }

            if (!node.has("value") || !node.get("value").isNumber()) {
                return KeyValue.pair(resolvedKey,
                        ValidationResult.invalid(resolvedKey, "missing_or_non_numeric_value", rawValue, day));
            }

            double value = node.get("value").asDouble();
            if (Double.isNaN(value) || Double.isInfinite(value)) {
                return KeyValue.pair(resolvedKey,
                        ValidationResult.invalid(resolvedKey, "non_finite_value", rawValue, day));
            }
            if (Math.abs(value - 100.0) < 1e-9) {
                return KeyValue.pair(resolvedKey,
                        ValidationResult.invalid(resolvedKey, "sensor_error_value_100", rawValue, day));
            }
            if (value < -30.0 || value > 60.0) {
                return KeyValue.pair(resolvedKey,
                        ValidationResult.invalid(resolvedKey, "temperature_out_of_range", rawValue, day));
            }
            return KeyValue.pair(resolvedKey, ValidationResult.valid(resolvedKey, rawValue));
        } catch (Exception ex) {
            return KeyValue.pair(effectiveKey,
                    ValidationResult.invalid(effectiveKey, "malformed_json", rawValue, day));
        }
    }

    private static boolean isTemperatureReading(String json) {
        try {
            JsonNode reading = MAPPER.readTree(json);
            return "temperature".equals(reading.path("event_type").asText("temperature"))
                    && reading.has("value")
                    && reading.get("value").isNumber();
        } catch (Exception e) {
            return false;
        }
    }

    private static String extractSimulatedDay(String rawValue, long kafkaTimestamp) {
        if (rawValue != null) {
            try {
                JsonNode node = MAPPER.readTree(rawValue);
                if (node.hasNonNull("timestamp")) {
                    String timestamp = node.get("timestamp").asText();
                    return LocalDate.parse(timestamp.substring(0, 10)).toString();
                }
            } catch (Exception ignored) {
            }
        }
        Instant fallback = kafkaTimestamp >= 0 ? Instant.ofEpochMilli(kafkaTimestamp) : Instant.now();
        return fallback.atZone(ZoneOffset.UTC).toLocalDate().toString();
    }

    private static String sensorKey(String key, String json) {
        try {
            JsonNode reading = MAPPER.readTree(json);
            if (reading.hasNonNull("user") && reading.hasNonNull("room")) {
                return reading.get("user").asText() + "/" + reading.get("room").asText();
            }
        } catch (Exception ignored) {
        }
        return key != null && key.contains("/") ? key : null;
    }

    private static ObjectNode alert(String type, String user, String room, String message, Double value) {
        ObjectNode result = MAPPER.createObjectNode();
        result.put("type", type);
        result.put("user", user);
        result.put("room", room);
        result.put("message", message);
        if (value != null) {
            result.put("value", value);
        }
        result.put("timestamp", Instant.now().toString());
        return result;
    }

    public static class DeadSensorAlertSupplier
            implements TransformerSupplier<String, String, KeyValue<String, String>> {
        private final String storeName;

        public DeadSensorAlertSupplier(String storeName) {
            this.storeName = storeName;
        }

        @Override
        public Transformer<String, String, KeyValue<String, String>> get() {
            return new Transformer<>() {
                private ProcessorContext context;
                private KeyValueStore<String, String> lastSeenStore;

                @Override
                public void init(ProcessorContext context) {
                    this.context = context;
                    this.lastSeenStore = context.getStateStore(storeName);
                    context.schedule(Duration.ofSeconds(10), PunctuationType.WALL_CLOCK_TIME, now -> {
                        java.util.List<String> staleSensors = new java.util.ArrayList<>();
                        try (KeyValueIterator<String, String> sensors = lastSeenStore.all()) {
                            while (sensors.hasNext()) {
                                KeyValue<String, String> sensor = sensors.next();
                                try {
                                    JsonNode state = MAPPER.readTree(sensor.value);
                                    if (!state.path("dead").asBoolean()
                                            && now - state.path("last_seen").asLong() > 60_000L) {
                                        staleSensors.add(sensor.key);
                                    }
                                } catch (Exception e) {
                                    System.err.println("[DEAD_SENSOR_ERR] Invalid state for " + sensor.key + ": " + e.getMessage());
                                }
                            }
                        }
                        for (String staleSensor : staleSensors) {
                            String saved = lastSeenStore.get(staleSensor);
                            try {
                                JsonNode state = MAPPER.readTree(saved);
                                ((ObjectNode) state).put("dead", true);
                                lastSeenStore.put(staleSensor, state.toString());
                                String[] parts = staleSensor.split("/", 2);
                                ObjectNode deadAlert = alert(
                                        "DEAD_SENSOR",
                                        parts[0],
                                        parts.length > 1 ? parts[1] : "unknown",
                                        "Sensor has not sent data for more than 60 seconds",
                                        null
                                );
                                String json = deadAlert.toString();
                                System.out.println("[ALERT] " + json);
                                context.forward(staleSensor, json);
                            } catch (Exception e) {
                                System.err.println("[DEAD_SENSOR_ERR] Could not mark " + staleSensor + " dead: " + e.getMessage());
                            }
                        }
                    });
                }

                @Override
                public KeyValue<String, String> transform(String key, String value) {
                    String sensor = sensorKey(key, value);
                    if (sensor == null) {
                        return null;
                    }
                    boolean wasDead = false;
                    String existing = lastSeenStore.get(sensor);
                    if (existing != null) {
                        try {
                            wasDead = MAPPER.readTree(existing).path("dead").asBoolean();
                        } catch (Exception e) {
                            System.err.println("[DEAD_SENSOR_ERR] Invalid state for " + sensor + ": " + e.getMessage());
                        }
                    }
                    ObjectNode state = MAPPER.createObjectNode();
                    state.put("last_seen", System.currentTimeMillis());
                    state.put("dead", false);
                    lastSeenStore.put(sensor, state.toString());
                    if (wasDead) {
                        System.out.println("[SENSOR_ALIVE] key=" + sensor);
                    }
                    return null;
                }

                @Override
                public void close() {
                }
            };
        }
    }

    public static class RangeAlertProcessorSupplier
            implements FixedKeyProcessorSupplier<String, String, String> {
        private final String storeName;

        public RangeAlertProcessorSupplier(String storeName) {
            this.storeName = storeName;
        }

        @Override
        public FixedKeyProcessor<String, String, String> get() {
            return new FixedKeyProcessor<>() {
                private FixedKeyProcessorContext<String, String> context;
                private KeyValueStore<String, String> rangeStateStore;

                @Override
                public void init(FixedKeyProcessorContext<String, String> context) {
                    this.context = context;
                    this.rangeStateStore = context.getStateStore(storeName);
                }

                @Override
                public void process(FixedKeyRecord<String, String> record) {
                    try {
                        JsonNode reading = MAPPER.readTree(record.value());
                        if (!isTemperatureReading(record.value())) {
                            return;
                        }
                        double temperature = reading.get("value").asDouble();
                        boolean outsideRange = temperature < 12.0 || temperature > 30.0;
                        String previousState = rangeStateStore.get(record.key());
                        if (outsideRange && !"OUT".equals(previousState)) {
                            rangeStateStore.put(record.key(), "OUT");
                            String[] parts = record.key().split("/", 2);
                            String user = reading.path("user").asText(parts[0]);
                            String room = reading.path("room").asText(parts.length > 1 ? parts[1] : "unknown");
                            ObjectNode rangeAlert = alert(
                                    "OUT_OF_SAFE_RANGE",
                                    user,
                                    room,
                                    "Temperature is below 12 or above 30 degrees",
                                    temperature
                            );
                            String json = rangeAlert.toString();
                            System.out.println("[ALERT] " + json);
                            context.forward(record.withValue(json));
                        } else if (!outsideRange && "OUT".equals(previousState)) {
                            rangeStateStore.put(record.key(), "IN");
                        } else if (previousState == null) {
                            rangeStateStore.put(record.key(), "IN");
                        }
                    } catch (Exception e) {
                        System.err.println("[RANGE_ALERT_ERR] " + e.getMessage());
                    }
                }
            };
        }
    }

    private static String extractSimulatedHour(JsonNode reading) {
        if (reading.hasNonNull("timestamp")) {
            String timestamp = reading.get("timestamp").asText();
            try {
                return LocalDateTime.parse(timestamp).format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH"));
            } catch (DateTimeParseException localParseError) {
                try {
                    return OffsetDateTime.parse(timestamp).toLocalDateTime()
                            .format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH"));
                } catch (DateTimeParseException offsetParseError) {
                    System.out.println("[STATS_WARN] Invalid simulated timestamp: " + timestamp);
                }
            }
        }
        return LocalDateTime.now(ZoneOffset.UTC)
                .format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH"));
    }

    private static String extractUser(String key, String json) {
        try {
            JsonNode n = MAPPER.readTree(json);
            if (n.hasNonNull("user")) {
                return n.get("user").asText();
            }
        } catch (Exception ignored) {
        }
        if (key != null && key.contains("/")) {
            return key.split("/", 2)[0];
        }
        return (key != null && !key.isBlank()) ? key : "user1";
    }

    private static String buildJoinedPayload(String readingJson, String settingsJson) {
        ObjectNode wrapper = MAPPER.createObjectNode();
        try {
            wrapper.set("reading", MAPPER.readTree(readingJson));
        } catch (Exception e) {
            wrapper.putNull("reading");
        }
        if (settingsJson != null && !settingsJson.isBlank()) {
            try {
                wrapper.set("settings", MAPPER.readTree(settingsJson));
                return wrapper.toString();
            } catch (Exception ignored) {
            }
        }
        ObjectNode defaultSettings = MAPPER.createObjectNode();
        defaultSettings.put("mode", "comfort");
        wrapper.set("settings", defaultSettings);
        return wrapper.toString();
    }

    private static double[] temperatureRange(JsonNode settings, String mode) {
        if (settings != null && settings.has("min") && settings.get("min").isNumber()
                && settings.has("max") && settings.get("max").isNumber()) {
            return new double[]{settings.get("min").asDouble(), settings.get("max").asDouble()};
        }
        if (settings != null && settings.has("target_temp") && settings.get("target_temp").isNumber()) {
            double min = settings.get("target_temp").asDouble();
            return new double[]{min, min + 1.0};
        }
        return switch (mode) {
            case "eco" -> new double[]{17.0, 20.0};
            case "away" -> new double[]{12.0, 14.0};
            default -> new double[]{20.0, 25.0};
        };
    }

    private static String leaderboardEvent(String type, String payload) {
        try {
            ObjectNode event = MAPPER.createObjectNode();
            event.put("type", type);
            event.set("data", MAPPER.readTree(payload));
            return event.toString();
        } catch (Exception e) {
            throw new IllegalStateException("Could not format leaderboard input", e);
        }
    }

    public static class ActuateProcessorSupplier implements FixedKeyProcessorSupplier<String, String, String> {
        private final String storeName;
        private final long sleepMs;

        public ActuateProcessorSupplier(String storeName, long sleepMs) {
            this.storeName = storeName;
            this.sleepMs = sleepMs;
        }

        @Override
        public FixedKeyProcessor<String, String, String> get() {
            return new FixedKeyProcessor<>() {
                private FixedKeyProcessorContext<String, String> context;
                private KeyValueStore<String, String> stateStore;

                @Override
                public void init(FixedKeyProcessorContext<String, String> context) {
                    this.context = context;
                    this.stateStore = context.getStateStore(storeName);
                }

                @Override
                public void process(FixedKeyRecord<String, String> record) {
                    if (sleepMs > 0) {
                        try {
                            Thread.sleep(sleepMs);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            System.out.println("[ACTUATE_ERR] Interrupted during configured sleep");
                            return;
                        }
                    }
                    String userKey = record.key();
                    String joinedJson = record.value();
                    try {
                        JsonNode root = MAPPER.readTree(joinedJson);
                        JsonNode reading = root.get("reading");
                        JsonNode settings = root.get("settings");

                        if (reading == null || !reading.has("value") || !reading.get("value").isNumber()) {
                            return;
                        }

                        String room = reading.hasNonNull("room") ? reading.get("room").asText() : "unknown";
                        String user = reading.hasNonNull("user") ? reading.get("user").asText() : userKey;
                        double temp = reading.get("value").asDouble();

                        String mode = (settings != null && settings.hasNonNull("mode"))
                                ? settings.get("mode").asText().toLowerCase()
                                : "comfort";

                        double[] range = temperatureRange(settings, mode);
                        double minTemp = range[0];
                        double maxTemp = range[1];

                        String roomStateKey = user + "/" + room;
                        String prevState = stateStore.get(roomStateKey);
                        String desiredState;
                        if (temp < ANTIFREEZE_TEMP || temp < minTemp) {
                            desiredState = "ON";
                        } else if (temp > maxTemp) {
                            desiredState = "OFF";
                        } else {
                            desiredState = prevState == null ? "OFF" : prevState;
                        }

                        if (desiredState.equals(prevState)) {
                            return;
                        }

                        stateStore.put(roomStateKey, desiredState);

                        ObjectNode cmd = MAPPER.createObjectNode();
                        cmd.put("user", user);
                        cmd.put("room", room);
                        cmd.put("command", desiredState);
                        cmd.put("status", "ON".equals(desiredState) ? 1 : 0);
                        cmd.put("mode", mode);
                        cmd.put("temperature", temp);
                        cmd.put("target_temp", minTemp);
                        cmd.put("min", minTemp);
                        cmd.put("max", maxTemp);
                        cmd.put("reason", temp < ANTIFREEZE_TEMP ? "antifreeze_protection" : "mode_target_control");
                        cmd.put("timestamp", Instant.now().toString());

                        String out = cmd.toString();
                        System.out.println("[ACTUATE] key=" + roomStateKey + " " + prevState + " -> " + desiredState + " cmd=" + out);
                        context.forward(record.withValue(out));
                    } catch (Exception e) {
                        System.out.println("[ACTUATE_ERR] " + e.getMessage());
                    }
                }
            };
        }
    }

    public static class StatsProcessorSupplier implements FixedKeyProcessorSupplier<String, String, String> {
        private final String storeName;

        public StatsProcessorSupplier(String storeName) {
            this.storeName = storeName;
        }

        @Override
        public FixedKeyProcessor<String, String, String> get() {
            return new FixedKeyProcessor<>() {
                private FixedKeyProcessorContext<String, String> context;
                private KeyValueStore<String, String> statsStore;

                @Override
                public void init(FixedKeyProcessorContext<String, String> context) {
                    this.context = context;
                    this.statsStore = context.getStateStore(storeName);
                }

                @Override
                public void process(FixedKeyRecord<String, String> record) {
                    String userKey = record.key();
                    try {
                        JsonNode reading = MAPPER.readTree(record.value());
                        if (reading == null || !reading.has("value") || !reading.get("value").isNumber()) {
                            return;
                        }
                        double temp = reading.get("value").asDouble();
                        String room = reading.hasNonNull("room") ? reading.get("room").asText() : "unknown";
                        String window = extractSimulatedHour(reading);
                        String statsKey = userKey + "|" + window;

                        String prefix = userKey + "|";
                        java.util.List<String> olderKeys = new java.util.ArrayList<>();
                        try (KeyValueIterator<String, String> entries =
                                     statsStore.range(prefix, prefix + Character.MAX_VALUE)) {
                            while (entries.hasNext()) {
                                String existingKey = entries.next().key;
                                String existingWindow = existingKey.substring(prefix.length());
                                if (existingWindow.compareTo(window) < 0) {
                                    olderKeys.add(existingKey);
                                }
                            }
                        }
                        for (String olderKey : olderKeys) {
                            statsStore.delete(olderKey);
                        }

                        String existing = statsStore.get(statsKey);
                        int count = 0;
                        double sum = 0.0;
                        Double minRaw = null;
                        Double maxRaw = null;

                        if (existing != null && !existing.isBlank()) {
                            JsonNode prev = MAPPER.readTree(existing);
                            count = prev.path("count").asInt(0);
                            sum = prev.path("sum").asDouble(0.0);
                            if (prev.has("min_raw") && prev.get("min_raw").isNumber()) {
                                minRaw = prev.get("min_raw").asDouble();
                            }
                            if (prev.has("max_raw") && prev.get("max_raw").isNumber()) {
                                maxRaw = prev.get("max_raw").asDouble();
                            }
                        }

                        count += 1;
                        sum += temp;
                        minRaw = (minRaw == null) ? temp : Math.min(minRaw, temp);
                        maxRaw = (maxRaw == null) ? temp : Math.max(maxRaw, temp);
                        double avg = sum / count;

                        ObjectNode updated = MAPPER.createObjectNode();
                        updated.put("user", userKey);
                        updated.put("last_room", room);
                        updated.put("count", count);
                        updated.put("sum", sum);
                        updated.put("min_raw", minRaw);
                        updated.put("max_raw", maxRaw);
                        updated.put("avg_temp", Math.round(avg * 100.0) / 100.0);
                        updated.put("min_temp", Math.round(minRaw * 100.0) / 100.0);
                        updated.put("max_temp", Math.round(maxRaw * 100.0) / 100.0);
                        updated.put("window", window);
                        updated.put("timestamp", Instant.now().toString());

                        statsStore.put(statsKey, updated.toString());
                        String out = updated.toString();
                        System.out.println("[STATS] key=" + userKey + " " + out);
                        context.forward(record.withValue(out));
                    } catch (Exception e) {
                        System.out.println("[STATS_ERR] " + e.getMessage());
                    }
                }
            };
        }
    }

    public static class ComfortProcessorSupplier implements FixedKeyProcessorSupplier<String, String, String> {
        private final String storeName;

        public ComfortProcessorSupplier(String storeName) {
            this.storeName = storeName;
        }

        @Override
        public FixedKeyProcessor<String, String, String> get() {
            return new FixedKeyProcessor<>() {
                private FixedKeyProcessorContext<String, String> context;
                private KeyValueStore<String, String> comfortStore;

                @Override
                public void init(FixedKeyProcessorContext<String, String> context) {
                    this.context = context;
                    this.comfortStore = context.getStateStore(storeName);
                }

                @Override
                public void process(FixedKeyRecord<String, String> record) {
                    try {
                        JsonNode joined = MAPPER.readTree(record.value());
                        JsonNode reading = joined.path("reading");
                        JsonNode settings = joined.path("settings");
                        if (!reading.has("value") || !reading.get("value").isNumber()) {
                            return;
                        }
                        String user = reading.path("user").asText(record.key());
                        String day = extractSimulatedDay(reading.toString(), record.timestamp());
                        String mode = settings.path("mode").asText("comfort").toLowerCase();
                        double[] range = temperatureRange(settings, mode);
                        double temperature = reading.get("value").asDouble();
                        String storeKey = user + "|" + day;

                        int totalCount = 0;
                        int comfortCount = 0;
                        String existing = comfortStore.get(storeKey);
                        if (existing != null) {
                            JsonNode previous = MAPPER.readTree(existing);
                            totalCount = previous.path("total_count").asInt();
                            comfortCount = previous.path("comfort_count").asInt();
                        }
                        totalCount++;
                        if (temperature >= range[0] && temperature <= range[1]) {
                            comfortCount++;
                        }
                        double comfortPct = totalCount == 0 ? 0.0 : comfortCount * 100.0 / totalCount;

                        ObjectNode updated = MAPPER.createObjectNode();
                        updated.put("user", user);
                        updated.put("day", day);
                        updated.put("total_count", totalCount);
                        updated.put("comfort_count", comfortCount);
                        updated.put("comfort_pct", comfortPct);
                        comfortStore.put(storeKey, updated.toString());
                        context.forward(record.withValue(updated.toString()));
                    } catch (Exception e) {
                        System.err.println("[COMFORT_ERR] " + e.getMessage());
                    }
                }
            };
        }
    }

    public static class LeaderboardProcessorSupplier
            implements TransformerSupplier<String, String, KeyValue<String, String>> {
        private final String storeName;
        private final long intervalSeconds;

        public LeaderboardProcessorSupplier(String storeName, long intervalSeconds) {
            this.storeName = storeName;
            this.intervalSeconds = intervalSeconds;
        }

        @Override
        public Transformer<String, String, KeyValue<String, String>> get() {
            return new Transformer<>() {
                private ProcessorContext context;
                private KeyValueStore<String, String> leaderboardStore;

                @Override
                public void init(ProcessorContext context) {
                    this.context = context;
                    this.leaderboardStore = context.getStateStore(storeName);
                    context.schedule(Duration.ofSeconds(intervalSeconds), PunctuationType.WALL_CLOCK_TIME, now -> publish());
                }

                @Override
                public KeyValue<String, String> transform(String key, String value) {
                    try {
                        JsonNode event = MAPPER.readTree(value);
                        JsonNode data = event.path("data");
                        String type = event.path("type").asText();
                        String user = data.path("user").asText();
                        String day = data.path("day").asText();
                        if (user.isBlank() || day.isBlank()) {
                            return null;
                        }

                        String storeKey = day + "|" + user;
                        ObjectNode updated = MAPPER.createObjectNode();
                        String existing = leaderboardStore.get(storeKey);
                        if (existing != null) {
                            updated.setAll((ObjectNode) MAPPER.readTree(existing));
                        }
                        updated.put("day", day);
                        updated.put("user", user);
                        if ("cost".equals(type) && data.has("total_cost") && data.get("total_cost").isNumber()) {
                            updated.put("total_cost", data.get("total_cost").asDouble());
                        } else if ("comfort".equals(type) && data.has("comfort_pct")
                                && data.get("comfort_pct").isNumber()) {
                            updated.put("comfort_pct", data.get("comfort_pct").asDouble());
                        }
                        leaderboardStore.put(storeKey, updated.toString());
                    } catch (Exception e) {
                        System.err.println("[LEADERBOARD_ERR] " + e.getMessage());
                    }
                    return null;
                }

                private void publish() {
                    try {
                        java.util.List<JsonNode> users = new java.util.ArrayList<>();
                        String latestDay = null;
                        try (KeyValueIterator<String, String> entries = leaderboardStore.all()) {
                            while (entries.hasNext()) {
                                JsonNode user = MAPPER.readTree(entries.next().value);
                                String day = user.path("day").asText();
                                users.add(user);
                                if (latestDay == null || day.compareTo(latestDay) > 0) {
                                    latestDay = day;
                                }
                            }
                        }
                        if (latestDay == null) {
                            return;
                        }

                        java.util.List<JsonNode> costRanking = new java.util.ArrayList<>();
                        java.util.List<JsonNode> comfortRanking = new java.util.ArrayList<>();
                        for (JsonNode user : users) {
                            if (!latestDay.equals(user.path("day").asText())) {
                                continue;
                            }
                            if (user.path("total_cost").isNumber()) {
                                costRanking.add(user);
                            }
                            if (user.path("comfort_pct").isNumber()) {
                                comfortRanking.add(user);
                            }
                        }
                        costRanking.sort(java.util.Comparator
                                .comparingDouble((JsonNode user) -> user.path("total_cost").asDouble())
                                .thenComparing(user -> user.path("user").asText()));
                        comfortRanking.sort(java.util.Comparator
                                .comparingDouble((JsonNode user) -> user.path("comfort_pct").asDouble())
                                .reversed()
                                .thenComparing(user -> user.path("user").asText()));

                        ObjectNode result = MAPPER.createObjectNode();
                        result.put("day", latestDay);
                        com.fasterxml.jackson.databind.node.ArrayNode byCost = result.putArray("by_cost");
                        for (int i = 0; i < costRanking.size(); i++) {
                            JsonNode user = costRanking.get(i);
                            ObjectNode row = byCost.addObject();
                            row.put("rank", i + 1);
                            row.put("user", user.path("user").asText());
                            row.put("total_cost", user.path("total_cost").asDouble());
                        }
                        com.fasterxml.jackson.databind.node.ArrayNode byComfort = result.putArray("by_comfort");
                        for (int i = 0; i < comfortRanking.size(); i++) {
                            JsonNode user = comfortRanking.get(i);
                            ObjectNode row = byComfort.addObject();
                            row.put("rank", i + 1);
                            row.put("user", user.path("user").asText());
                            row.put("comfort_pct", user.path("comfort_pct").asDouble());
                        }
                        result.put("timestamp", Instant.now().toString());
                        System.out.println("[LEADERBOARD] " + result);
                        context.forward("all", result.toString());
                    } catch (Exception e) {
                        System.err.println("[LEADERBOARD_ERR] " + e.getMessage());
                    }
                }

                @Override
                public void close() {
                }
            };
        }
    }

    public static class EnergyBillProcessorSupplier implements FixedKeyProcessorSupplier<String, String, String> {
        private final String storeName;
        private final double pumpPowerKw;
        private final double pricePerKwh;
        private final double reportIntervalHours;

        public EnergyBillProcessorSupplier(String storeName, double pumpPowerKw, double pricePerKwh, double reportIntervalHours) {
            this.storeName = storeName;
            this.pumpPowerKw = pumpPowerKw;
            this.pricePerKwh = pricePerKwh;
            this.reportIntervalHours = reportIntervalHours;
        }

        @Override
        public FixedKeyProcessor<String, String, String> get() {
            return new FixedKeyProcessor<>() {
                private FixedKeyProcessorContext<String, String> context;
                private KeyValueStore<String, String> billStore;

                @Override
                public void init(FixedKeyProcessorContext<String, String> context) {
                    this.context = context;
                    this.billStore = context.getStateStore(storeName);
                }

                @Override
                public void process(FixedKeyRecord<String, String> record) {
                    String userKey = record.key();
                    try {
                        JsonNode reading = MAPPER.readTree(record.value());
                        String eventType = reading.path("event_type").asText("temperature");
                        String room = reading.path("room").asText("unknown");
                        String pumpStateKey = "pump|" + userKey + "/" + room;

                        if ("heatpump_status".equals(eventType)) {
                            int status = reading.path("status").asInt(0);
                            billStore.put(pumpStateKey, status == 1 ? "ON" : "OFF");
                            return;
                        }
                        if (!reading.has("value") || !reading.get("value").isNumber()) {
                            return;
                        }

                        String pumpState = billStore.get(pumpStateKey);
                        boolean pumpOn = "ON".equals(pumpState);
                        LocalDateTime simulatedTime = parseSimulatedDateTime(reading);
                        boolean hasSimulatedTime = simulatedTime != null;
                        if (!hasSimulatedTime) {
                            simulatedTime = LocalDateTime.now(ZoneOffset.UTC);
                        }
                        String day = simulatedTime.toLocalDate().toString();
                        int hour = simulatedTime.getHour();
                        String tariff = hour < 8 ? "night" : (hour >= 18 && hour < 22 ? "peak" : "day");
                        double unitPrice = hasSimulatedTime
                                ? (hour < 8 ? 0.10 : (hour >= 18 && hour < 22 ? 0.25 : 0.15))
                                : pricePerKwh;
                        double kwhAdded = pumpOn ? pumpPowerKw * reportIntervalHours : 0.0;
                        double costAdded = kwhAdded * unitPrice;

                        double totalKwh = 0.0;
                        double totalCost = 0.0;
                        int minutesOn = 0;
                        String existing = billStore.get("bill|" + userKey);
                        if (existing != null && !existing.isBlank()) {
                            JsonNode prev = MAPPER.readTree(existing);
                            if (day.equals(prev.path("day").asText())) {
                                totalKwh = prev.path("total_kwh").asDouble(0.0);
                                totalCost = prev.path("total_cost").asDouble(0.0);
                                minutesOn = prev.path("minutes_on").asInt(0);
                            }
                        }
                        if (pumpOn) {
                            minutesOn++;
                        }
                        totalKwh += kwhAdded;
                        totalCost += costAdded;

                        ObjectNode bill = MAPPER.createObjectNode();
                        bill.put("user", userKey);
                        bill.put("last_command", pumpOn ? "ON" : "OFF");
                        bill.put("kwh_added", kwhAdded);
                        bill.put("total_kwh", totalKwh);
                        bill.put("price_per_kwh", unitPrice);
                        bill.put("total_cost", totalCost);
                        bill.put("day", day);
                        bill.put("minutes_on", minutesOn);
                        bill.put("tariff", tariff);
                        bill.put("timestamp", Instant.now().toString());

                        billStore.put("bill|" + userKey, bill.toString());
                        String out = bill.toString();
                        System.out.println("[BILL] key=" + userKey + " " + out);
                        context.forward(record.withValue(out));
                    } catch (Exception e) {
                        System.out.println("[BILL_ERR] " + e.getMessage());
                    }
                }
            };
        }
    }

    private static LocalDateTime parseSimulatedDateTime(JsonNode reading) {
        if (!reading.hasNonNull("timestamp")) {
            return null;
        }
        String timestamp = reading.get("timestamp").asText();
        try {
            return LocalDateTime.parse(timestamp);
        } catch (DateTimeParseException localParseError) {
            try {
                return OffsetDateTime.parse(timestamp).toLocalDateTime();
            } catch (DateTimeParseException offsetParseError) {
                return null;
            }
        }
    }

    public static class InfluxWriter {
        private final String writeUrl;
        private final String token;
        private final HttpClient httpClient;

        private InfluxWriter(String writeUrl, String token) {
            this.writeUrl = writeUrl;
            this.token = token;
            this.httpClient = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(3))
                    .build();
        }

        public static InfluxWriter fromEnv() {
            String baseUrl = System.getenv().getOrDefault("INFLUXDB_URL", "").replaceAll("/+$", "");
            String org = System.getenv().getOrDefault("INFLUXDB_ORG", "iot-org");
            String bucket = System.getenv().getOrDefault("INFLUXDB_BUCKET", "iot-bucket");
            String token = System.getenv().getOrDefault("INFLUXDB_TOKEN", "");
            if (baseUrl.isBlank() || token.isBlank()) {
                System.out.println("[INFLUX] Disabled (missing INFLUXDB_URL or INFLUXDB_TOKEN)");
                return new InfluxWriter(null, null);
            }
            String url = baseUrl + "/api/v2/write?org=" + encode(org) + "&bucket=" + encode(bucket) + "&precision=ns";
            return new InfluxWriter(url, token);
        }

        private static String encode(String s) {
            return java.net.URLEncoder.encode(s, StandardCharsets.UTF_8);
        }

        private static String escapeTag(String s) {
            if (s == null) return "unknown";
            return s.replace("\\", "\\\\")
                    .replace(" ", "\\ ")
                    .replace(",", "\\,")
                    .replace("=", "\\=");
        }

        public void writeCleanReading(String key, String cleanJson) {
            if (writeUrl == null || token == null) {
                return;
            }
            try {
                JsonNode node = MAPPER.readTree(cleanJson);
                String[] parts = key.split("/", 2);
                String user = node.hasNonNull("user") ? node.get("user").asText() : (parts.length > 0 ? parts[0] : "unknown");
                String room = node.hasNonNull("room") ? node.get("room").asText() : (parts.length > 1 ? parts[1] : "unknown");
                String eventType = node.hasNonNull("event_type") ? node.get("event_type").asText() : "temperature";

                String fieldPart;
                if ("heatpump_status".equals(eventType) && node.has("status") && node.get("status").canConvertToInt()) {
                    fieldPart = "status=" + node.get("status").asInt() + "i";
                } else if (node.has("value") && node.get("value").isNumber()) {
                    fieldPart = "value=" + node.get("value").asDouble();
                } else {
                    return;
                }

                Instant timestamp = Instant.now();
                if (node.hasNonNull("timestamp")) {
                    try {
                        timestamp = OffsetDateTime.parse(node.get("timestamp").asText()).toInstant();
                    } catch (DateTimeParseException offsetParseError) {
                        try {
                            timestamp = LocalDateTime.parse(node.get("timestamp").asText()).toInstant(ZoneOffset.UTC);
                        } catch (DateTimeParseException localParseError) {
                            timestamp = Instant.now();
                        }
                    }
                }
                long tsNanos = timestamp.getEpochSecond() * 1_000_000_000L + timestamp.getNano();

                String line = String.format(
                        "clean_readings,user=%s,room=%s,event_type=%s %s %d",
                        escapeTag(user),
                        escapeTag(room),
                        escapeTag(eventType),
                        fieldPart,
                        tsNanos
                );

                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(writeUrl))
                        .timeout(Duration.ofSeconds(3))
                        .header("Authorization", "Token " + token)
                        .header("Content-Type", "text/plain; charset=utf-8")
                        .POST(HttpRequest.BodyPublishers.ofString(line, StandardCharsets.UTF_8))
                        .build();

                HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                    System.out.println("[INFLUX_WARN] status=" + resp.statusCode() + " body=" + resp.body());
                }
            } catch (Exception e) {
                System.out.println("[INFLUX_ERR] " + e.getMessage());
            }
        }
    }

    public static class ValidationResult {
        public boolean valid;
        public String key;
        public String reason;
        public String cleanJson;
        public String day;

        public ValidationResult() {
        }

        private ValidationResult(boolean valid, String key, String reason, String cleanJson, String day) {
            this.valid = valid;
            this.key = key;
            this.reason = reason;
            this.cleanJson = cleanJson;
            this.day = day;
        }

        static ValidationResult valid(String key, String json) {
            return new ValidationResult(true, key, null, json, null);
        }

        static ValidationResult invalid(String key, String reason, String raw, String day) {
            System.out.println("[INVALID_READING] key=" + key + " reason=" + reason + " raw=" + raw);
            return new ValidationResult(false, key, reason, null, day);
        }
    }

    public static class ValidationResultSerde implements Serde<ValidationResult> {
        @Override
        public Serializer<ValidationResult> serializer() {
            return (topic, data) -> {
                if (data == null) {
                    return null;
                }
                try {
                    return MAPPER.writeValueAsBytes(data);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            };
        }

        @Override
        public Deserializer<ValidationResult> deserializer() {
            return (topic, bytes) -> {
                if (bytes == null) {
                    return null;
                }
                try {
                    return MAPPER.readValue(new String(bytes, StandardCharsets.UTF_8), ValidationResult.class);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            };
        }
    }
}