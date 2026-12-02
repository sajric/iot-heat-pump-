# IoT Heat Pump Monitoring and Control

Distributed systems / IoT project. Simulated room temperature sensors publish
readings over MQTT, a gateway forwards them to Kafka, and a single Kafka Streams
application cleans the data, counts sensor faults, decides when each heat pump
should be on or off, and computes per-user statistics and an energy estimate.
Raw and clean readings are stored in InfluxDB.

Simulated time runs at 1:60. One real second is one simulated minute, and each
sensor publishes one reading per real second.

## 1. Architecture and data flow

```
 living_room  office  room1  room2  room3        (sensor containers, unmodified
      |         |       |      |      |           protocol: <room>/temperature,
      +---------+-------+------+------+           <room>/heatpump)
                        |
                  MQTT  v
                +-------------+
                |  mosquitto  |  :1883
                +-------------+
                        |  subscribe +/temperature, +/heatpump
                        |  commander subscribes +/settings
                        v
                +-------------+      raw_readings (InfluxDB, P1)
                |   gateway   | ------------------------------------+
                | (ingestor.py)|                                    |
                +-------------+                                     |
                        | key = <user>/<room>                       |
                        v                                           |
                 [ raw-readings ]                                   |
                        |                                           |
                        v                                           |
   +------------------ streams-app (one topology) ------------+    |
   |  validate / clean ---> [ clean-readings ] ---> InfluxDB  |-+  |
   |        |                  (clean_readings measurement)    | |  |
   |        +-- invalid --> count per key --> [ sensor-alerts ]| |  |
   |                                                           | |  |
   |  [ user-settings ] (KTable) --+                           | |  |
   |  clean temperatures, re-keyed by user                     | |  |
   |        +-- left join --> actuate --> [ heatpump-commands ]| |  |
   |        |                                   |              | |  |
   |        |                                   +--> energy bill --> [ energy-bill ]
   |        +-- per-user running stats --------------> [ home-statistics ]
   +-----------------------------------------------------------+ |  |
                                                                 v  v
                                                              InfluxDB (influxdb)

 [kafka-init] -- creates topics before streams-app
 [heatpump-commands] --+
 [sensor-alerts] -------+--> [commander] --> MQTT rooms (heatpump / alerts)
 MQTT +/settings ---------------------> [commander] --> [user-settings]
```

The services run in one Docker Compose project on the network `internal_net`.
There is one `mosquitto` broker, used as the home broker; there is no separate
cloud broker.

### Topics

| Topic | Key | Producer | Consumer | Purpose |
|---|---|---|---|---|
| `raw-readings` | `<user>/<room>` e.g. `user1/room1` | `gateway` | `streams-app` | Normalised readings and heat-pump status events from MQTT |
| `clean-readings` | `<user>/<room>` | `streams-app` | `streams-app` (internally), console | Readings that passed validation |
| `sensor-alerts` | `<user>/<room>` | `streams-app` | `commander`, console | `SENSOR_ERROR_THRESHOLD_EXCEEDED` alerts |
| `user-settings` | `<user>` e.g. `user1` | `commander` (MQTT settings) | `streams-app` (KTable) | Compacted comfort mode and target temperature per user |
| `heatpump-commands` | `<user>` | `streams-app` | `commander`, `streams-app` (bill), console | ON/OFF commands, sent only on a state change |
| `home-statistics` | `<user>` | `streams-app` | console | Running count, mean, min, max per user |
| `energy-bill` | `<user>` | `streams-app` | console | Cumulative kWh and cost per user |

Key choice: raw and clean readings are keyed by `<user>/<room>` so all readings
of one sensor land in the same partition and stay ordered, and so fault counts
and heat-pump state are kept per room. Settings, statistics and bills are keyed
by `<user>` because they are per home. Before the join the clean readings are
re-keyed from `<user>/<room>` to `<user>` (`selectKey`), which makes Kafka
Streams create a repartition topic, so the stream and the `user-settings`
KTable are co-partitioned.

The one-shot `kafka-init` service creates the required topics before
`streams-app` starts. The `commander` bridges heat-pump commands and sensor
alerts to MQTT, and forwards MQTT settings to the compacted `user-settings`
topic.

### Message formats

`raw-readings` value, as written by the gateway:

```json
{"user": "user1", "room": "room1", "event_type": "temperature",
 "timestamp": "2026-10-29T15:33:11.123456", "value": 19.5,
 "source_topic": "room1/temperature"}
```

For `<room>/heatpump` messages the record has `"event_type": "heatpump_status"`
and `"status": 0|1` instead of `value`. The gateway discards messages that are
not valid JSON or have the wrong field types, and logs them.

The user is fixed per gateway through the `USER_ID` variable (default `user1`).

## 2. Stream processing (`HeatPumpStreamsApp.java`)

All pipelines are in one Kafka Streams application (one `application.id`, one
topology). The topology is also printed in the `streams-app` log at startup
(`=== TOPOLOGY DESCRIBE ===`).

### Validation and cleaning

Every record of `raw-readings` is parsed and checked:

- empty payload, malformed JSON, missing or non-numeric `value`: invalid
- `NaN` or infinite values: invalid
- `value == 100.0`: invalid (the sensor error value)
- value below `-30.0` or above `60.0`: invalid
- `heatpump_status` events: `status` must be `0` or `1`

Valid records are written to `clean-readings` and to InfluxDB (measurement
`clean_readings`). Invalid ones are logged and counted; a bad message does not
stop the application.

### Fault counting and alerts

Invalid records are grouped by key and counted in the state store
`sensor-error-counts-store`. Once the count of a key is at least
`ERROR_THRESHOLD` (default 3), a `SENSOR_ERROR_THRESHOLD_EXCEEDED` alert is
written to `sensor-alerts`. The count is a running total and is not reset;
the alert is emitted again for each further invalid record of that key.

```json
{"key": "user1/room1", "error_count": 3, "threshold": 3,
 "alert": "SENSOR_ERROR_THRESHOLD_EXCEEDED", "timestamp": "..."}
```

### User settings and actuation

`user-settings` is read as a KTable (state store `user-settings-store`), so the
latest setting of each user is always available. Example values:

```json
{"mode": "comfort"}
{"mode": "eco"}
{"mode": "away"}
{"mode": "comfort", "target_temp": 23}
```

Clean temperature readings are re-keyed by user and left-joined with the
settings table. If the user has no settings yet, the default is mode `comfort`
with target 21.0. The target temperature is the value of `target_temp` if
present, otherwise by mode: `eco` 18.0, `away` 12.0, anything else 21.0.

The heat pump of a room should be ON when the temperature is below the target,
otherwise OFF. For `away`, this means it only turns on below 12.0 for frost
protection. The last state of each room is kept in `heatpump-last-state-store`,
and a command is only written to
`heatpump-commands` when the desired state differs from the stored one. The
first reading of a room always produces a command, because there is no
previous state.

```json
{"user": "user1", "room": "room1", "command": "ON", "status": 1,
 "mode": "comfort", "temperature": 19.5, "target_temp": 21.0,
 "reason": "mode_target_control", "timestamp": "..."}
```

`reason` is `antifreeze_protection` when the temperature is below 12.0.

### Statistics and energy estimate

For each user, the store `home-stats-store` keeps the running `count`, `sum`,
`min_raw` and `max_raw` of all clean temperature readings of all rooms, and
every update is written to `home-statistics` with `avg_temp`, `min_temp` and
`max_temp` (rounded to 2 decimals). These statistics are over the whole run,
not over time windows.

The energy estimate reads `heatpump-commands`. Each `ON` command adds
`HEATPUMP_POWER_KW * REPORT_INTERVAL_HOURS` kWh and that times
`ENERGY_PRICE_PER_KWH` in cost to the user's total (state store
`energy-bill-store`). `OFF` commands add nothing. The result goes to
`energy-bill` with `total_kwh` and `total_cost`. This is an estimate per ON
command; it does not measure how long the pump was actually on.

## 3. Configuration

Set in `docker-compose.yml` unless noted.

| Variable | Used by | Default |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | gateway, streams-app, commander | `kafka:9092` (compose); `localhost:9092` in the Java code |
| `KAFKA_APPLICATION_ID` | streams-app | `heatpump-streams-app-v2` (compose) |
| `ERROR_THRESHOLD` | streams-app | `3` |
| `HEATPUMP_POWER_KW` | streams-app (code default, not in compose) | `2.5` |
| `ENERGY_PRICE_PER_KWH` | streams-app (code default, not in compose) | `0.18` |
| `REPORT_INTERVAL_HOURS` | streams-app (code default, not in compose) | `1.0` |
| `MQTT_HOST` | gateway, sensors, commander | `mosquitto` |
| `USER_ID` | gateway (code default) | `user1` |
| `INFLUXDB_URL` | gateway, streams-app | `http://influxdb:8086` |
| `INFLUXDB_ORG` | gateway, streams-app | `iot-org` |
| `INFLUXDB_BUCKET` | gateway, streams-app | `iot-bucket` |
| `INFLUXDB_TOKEN` | gateway, streams-app | `my-super-secret-iot-token` |

The topic names can also be overridden in `streams-app` through `KAFKA_RAW_TOPIC`,
`KAFKA_CLEAN_TOPIC`, `KAFKA_ALERT_TOPIC`, `KAFKA_USER_SETTINGS_TOPIC`,
`KAFKA_COMMANDS_TOPIC`, `KAFKA_STATS_TOPIC` and `KAFKA_BILL_TOPIC`.

The InfluxDB credentials above are for local development only.

## 4. Running and testing

Requirements: Docker with Compose v2.

### Build, start, logs, stop

```bash
docker compose up --build -d      # build images and start everything
docker compose ps                 # all services should be running / healthy
docker compose logs -f gateway    # ingested readings
docker compose logs -f streams-app
docker compose logs -f commander
docker compose down               # stop, keep Kafka and InfluxDB data
docker compose down -v            # stop and delete the volumes
```

### Topics

The one-shot `kafka-init` service creates the required topics at startup,
including compacted `user-settings`. `streams-app` waits for initialization to
complete before it starts.

Kafka advertises itself as `kafka:9092`, so the console tools must be run
inside the `kafka` container. Open a shell there (this also avoids quoting
problems with JSON on Windows):

```bash
docker compose exec kafka bash
cd /opt/kafka/bin
```

All commands below are run in that shell. Open a second shell the same way to
watch the output topics while you produce.

### Check that the pipeline is alive

```bash
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic raw-readings \
  --property print.key=true --max-messages 3
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic clean-readings \
  --property print.key=true --max-messages 3
```

Both should show `user1/<room>` keys. From the host, InfluxDB can be queried
with:

```bash
docker compose exec influxdb influx query --org iot-org --token my-super-secret-iot-token \
  'from(bucket:"iot-bucket") |> range(start:-1h) |> filter(fn:(r) => r._measurement == "raw_readings" or r._measurement == "clean_readings") |> limit(n:5)'
```

The UI is at http://localhost:8086 (user `admin`, password `adminpassword123`).

### Test 1: normal readings and ON/OFF commands

The live sensors also publish for `user1`, so the tests below use a separate
user, `user9`, to keep the results clear. Define a small helper first:

```bash
send() { echo "$1|$2" | ./kafka-console-producer.sh --bootstrap-server kafka:9092 \
  --topic $3 --property parse.key=true --property "key.separator=|"; }
r() { send "user9/$1" "{\"user\":\"user9\",\"room\":\"$1\",\"event_type\":\"temperature\",\"timestamp\":\"2026-10-29T15:00:00\",\"value\":$2}" raw-readings; }
```

```bash
r room1 19.5     # below default target 21.0 -> ON
r room1 19.8     # still ON, no new command
r room1 22.0     # above target -> OFF
```

Watch:

```bash
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic heatpump-commands \
  --property print.key=true --from-beginning
```

Expected for `user9`: one `ON` command, then one `OFF` command, nothing in between.

### Test 2: sensor faults and alerts

```bash
r room2 100
r room2 100
r room2 100
r room2 21.0     # valid, goes to clean-readings
```

```bash
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic sensor-alerts \
  --property print.key=true --from-beginning
```

With the default threshold of 3, a `SENSOR_ERROR_THRESHOLD_EXCEEDED` alert for
`user9/room2` appears on the third invalid reading. A message such as
`send user9/room2 'not json' raw-readings` is logged as `[INVALID_READING]`
(reason `malformed_json`) and the application keeps running.

### Test 3: mode and target temperature changes

Publish a setting over MQTT. The commander validates the JSON and writes it to
`user-settings` with key `user1`:

```bash
docker compose exec mosquitto mosquitto_pub -h localhost -t user1/settings -m '{"mode":"eco"}'
```

For isolated stream tests, settings can also be sent with the Kafka console
producer as below:

```bash
send user9 '{"mode":"eco"}' user-settings
sleep 2
r room3 17.5     # below eco target 18.0 -> ON
r room3 18.5     # above target -> OFF
```

```bash
send user9 '{"mode":"comfort","target_temp":23}' user-settings
sleep 2
r room3 22.0     # below the custom target 23 -> ON
```

Frost protection with `away`:

```bash
send user9 '{"mode":"away"}' user-settings
sleep 2
r room1 11.0     # below 12.0 -> ON, reason antifreeze_protection
```

Each step should show up in `heatpump-commands` with the matching `mode`,
`target_temp` and `reason`. Settings changes take effect on the next reading,
without restarting anything.

### Test 4: statistics and energy bill

```bash
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic home-statistics \
  --property print.key=true --from-beginning
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic energy-bill \
  --property print.key=true --from-beginning
```

Look for the `user9` key. `home-statistics` shows `count`, `avg_temp`,
`min_temp` and `max_temp` increasing with each reading. `energy-bill` grows by
`2.5 kWh` and `0.45` cost for each `ON` command with the defaults, and stays
the same for `OFF` commands.

## 5. Repository structure

```
.
├── docker-compose.yml            Compose services, including kafka-init
├── README.md
├── mosquitto/
│   └── mosquitto.conf
├── sensor_temperature/          temperature sensor container (one per room)
│   ├── Dockerfile
│   ├── controller.py
│   ├── timeseries_get.py
│   ├── requirements.txt
│   └── timeseries_sim/README.md
├── gateway/                     MQTT -> Kafka + InfluxDB (raw data)
│   ├── Dockerfile
│   ├── ingestor.py
│   └── requirements.txt
├── commander/                   Kafka commands/alerts <-> MQTT settings
│   ├── Dockerfile
│   ├── commander.py
│   └── requirements.txt
└── streams-app/                 Kafka Streams application (Java 21, Maven)
    ├── Dockerfile
    ├── pom.xml
    └── src/main/java/com/iot/streams/HeatPumpStreamsApp.java
```

## 6. Known limitations

- Only raw readings (gateway) and clean readings (streams-app) are written to
  InfluxDB. Statistics, bills and alerts are only in their Kafka topics.
- Fault counts and statistics are running totals, not per simulated day or per
  time window. The bill is an estimate per ON command with a single flat price.
- There is no dead-sensor alert, no out-of-range alert for 12 / 30 degrees and
  no leaderboard.
- Topics have one partition and the application runs one instance with the
  default number of stream threads. Scaling and failover were not tested, and
  the Kubernetes/minikube deployment is not included.
- Kafka Streams state directories are inside the container; after `docker
  compose down` the state is rebuilt from the changelog topics.
