# IoT Heat Pump Monitoring and Control

This university project connects five simulated temperature sensors to an MQTT
broker, Kafka, one Java 21 Kafka Streams application and InfluxDB. Python
services provide the MQTT-to-Kafka gateway, the Kafka-to-MQTT commander and
Kafka-to-InfluxDB storage. The original sensor files in `sensor_temperature/`
are kept unchanged.

Simulated time runs at 1:60: one real second is one simulated minute, and each
sensor publishes one reading per real second. A simulated day is 24 real
minutes.

## Architecture

```text
room1 room2 room3 living_room office
  |     |     |       |        |
  +-----+-----+-------+--------+----> Mosquitto (MQTT)
                                         |             ^
                              temperatures/status     | heatpump commands,
                                         v             | alerts
                                      gateway       commander
                                         |             ^
                                         v             | settings
                                    raw-readings       | +/settings
                                         |             |
                  +----------------------+-------------+
                  |       Kafka Streams application   |
                  |                                    |
                  | validate/clean -> clean-readings   |
                  | errors -> sensor-alerts            |
                  | health -> sensor-health            |
                  | dead/range/maintenance -> alerts   |
                  | settings + readings -> commands    |
                  | hourly stats -> home-statistics     |
                  | pump status -> energy-bill          |
                  | cost + comfort -> leaderboard       |
                  +----------------------+-------------+
                                         |
                 kafka-init creates topics before producers
                                         |
                   storage consumes output topics
                                         v
                                      InfluxDB
```

Docker Compose services use the `internal_net` network. There is one Mosquitto
broker and one Kafka broker. All P2-P8 stream processing is in the single
Kafka Streams application with application ID `heatpump-streams-app-v2`.

### Kafka topics

| Topic | Key | Producer | Consumer(s) | Purpose |
|---|---|---|---|---|
| `raw-readings` | `<user>/<room>` | `gateway` | `streams-app` | Normalized temperature and heat-pump status events |
| `clean-readings` | `<user>/<room>` | `streams-app` | Console and external consumers | Validated readings and status events |
| `sensor-alerts` | `<user>/<room>` | `streams-app` | `storage`, console | P2 sensor error threshold alerts |
| `user-settings` | `<user>` | `commander` | `streams-app` KTable | Latest compacted settings per home |
| `heatpump-commands` | `<user>` | `streams-app` | `commander`, `storage`, console | ON/OFF commands on state changes |
| `home-statistics` | `<user>` | `streams-app` | `storage`, console | Per-user simulated-hour statistics |
| `energy-bill` | `<user>` | `streams-app` | `storage`, console | Per-user simulated-day energy bill |
| `alerts` | `<user>/<room>` | `streams-app` | `commander`, `storage`, console | Dead sensor, unsafe range and maintenance alerts |
| `sensor-health` | `<user>/<room>` | `streams-app` | `storage`, console | Per-count sensor health report |
| `leaderboard` | `all` | `streams-app` | `storage`, console | Daily cost and comfort rankings |

`kafka-init` creates all ten project topics with three partitions by default
and replication factor one. It also sets `cleanup.policy=compact` for
`user-settings`. `gateway`, `commander`, `streams-app` and `storage` wait for
initialization before producing or consuming.

The P3-P8 processing pipelines use the in-memory validated stream before the
application writes records to `clean-readings`; they do not consume that Kafka
topic.

Raw and clean readings use `<user>/<room>` keys so each sensor's readings and
status are ordered and its state is isolated. Settings, statistics and bills
are keyed by `<user>` because they apply to the whole home. The reading stream
is re-keyed and repartitioned by user before the settings join and per-user
aggregations, so records from different rooms in one home reach the same task.
The leaderboard deliberately re-keys all users to `all`; this makes one
complete ranking possible but is a throughput bottleneck.

## Stream processing

### P2: Validation, daily errors and sensor health

`streams-app` rejects empty or malformed JSON, non-numeric and non-finite
values, sensor error value `100.0`, temperatures outside `-30..60`, and
heat-pump statuses other than `0` or `1`. Invalid records are logged and do
not stop the application. The error count key includes the sensor key and the
date from the simulated reading timestamp; if that timestamp cannot be read,
the Kafka record date is used. The existing state store name remains
`sensor-error-counts-store`.

For every invalid record that brings the count to or above `ERROR_THRESHOLD`
(default `3`), the application writes the existing
`SENSOR_ERROR_THRESHOLD_EXCEEDED` format to `sensor-alerts`, adding `day` to
the existing fields. Every count update also goes to `sensor-health` with
`status` `OK` or `NEEDS_MAINTENANCE`.

### P3-P4: Settings and hysteresis control

`user-settings` is a KTable with state store `user-settings-store`. The latest
setting for a user applies to all of that user's rooms. The default with no
setting is `{"mode":"comfort"}`. Mode ranges are comfort 20-25, eco 17-20,
and away 12-14. A numeric `min` and `max` overrides the mode range; otherwise
a numeric `target_temp` uses `[target_temp, target_temp + 1]`.

For each room, temperature below 12 turns the pump on for frost protection;
otherwise temperature below the range minimum turns it on and temperature
above the maximum turns it off. Within the range it keeps the previous state
(or stays off on the first reading). The `heatpump-last-state-store` is keyed
by `<user>/<room>`. A `heatpump-commands` record is emitted only when that
state changes. Commands include `target_temp` (the minimum), `min`, `max`,
`reason`, `mode`, `temperature` and `status`.

The commander publishes command status to `<room>/heatpump` over MQTT. The
gateway ingests those status messages as `heatpump_status` readings; this is
the feedback used by billing.

### P5: Simulated-hour home statistics

For each user's clean temperature readings, the hour window is
`yyyy-MM-ddTHH` from the simulated timestamp. The `home-stats-store` stores
count, sum, minimum and maximum by user and window. Older windows for the
same user are deleted when a later window arrives. Output remains keyed by
user and includes `window`, `count`, `sum`, `avg_temp`, `min_temp` and
`max_temp`.

### P6: Daily energy bill

The bill processor consumes `clean-readings`, using `heatpump_status` events
to maintain each room's actual pump state. Each temperature reading while a
pump is on represents one simulated minute. Defaults are 2.0 kW and
`REPORT_INTERVAL_HOURS=0.0166667`; energy is billed using the reading's
simulated hour:

| Simulated hours | Tariff | Price |
|---|---|---:|
| 00:00-08:00 | night | €0.10/kWh |
| 08:00-18:00 | day | €0.15/kWh |
| 18:00-22:00 | peak | €0.25/kWh |
| 22:00-24:00 | day | €0.15/kWh |

`energy-bill-store` retains daily totals per user and resets when the
simulated date changes. `energy-bill` includes `day`, `minutes_on`, `tariff`,
`kwh_added`, `total_kwh`, `price_per_kwh` and `total_cost`. The configured
`ENERGY_PRICE_PER_KWH` is used only when the simulated timestamp is invalid.

### P7: Alerts

The `sensor-last-seen-store` tracks every raw room message, including invalid
readings. A wall-clock check every ten seconds emits one `DEAD_SENSOR` alert
after a room is silent for more than 60 seconds. A new message clears the
dead flag. The `range-state-store` emits one `OUT_OF_SAFE_RANGE` alert when a
clean temperature crosses below 12 or above 30; another alert is allowed after
the room returns to range. P2 maintenance alerts are also forwarded to
`alerts`. The commander forwards every `alerts` record to `<user>/alerts` on
MQTT. These use `type`, `user`, `room`, `message`, optional `value` and
`timestamp`.

### P8: Daily leaderboard

Comfort is the percentage of that user's simulated-day temperature readings
within the same mode/custom range used by actuation. The leaderboard combines
the latest daily cost and comfort per user. `leaderboard` is keyed by `all`;
`by_cost` ranks ascending cost and `by_comfort` ranks descending percentage.
The wall-clock publish interval defaults to 1440 seconds and can be lowered
for tests.

## InfluxDB storage

`gateway` writes `raw_readings`; `streams-app` writes `clean_readings`.
`storage` consumes the output topics from the table above with Kafka consumer
group `storage` and `auto_offset_reset=earliest`. It writes:

| Measurement | Tags | Fields |
|---|---|---|
| `home_statistics` | `user`, `window` | `count`, `avg_temp`, `min_temp`, `max_temp` |
| `energy_bill` | `user`, `day` | `total_kwh`, `total_cost`, `minutes_on` |
| `alerts` | `type`, `user`, `room` | `message`, optional `value` |
| `sensor_health` | `user`, `room`, `status` | `error_count` |
| `heatpump_commands` | `user`, `room` | `status`, `temperature` |
| `leaderboard` | `day`, `user` | `rank_cost`, `total_cost`, `rank_comfort`, `comfort_pct` |

Malformed storage messages are logged and skipped. The service does not
duplicate raw or clean readings.

## Configuration

Values below are the Compose values or code defaults. Set Compose-overridden
variables in the environment before running `docker compose up`.

| Variable | Service | Default |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | gateway, commander, storage, streams-app | `kafka:9092` in Compose |
| `KAFKA_APPLICATION_ID` | streams-app | `heatpump-streams-app-v2` in Compose |
| `TOPIC_PARTITIONS` | kafka-init | `3` |
| `ERROR_THRESHOLD` | streams-app | `3` |
| `NUM_STREAM_THREADS` | streams-app | `1` |
| `MAX_POLL_INTERVAL_MS` | streams-app | unset; Kafka default is used |
| `ACTUATE_SLEEP_MS` | streams-app | `0` |
| `LEADERBOARD_INTERVAL_SECONDS` | streams-app | `1440` |
| `HEATPUMP_POWER_KW` | streams-app | `2.0` |
| `REPORT_INTERVAL_HOURS` | streams-app | `0.0166667` |
| `ENERGY_PRICE_PER_KWH` | streams-app | `0.18` fallback |
| `MQTT_HOST` | gateway, sensors, commander | `mosquitto` |
| `USER_ID` | gateway | `user1` |
| `INFLUXDB_URL` | gateway, streams-app, storage | `http://influxdb:8086` |
| `INFLUXDB_ORG` | gateway, streams-app, storage | `iot-org` |
| `INFLUXDB_BUCKET` | gateway, streams-app, storage | `iot-bucket` |
| `INFLUXDB_TOKEN` | gateway, streams-app, storage | `my-super-secret-iot-token` |

Topic environment overrides in `streams-app` are `KAFKA_RAW_TOPIC`,
`KAFKA_CLEAN_TOPIC`, `KAFKA_ALERT_TOPIC`, `KAFKA_UNIFIED_ALERT_TOPIC`,
`KAFKA_SENSOR_HEALTH_TOPIC`, `KAFKA_USER_SETTINGS_TOPIC`,
`KAFKA_COMMANDS_TOPIC`, `KAFKA_STATS_TOPIC`, `KAFKA_BILL_TOPIC` and
`KAFKA_LEADERBOARD_TOPIC`. The defaults match the topic names in this
document.

## Run and test with Docker Compose

Requirements: Docker Desktop with Compose v2.

```powershell
docker compose up --build -d
docker compose ps
docker compose logs -f streams-app
docker compose logs -f gateway
docker compose logs -f commander
docker compose logs -f storage
```

To stop while keeping data, run `docker compose down`. To remove Kafka and
InfluxDB data as well, run `docker compose down -v`.

### Settings over MQTT

The commander subscribes to `+/settings`, validates JSON objects and writes
them to `user-settings` using the first topic segment as key:

```powershell
docker compose exec mosquitto mosquitto_pub -h localhost -t user1/settings -m '{"mode":"comfort","min":21,"max":24}'
docker compose exec mosquitto mosquitto_pub -h localhost -t user1/settings -m '{"mode":"eco"}'
```

### Read and write Kafka records

Open a Kafka shell:

```powershell
docker compose exec kafka bash
cd /opt/kafka/bin
```

In that shell, these commands show keyed records:

```bash
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic raw-readings --property print.key=true
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic clean-readings --property print.key=true
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic heatpump-commands --property print.key=true
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alerts --property print.key=true
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic sensor-health --property print.key=true
```

To test the leaderboard with a second user, set a comfort range, then publish
a pump status and two readings. The Kafka console producer accepts `key|JSON`
when `parse.key` is enabled:

```powershell
@'
user2|{"mode":"comfort","min":21,"max":24}
'@ | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic user-settings --property parse.key=true --property 'key.separator=|'

@'
user2/room1|{"user":"user2","room":"room1","event_type":"heatpump_status","timestamp":"2026-12-02T12:00:00","status":1}
user2/room1|{"user":"user2","room":"room1","event_type":"temperature","timestamp":"2026-12-02T12:01:00","value":22}
user2/room1|{"user":"user2","room":"room1","event_type":"temperature","timestamp":"2026-12-02T12:02:00","value":26}
'@ | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic raw-readings --property parse.key=true --property 'key.separator=|'
```

Watch `heatpump-commands`, `home-statistics`, `energy-bill` and `leaderboard`.
The leaderboard's default publish interval is 1440 seconds. To test sooner,
set `$env:LEADERBOARD_INTERVAL_SECONDS = "60"` in PowerShell before starting or
recreating `streams-app`, then wait for the next wall-clock tick.

Send invalid sensor values to check daily health and maintenance reporting:

```powershell
@'
user2/room2|{"user":"user2","room":"room2","event_type":"temperature","timestamp":"2026-12-02T12:00:00","value":100}
user2/room2|{"user":"user2","room":"room2","event_type":"temperature","timestamp":"2026-12-02T12:01:00","value":100}
user2/room2|{"user":"user2","room":"room2","event_type":"temperature","timestamp":"2026-12-02T12:02:00","value":100}
'@ | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic raw-readings --property parse.key=true --property 'key.separator=|'
```

Query stored measurements:

```powershell
docker compose exec influxdb influx query --org iot-org --token my-super-secret-iot-token 'from(bucket:"iot-bucket") |> range(start:-1h) |> filter(fn:(r) => r._measurement == "home_statistics" or r._measurement == "energy_bill" or r._measurement == "alerts" or r._measurement == "sensor_health" or r._measurement == "heatpump_commands" or r._measurement == "leaderboard") |> limit(n:20)'
```

The InfluxDB UI is at http://localhost:8086 (local development user
`admin`, password `adminpassword123`).

## Scaling and Kubernetes

The scaling profile and experiment steps are in
[docs/scaling-experiment.md](docs/scaling-experiment.md). The Minikube
manifests and Windows PowerShell instructions are in [k8s/README.md](k8s/README.md).
The Kubernetes manifests are provided for local experimentation and have not
been run in Minikube.

## Repository structure

```text
.
├── docker-compose.yml
├── README.md
├── mosquitto/mosquitto.conf
├── sensor_temperature/          original sensor (unchanged)
├── gateway/                     MQTT -> Kafka and raw InfluxDB writes
├── commander/                   Kafka commands/alerts <-> MQTT settings
├── storage/                     Kafka -> InfluxDB output measurements
├── streams-app/                 Java 21 Kafka Streams application
├── docs/
│   ├── scaling-experiment.md
│   └── topology.txt
└── k8s/
    ├── stack.yaml
    └── README.md
```

## Known limitations

- Kafka is a single broker with replication factor one; it is not broker-HA.
- The leaderboard uses one global key and therefore limits ranking throughput.
- The Kubernetes manifests use `emptyDir` for Kafka and InfluxDB data and are
  not a production persistence setup.
- Minikube is not installed in the current environment, so the Kubernetes
  manifests were not deployed or tested.
- The Compose InfluxDB credentials and token are development values only.
