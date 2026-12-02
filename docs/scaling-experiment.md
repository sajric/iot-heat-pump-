# Kafka Streams scaling experiment

The sensors continuously publish readings, so they provide input traffic for
the lag experiment. `streams-app` and `streams-app-2` use the same application
ID and share Kafka Streams tasks and state through Kafka changelog topics.

## 1. Slow actuation and observe lag

In PowerShell, start one Streams instance with one stream thread and a 500 ms
delay at the start of each P4 actuation record:

```powershell
$env:ACTUATE_SLEEP_MS = "500"
$env:NUM_STREAM_THREADS = "1"
docker compose up -d --force-recreate streams-app
Start-Sleep -Seconds 90
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group heatpump-streams-app-v2
```

In Kafka consumer-group output, `LAG` is the number of records not yet
processed. One stream thread processes tasks from all sub-topologies assigned
to the instance. Since the delay is in P4, that thread also delays the other
tasks it runs, including cleaning, statistics, billing and alerts. If records
take longer than `max.poll.interval.ms` to process, Kafka may remove the
consumer from its group and rebalance its tasks.

**Observed results:** _(fill in after running the experiment)_

## 2. Increase the stream-thread count

With three topic partitions, three threads are the maximum useful thread count
for this single-node setup:

```powershell
$env:NUM_STREAM_THREADS = "3"
docker compose up -d --force-recreate streams-app
Start-Sleep -Seconds 90
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group heatpump-streams-app-v2
```

Threads can process assigned tasks concurrently, but a thread still cannot
parallelize a single task. More threads than available partitions do not add
useful parallelism.

**Observed results:** _(fill in after running the experiment)_

## 3. Scale out to a second application instance

Start the profiled service. It uses the same application ID, topic settings,
and environment as `streams-app`:

```powershell
docker compose --profile scaling up -d streams-app-2
docker compose ps streams-app streams-app-2
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group heatpump-streams-app-v2
```

Kafka Streams assigns the application's tasks across the two running
instances. Each task remains owned by one thread in one instance at a time.

**Observed results:** _(fill in after running the experiment)_

## 4. Stop one instance and observe takeover

Stop the original instance and check the consumer group and the remaining
instance's logs:

```powershell
docker compose stop streams-app
Start-Sleep -Seconds 30
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group heatpump-streams-app-v2
docker compose logs --tail 200 streams-app-2 | Select-String "RUNNING|restor|assigned|rebalance"
```

Kafka should reassign tasks to `streams-app-2`. Its state stores are restored
from the application's changelog topics when needed. The log output and
consumer-group lag show the takeover; record the actual observations below.

**Observed results:** _(fill in after running the experiment)_

## Return to the normal Compose setup

Stop the scaling profile and restart the normal service with the default
settings:

```powershell
docker compose --profile scaling down
Remove-Item Env:\ACTUATE_SLEEP_MS -ErrorAction SilentlyContinue
Remove-Item Env:\NUM_STREAM_THREADS -ErrorAction SilentlyContinue
docker compose up --build -d
```
