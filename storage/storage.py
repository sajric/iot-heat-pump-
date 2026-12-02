import json
import logging
import os
import time
from datetime import datetime, timezone

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from kafka import KafkaConsumer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
INFLUX_URL = os.environ.get("INFLUXDB_URL", "http://influxdb:8086")
INFLUX_ORG = os.environ.get("INFLUXDB_ORG", "iot-org")
INFLUX_BUCKET = os.environ.get("INFLUXDB_BUCKET", "iot-bucket")
INFLUX_TOKEN = os.environ.get("INFLUXDB_TOKEN", "")
TOPICS = (
    "home-statistics",
    "energy-bill",
    "sensor-alerts",
    "alerts",
    "sensor-health",
    "heatpump-commands",
    "leaderboard",
)


def parse_timestamp(value):
    if not isinstance(value, str) or not value:
        return datetime.now(timezone.utc)
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if result.tzinfo is None:
            result = result.replace(tzinfo=timezone.utc)
        return result.astimezone(timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc)


def numeric(data, name, integer=False):
    value = data.get(name)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return int(value) if integer else float(value)


def add_tags(point, tags):
    for name, value in tags.items():
        point.tag(name, str(value))
    return point


def write_record(write_api, topic, key, data):
    timestamp = parse_timestamp(data.get("timestamp"))
    tags = {}
    fields = {}
    measurement = None

    if topic == "home-statistics":
        measurement = "home_statistics"
        tags = {
            "user": data.get("user") or key or "unknown",
            "window": data.get("window") or "unknown",
        }
        for field in ("count", "avg_temp", "min_temp", "max_temp"):
            value = numeric(data, field, integer=(field == "count"))
            if value is not None:
                fields[field] = value
    elif topic == "energy-bill":
        measurement = "energy_bill"
        tags = {"user": data.get("user") or key or "unknown", "day": data.get("day") or "unknown"}
        for field in ("total_kwh", "total_cost", "minutes_on"):
            value = numeric(data, field, integer=(field == "minutes_on"))
            if value is not None:
                fields[field] = value
    elif topic in ("sensor-alerts", "alerts"):
        measurement = "alerts"
        if topic == "sensor-alerts":
            key_parts = (key or "").split("/", 1)
            alert_type = "NEEDS_MAINTENANCE"
            user = key_parts[0]
            room = key_parts[1] if len(key_parts) > 1 else "unknown"
            message = data.get("alert", "Sensor error threshold exceeded")
            value = numeric(data, "error_count", integer=True)
        else:
            alert_type = data.get("type") or "unknown"
            user = data.get("user") or "unknown"
            room = data.get("room") or "unknown"
            message = data.get("message", "")
            value = numeric(data, "value")
        tags = {"type": alert_type, "user": user, "room": room}
        if isinstance(message, str):
            fields["message"] = message
        if value is not None:
            fields["value"] = value
    elif topic == "sensor-health":
        key_parts = (data.get("key") or key or "").split("/", 1)
        measurement = "sensor_health"
        tags = {
            "user": key_parts[0] or "unknown",
            "room": key_parts[1] if len(key_parts) > 1 else "unknown",
            "status": data.get("status") or "unknown",
        }
        value = numeric(data, "error_count", integer=True)
        if value is not None:
            fields["error_count"] = value
    elif topic == "heatpump-commands":
        measurement = "heatpump_commands"
        tags = {
            "user": data.get("user") or key or "unknown",
            "room": data.get("room") or "unknown",
        }
        status = numeric(data, "status", integer=True)
        temperature = numeric(data, "temperature")
        if status is not None:
            fields["status"] = status
        if temperature is not None:
            fields["temperature"] = temperature
    elif topic == "leaderboard":
        rows = {}
        for cost_row in data.get("by_cost", []):
            user = cost_row.get("user")
            if user:
                rows.setdefault(user, [{}, {}])[0] = cost_row
        for comfort_row in data.get("by_comfort", []):
            user = comfort_row.get("user")
            if user:
                rows.setdefault(user, [{}, {}])[1] = comfort_row
        for cost_row, comfort_row in rows.values():
            leaderboard_point(write_api, data, cost_row, comfort_row)
        return

    if measurement is None or not fields:
        logging.warning("No supported fields in %s message; skipping", topic)
        return

    point = add_tags(Point(measurement), tags)
    for name, value in fields.items():
        point.field(name, value)
    point.time(timestamp, WritePrecision.NS)
    write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)
    logging.info("STORED %s key=%s measurement=%s", topic, key, measurement)


def leaderboard_point(write_api, data, cost_row, comfort_row):
    user = cost_row.get("user") or comfort_row.get("user")
    if not user:
        logging.warning("Skipping leaderboard row without user")
        return
    point = Point("leaderboard").tag("day", data.get("day") or "unknown").tag("user", user)
    fields = {}
    rank_cost = numeric(cost_row, "rank", integer=True)
    total_cost = numeric(cost_row, "total_cost")
    rank_comfort = numeric(comfort_row, "rank", integer=True)
    comfort_pct = numeric(comfort_row, "comfort_pct")
    if rank_cost is not None:
        fields["rank_cost"] = rank_cost
    if total_cost is not None:
        fields["total_cost"] = total_cost
    if rank_comfort is not None:
        fields["rank_comfort"] = rank_comfort
    if comfort_pct is not None:
        fields["comfort_pct"] = comfort_pct
    if not fields:
        logging.warning("Skipping leaderboard row without ranked fields for %s", user)
        return
    for name, value in fields.items():
        point.field(name, value)
    point.time(parse_timestamp(data.get("timestamp")), WritePrecision.NS)
    write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)
    logging.info("STORED leaderboard user=%s", user)


def connect_services():
    while True:
        influx = None
        consumer = None
        try:
            influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
            influx.health()
            write_api = influx.write_api(write_options=SYNCHRONOUS)
            consumer = KafkaConsumer(
                *TOPICS,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id="storage",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )
            consumer.topics()
            logging.info("Connected to Kafka and InfluxDB")
            return influx, write_api, consumer
        except Exception as error:
            logging.error("Storage startup connection failed: %s; retrying", error)
            if consumer is not None:
                consumer.close()
            if influx is not None:
                influx.close()
            time.sleep(5)


def main():
    influx, write_api, consumer = connect_services()
    try:
        while True:
            try:
                for records in consumer.poll(timeout_ms=1000).values():
                    for message in records:
                        try:
                            key = message.key.decode("utf-8") if message.key is not None else ""
                            data = json.loads(message.value.decode("utf-8"))
                            if not isinstance(data, dict):
                                raise ValueError("message value must be a JSON object")
                            write_record(write_api, message.topic, key, data)
                        except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as error:
                            logging.warning("Skipping malformed %s message: %s", message.topic, error)
                        except Exception as error:
                            logging.error("Could not store %s message: %s", message.topic, error)
            except Exception as error:
                logging.error("Kafka consumer poll failed: %s; retrying", error)
                time.sleep(5)
    finally:
        consumer.close()
        write_api.close()
        influx.close()


if __name__ == "__main__":
    main()
