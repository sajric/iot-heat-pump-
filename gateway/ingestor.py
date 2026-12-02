import json
import logging
import math
import os
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

mqtt_host = os.environ.get("MQTT_HOST", "mosquitto")
user_id = os.environ.get("USER_ID", "user1")
kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
raw_topic = os.environ.get("KAFKA_RAW_TOPIC", "raw-readings")

influx_url = os.environ.get("INFLUXDB_URL", "http://influxdb:8086")
influx_token = os.environ.get("INFLUXDB_TOKEN", "")
influx_org = os.environ.get("INFLUXDB_ORG", "iot-org")
influx_bucket = os.environ.get("INFLUXDB_BUCKET", "iot-bucket")

kafka_producer = KafkaProducer(
    bootstrap_servers=kafka_bootstrap,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

influx_client = None
influx_write_api = None
if influx_url and influx_token:
    influx_client = InfluxDBClient(url=influx_url, token=influx_token, org=influx_org)
    influx_write_api = influx_client.write_api(write_options=SYNCHRONOUS)


def process_message(message):
    topic_parts = message.topic.split("/")
    if len(topic_parts) < 2 or not topic_parts[-2]:
        raise ValueError("topic must contain a room and event type")

    room = "/".join(topic_parts[:-1])
    event_type = topic_parts[-1]
    payload = json.loads(message.payload.decode("utf-8"))

    if event_type == "temperature":
        timestamp = payload["timestamp"]
        value = payload["value"]
        if not isinstance(timestamp, str) or not timestamp:
            raise ValueError("temperature timestamp must be a non-empty string")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("temperature value must be numeric")
        if not math.isfinite(value):
            raise ValueError("temperature value must be finite")
        record = {
            "user": user_id,
            "room": room,
            "event_type": "temperature",
            "timestamp": timestamp,
            "value": float(value),
            "source_topic": message.topic,
        }
    elif event_type == "heatpump":
        status = payload["status"]
        if isinstance(status, bool) or status not in (0, 1, "0", "1"):
            raise ValueError("heat-pump status must be 0 (off) or 1 (on)")
        record = {
            "user": user_id,
            "room": room,
            "event_type": "heatpump_status",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "status": int(status),
            "source_topic": message.topic,
        }
    else:
        raise ValueError("unsupported event type")

    return record


def write_to_influx(record):
    if influx_write_api is None:
        return

    point = (
        Point("raw_readings")
        .tag("user", record["user"])
        .tag("room", record["room"])
        .tag("event_type", record["event_type"])
    )

    if record["event_type"] == "temperature":
        point = point.field("value", float(record["value"]))
    elif record["event_type"] == "heatpump_status":
        point = point.field("status", int(record["status"]))

    try:
        ts = datetime.fromisoformat(record["timestamp"].replace("Z", "+00:00"))
        point = point.time(ts, WritePrecision.NS)
    except Exception:
        pass

    influx_write_api.write(bucket=influx_bucket, org=influx_org, record=point)


def on_connect(client, userdata, flags, rc):
    if rc != 0:
        logging.error("MQTT connection to %s failed with code %s", mqtt_host, rc)
        return
    logging.info("Connected to MQTT broker at %s", mqtt_host)
    client.subscribe([("+/temperature", 1), ("+/heatpump", 1)])


def on_message(client, userdata, message):
    try:
        record = process_message(message)
    except (
        UnicodeDecodeError,
        json.JSONDecodeError,
        KeyError,
        TypeError,
        ValueError,
    ) as error:
        logging.error("Discarding invalid MQTT message on %s: %s", message.topic, error)
        return

    key = f"{record['user']}/{record['room']}"
    kafka_producer.send(raw_topic, key=key, value=record)

    try:
        write_to_influx(record)
    except Exception as error:
        logging.error("InfluxDB write failed for %s: %s", key, error)

    logging.info("INGESTED %s", json.dumps(record, sort_keys=True))


client = mqtt.Client()
client.on_connect = on_connect
client.on_message = on_message
client.connect_async(mqtt_host, 1883, 60)
client.loop_forever()