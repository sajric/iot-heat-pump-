import json
import logging
import os
import time

import paho.mqtt.client as mqtt
from kafka import KafkaConsumer, KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

mqtt_host = os.environ.get("MQTT_HOST", "mosquitto")
kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
settings_topic = "user-settings"


def publish_settings(client, userdata, message):
    try:
        user = message.topic.split("/", 1)[0]
        if not user:
            raise ValueError("settings topic must include a user")

        payload = message.payload.decode("utf-8")
        settings = json.loads(payload)
        if not isinstance(settings, dict):
            raise ValueError("settings payload must be a JSON object")

        future = userdata.send(settings_topic, key=user, value=payload)
        future.add_errback(
            lambda error: logging.error("Kafka settings publish failed for %s: %s", user, error)
        )
        logging.info("SETTINGS %s -> %s", message.topic, settings_topic)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as error:
        logging.warning("Discarding invalid MQTT settings on %s: %s", message.topic, error)
    except Exception as error:
        logging.error("Kafka settings publish failed for %s: %s", message.topic, error)


def on_connect(client, userdata, flags, rc):
    if rc != 0:
        logging.error("MQTT connection to %s failed with code %s", mqtt_host, rc)
        return
    logging.info("Connected to MQTT broker at %s", mqtt_host)
    client.subscribe("+/settings")


def connect_mqtt(client):
    while True:
        try:
            client.connect(mqtt_host, 1883, 60)
            return
        except OSError as error:
            logging.error("MQTT connection to %s failed: %s; retrying", mqtt_host, error)
            time.sleep(5)


def connect_kafka():
    while True:
        producer = None
        consumer = None
        try:
            producer = KafkaProducer(
                bootstrap_servers=kafka_bootstrap,
                key_serializer=lambda key: key.encode("utf-8"),
                value_serializer=lambda value: value.encode("utf-8"),
            )
            consumer = KafkaConsumer(
                "heatpump-commands",
                "alerts",
                bootstrap_servers=kafka_bootstrap,
                group_id="commander",
                auto_offset_reset="latest",
            )
            consumer.topics()
            logging.info("Connected to Kafka at %s", kafka_bootstrap)
            return producer, consumer
        except Exception as error:
            logging.error("Kafka connection to %s failed: %s; retrying", kafka_bootstrap, error)
            if consumer is not None:
                consumer.close()
            if producer is not None:
                producer.close(timeout=1)
            time.sleep(5)


def publish_command(client, message):
    command = json.loads(message.value.decode("utf-8"))
    room = command.get("room")
    status = command.get("status")
    if not isinstance(room, str) or not room.strip():
        raise ValueError("command room must be a non-empty string")
    if isinstance(status, bool) or status not in (0, 1):
        raise ValueError("command status must be 0 or 1")

    user = message.key.decode("utf-8")
    if not user or "/" in user or "/" in room or command.get("user", user) != user:
        raise ValueError("invalid command destination")
    topic = f"{user}/{room}/heatpump"
    payload = json.dumps({"status": int(status)})
    result = client.publish(topic, payload)
    if result.rc != mqtt.MQTT_ERR_SUCCESS:
        logging.error("Could not publish heat-pump command to %s", topic)
        return
    logging.info("COMMAND %s %s", topic, payload)


def publish_alert(client, message):
    if not message.key:
        raise ValueError("alert message has no Kafka key")
    user = message.key.decode("utf-8").split("/", 1)[0]
    if not user:
        raise ValueError("alert key must include a user")

    payload = message.value.decode("utf-8")
    json.loads(payload)
    topic = user + "/alerts"
    result = client.publish(topic, payload)
    if result.rc != mqtt.MQTT_ERR_SUCCESS:
        logging.error("Could not publish sensor alert to %s", topic)
        return
    logging.info("ALERT %s %s", topic, payload)


def main():
    producer, consumer = connect_kafka()

    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = publish_settings
    client.user_data_set(producer)
    connect_mqtt(client)
    client.loop_start()

    try:
        while True:
            try:
                for records in consumer.poll(timeout_ms=1000).values():
                    for message in records:
                        try:
                            if message.topic == "heatpump-commands":
                                publish_command(client, message)
                            elif message.topic == "alerts":
                                publish_alert(client, message)
                        except (
                            AttributeError,
                            json.JSONDecodeError,
                            TypeError,
                            UnicodeDecodeError,
                            ValueError,
                        ) as error:
                            logging.warning(
                                "Discarding malformed Kafka message on %s: %s",
                                message.topic,
                                error,
                            )
            except Exception as error:
                logging.error("Kafka consumer error: %s; retrying", error)
                time.sleep(5)
    finally:
        consumer.close()
        producer.close()
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
