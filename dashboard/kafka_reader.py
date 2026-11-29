
import json
import os
from confluent_kafka import Consumer
from dotenv import load_dotenv

load_dotenv("../.env")

def get_kafka_consumer():
    return Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL"),
        "sasl.mechanism": os.getenv("KAFKA_SASL_MECHANISM"),
        "sasl.username": os.getenv("KAFKA_USERNAME"),
        "sasl.password": os.getenv("KAFKA_PASSWORD"),
        "group.id": "dorara_prevista_dashboard",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False
    })

def get_latest_risk():
    consumer = get_kafka_consumer()
    consumer.subscribe(["dorara_prevista_risk_assessments"])

    messages = []

    try:
        for _ in range(5):
            msg = consumer.poll(1.0)

            if msg is None or msg.error():
                continue

            event = json.loads(msg.value().decode("utf-8"))
            messages.append(event)

    finally:
        consumer.close()

    return messages
