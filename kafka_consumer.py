
import json
from confluent_kafka import Consumer, Producer

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_SECURITY_PROTOCOL,
    KAFKA_SASL_MECHANISM,
    KAFKA_USERNAME,
    KAFKA_PASSWORD,
    VEHICLE_TOPIC,
    DRIVER_TOPIC,
    ROAD_TOPIC,
    RISK_TOPIC
)

from risk_engine import calculate_risk


kafka_config = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "security.protocol": KAFKA_SECURITY_PROTOCOL,
    "sasl.mechanism": KAFKA_SASL_MECHANISM,
    "sasl.username": KAFKA_USERNAME,
    "sasl.password": KAFKA_PASSWORD
}

consumer = Consumer({
    **kafka_config,
    "group.id": "dorara_prevista_risk_engine",
    "auto.offset.reset": "latest"
})

producer = Producer(kafka_config)

consumer.subscribe([
    VEHICLE_TOPIC,
    DRIVER_TOPIC,
    ROAD_TOPIC
])

# Store events separately for each vehicle
vehicle_data = {}
driver_data = {}
road_data = {}


def delivery_report(error, message):
    if error:
        print("Risk message delivery failed:", error)
    else:
        print("Risk message successfully stored in:", message.topic())


print("PREVISTA Risk Engine is listening for events...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print("Kafka error:", msg.error())
            continue

        try:
            event = json.loads(msg.value().decode("utf-8"))
            vehicle_id = event.get("vehicle_id")

            if not vehicle_id:
                print("Skipping event: vehicle_id missing")
                continue

            if msg.topic() == VEHICLE_TOPIC:
                vehicle_data.setdefault(vehicle_id, {}).update(event)

            elif msg.topic() == DRIVER_TOPIC:
                driver_data.setdefault(vehicle_id, {}).update(event)

            elif msg.topic() == ROAD_TOPIC:
                road_data.setdefault(vehicle_id, {}).update(event)

            combined_data = {
                **vehicle_data.get(vehicle_id, {}),
                **driver_data.get(vehicle_id, {}),
                **road_data.get(vehicle_id, {})
            }

            risk = calculate_risk(combined_data)

            result = {
                "vehicle_id": vehicle_id,
                **risk
            }

            print("Risk assessment:", result)

            producer.produce(
                RISK_TOPIC,
                key=vehicle_id,
                value=json.dumps(result),
                callback=delivery_report
            )

            # Wait for Kafka to confirm delivery
            remaining = producer.flush(10)

            if remaining:
                print("Warning: Some messages were not delivered.")

        except (json.JSONDecodeError, TypeError, ValueError) as error:
            print("Event processing error:", error)

except KeyboardInterrupt:
    print("\nStopping PREVISTA...")

finally:
    consumer.close()
    producer.flush(10)
    print("PREVISTA stopped.")
