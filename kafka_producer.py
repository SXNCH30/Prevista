
import json
from confluent_kafka import Producer

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_SECURITY_PROTOCOL,
    KAFKA_SASL_MECHANISM,
    KAFKA_USERNAME,
    KAFKA_PASSWORD,
    VEHICLE_TOPIC,
    DRIVER_TOPIC,
    ROAD_TOPIC
)

# Kafka connection
producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "security.protocol": KAFKA_SECURITY_PROTOCOL,
    "sasl.mechanism": KAFKA_SASL_MECHANISM,
    "sasl.username": KAFKA_USERNAME,
    "sasl.password": KAFKA_PASSWORD
})

# Multiple vehicle scenarios
vehicles = [
    {
        "vehicle_id": "vehicle_001",
        "speed": 105,
        "acceleration": 4,
        "harsh_braking": True,
        "drowsiness": True,
        "phone_usage": True,
        "distraction": True,
        "pedestrian_detected": True
    },
    {
        "vehicle_id": "vehicle_002",
        "speed": 90,
        "acceleration": 2,
        "harsh_braking": True,
        "drowsiness": False,
        "phone_usage": True,
        "distraction": False,
        "pedestrian_detected": False
    },
    {
        "vehicle_id": "vehicle_003",
        "speed": 65,
        "acceleration": 4,
        "harsh_braking": False,
        "drowsiness": False,
        "phone_usage": False,
        "distraction": True,
        "pedestrian_detected": True
    },
    {
        "vehicle_id": "vehicle_004",
        "speed": 45,
        "acceleration": 1,
        "harsh_braking": False,
        "drowsiness": False,
        "phone_usage": False,
        "distraction": False,
        "pedestrian_detected": False
    }
]

# Send all three event types for every vehicle
for vehicle in vehicles:

    vehicle_id = vehicle["vehicle_id"]

    events = [
        (
            VEHICLE_TOPIC,
            {
                "vehicle_id": vehicle_id,
                "speed": vehicle["speed"],
                "acceleration": vehicle["acceleration"],
                "harsh_braking": vehicle["harsh_braking"]
            }
        ),
        (
            DRIVER_TOPIC,
            {
                "vehicle_id": vehicle_id,
                "drowsiness": vehicle["drowsiness"],
                "phone_usage": vehicle["phone_usage"],
                "distraction": vehicle["distraction"]
            }
        ),
        (
            ROAD_TOPIC,
            {
                "vehicle_id": vehicle_id,
                "pedestrian_detected": vehicle["pedestrian_detected"]
            }
        )
    ]

    for topic, event in events:

        producer.produce(
            topic,
            key=vehicle_id,
            value=json.dumps(event),
            callback=lambda error, message: print(
                f"Delivery failed: {error}" if error
                else f"Sent {message.key().decode()} to {message.topic()}"
            )
        )

        producer.poll(0)

producer.flush()

print("\nPREVISTA: All vehicle events sent successfully!")
