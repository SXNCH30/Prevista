
from confluent_kafka.admin import AdminClient
from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_SECURITY_PROTOCOL,
    KAFKA_SASL_MECHANISM,
    KAFKA_USERNAME,
    KAFKA_PASSWORD
)

config = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "security.protocol": KAFKA_SECURITY_PROTOCOL,
    "sasl.mechanism": KAFKA_SASL_MECHANISM,
    "sasl.username": KAFKA_USERNAME,
    "sasl.password": KAFKA_PASSWORD,
    "socket.timeout.ms": 10000
}

try:
    admin = AdminClient(config)
    metadata = admin.list_topics(timeout=10)

    print("\nPREVISTA Kafka Connection Successful!")
    print("\nAvailable Kafka Topics:")

    for topic in metadata.topics:
        print("-", topic)

except Exception as error:
    print("\nKafka Connection Failed!")
    print("Error:", error)
