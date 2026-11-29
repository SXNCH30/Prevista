
import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
KAFKA_SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
KAFKA_USERNAME = os.getenv("KAFKA_USERNAME")
KAFKA_PASSWORD = os.getenv("KAFKA_PASSWORD")

VEHICLE_TOPIC = "dorara_prevista_vehicle_telemetry"
DRIVER_TOPIC = "dorara_prevista_driver_events"
ROAD_TOPIC = "dorara_prevista_road_events"
RISK_TOPIC = "dorara_prevista_risk_assessments"
ALERT_TOPIC = "dorara_prevista_alerts"
