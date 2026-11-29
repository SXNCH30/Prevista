
import json
import threading
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from confluent_kafka import Consumer

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_SECURITY_PROTOCOL,
    KAFKA_SASL_MECHANISM,
    KAFKA_USERNAME,
    KAFKA_PASSWORD,
    RISK_TOPIC,
)

api = FastAPI(title="PREVISTA Live Risk API")

latest_risks = {}
risk_lock = threading.Lock()
kafka_status = {"connected": False, "error": None}


def kafka_background_listener():
    if not all([
        KAFKA_BOOTSTRAP_SERVERS,
        KAFKA_USERNAME,
        KAFKA_PASSWORD
    ]):
        kafka_status["error"] = "Kafka environment variables are missing."
        print(kafka_status["error"])
        return

    consumer = None

    try:
        consumer = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "security.protocol": KAFKA_SECURITY_PROTOCOL,
            "sasl.mechanism": KAFKA_SASL_MECHANISM,
            "sasl.username": KAFKA_USERNAME,
            "sasl.password": KAFKA_PASSWORD,
            "group.id": "prevista_published_website",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        })

        consumer.subscribe([RISK_TOPIC])
        kafka_status["connected"] = True
        kafka_status["error"] = None

        print(f"PREVISTA listening to {RISK_TOPIC}")

        while True:
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                print("Kafka message error:", message.error())
                continue

            try:
                event = json.loads(message.value().decode("utf-8"))
                vehicle_id = event.get("vehicle_id")

                if vehicle_id:
                    with risk_lock:
                        latest_risks[vehicle_id] = event

            except (ValueError, UnicodeDecodeError) as error:
                print("Invalid Kafka message:", error)

    except Exception as error:
        kafka_status["connected"] = False
        kafka_status["error"] = str(error)
        print("PREVISTA Kafka connection failed:", error)

    finally:
        if consumer is not None:
            consumer.close()


@api.on_event("startup")
def start_listener():
    thread = threading.Thread(
        target=kafka_background_listener,
        daemon=True
    )
    thread.start()


@api.get("/")
def serve_website():
    website_file = Path(__file__).parent / "dashboard" / "index.html"
    return FileResponse(website_file)


@api.get("/api/risks")
def get_risks():
    with risk_lock:
        return list(latest_risks.values())


@api.get("/api/health")
def health():
    with risk_lock:
        vehicle_count = len(latest_risks)

    return {
        "status": "online",
        "vehicles": vehicle_count,
        "kafka_connected": kafka_status["connected"],
        "kafka_error": kafka_status["error"],
    }
