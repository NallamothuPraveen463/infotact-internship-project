import json
import random
import time
from datetime import datetime

from kafka import KafkaProducer

TOPIC = "container-sensor-data"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8"),
)

print(f"Connected to Kafka. Sending readings to {TOPIC}. Press Ctrl+C to stop.")

try:
    while True:
        reading = {
            "container_id": "CONTAINER_001",
            "timestamp": datetime.now().isoformat(),
            "temperature_c": round(random.uniform(4, 12), 2),
            "humidity_percent": round(random.uniform(60, 90), 2),
            "vibration_g": round(random.uniform(0, 1.5), 2),
        }

        result = producer.send(TOPIC, value=reading)
        metadata = result.get(timeout=10)

        print(
            f"Sent to {metadata.topic}, partition {metadata.partition}: "
            f"{json.dumps(reading)}"
        )
        time.sleep(5)

except KeyboardInterrupt:
    print("\nProducer stopped.")

finally:
    producer.flush()
    producer.close()