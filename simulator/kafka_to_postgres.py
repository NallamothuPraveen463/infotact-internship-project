import json
from datetime import datetime
from getpass import getpass

import psycopg2
from kafka import KafkaConsumer

password = getpass("PostgreSQL password: ")

connection = psycopg2.connect(
    host="localhost",
    port=5432,
    dbname="atmosync_db",
    user="postgres",
    password=password,
)
cursor = connection.cursor()

consumer = KafkaConsumer(
    "container-sensor-data",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="atmosync-postgres-consumer",
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

print("Listening for sensor messages... Press Ctrl+C to stop.")

try:
    for message in consumer:
        data = message.value
        recorded_at = datetime.fromisoformat(
            data["timestamp"].replace("Z", "+00:00")
        ).replace(tzinfo=None)

        cursor.execute(
            """
            INSERT INTO public.sensor_readings
                (container_id, recorded_at, temperature_c,
                 humidity_percent, vibration_g)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                data["container_id"],
                recorded_at,
                data["temperature_c"],
                data["humidity_percent"],
                data["vibration_g"],
            ),
        )
        connection.commit()
        print(f"Saved to PostgreSQL: {data}")

except KeyboardInterrupt:
    print("\nConsumer stopped.")

finally:
    consumer.close()
    cursor.close()
    connection.close()