import json
import os
from datetime import datetime
from pathlib import Path

import snowflake.connector
from dotenv import load_dotenv
from kafka import KafkaConsumer


load_dotenv()

required = [
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_PRIVATE_KEY_PATH",
]
missing = [name for name in required if not os.getenv(name)]
if missing:
    raise SystemExit(f"Missing .env settings: {', '.join(missing)}")

key_path = Path(os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"])
if not key_path.is_file():
    raise SystemExit(f"Private key file not found: {key_path}")

connection = snowflake.connector.connect(
    account=os.environ["SNOWFLAKE_ACCOUNT"],
    user=os.environ["SNOWFLAKE_USER"],
    role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    database=os.getenv("SNOWFLAKE_DATABASE", "ATMOSYNC_DB"),
    schema=os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
    private_key_file=str(key_path),
    autocommit=False,
)

cursor = connection.cursor()
consumer = KafkaConsumer(
    "container-sensor-data",
    bootstrap_servers="localhost:9092",
    group_id="atmosync-snowflake-consumer",
    auto_offset_reset="latest",
    enable_auto_commit=False,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

print("Listening for Kafka messages... Start the producer in another terminal.")

try:
    for message in consumer:
        data = message.value
        recorded_at = datetime.fromisoformat(
            data["timestamp"].replace("Z", "+00:00")
        ).replace(tzinfo=None).isoformat(sep=" ")

        cursor.execute(
            """
            MERGE INTO ATMOSYNC_DB.RAW.SENSOR_READINGS AS target
            USING (
                SELECT
                    %s::VARCHAR AS CONTAINER_ID,
                    TO_TIMESTAMP_NTZ(%s) AS RECORDED_AT,
                    %s::FLOAT AS TEMPERATURE_C,
                    %s::FLOAT AS HUMIDITY_PERCENT,
                    %s::FLOAT AS VIBRATION_G
            ) AS incoming
            ON target.CONTAINER_ID = incoming.CONTAINER_ID
               AND target.RECORDED_AT = incoming.RECORDED_AT
            WHEN NOT MATCHED THEN INSERT (
                CONTAINER_ID, RECORDED_AT, TEMPERATURE_C,
                HUMIDITY_PERCENT, VIBRATION_G
            ) VALUES (
                incoming.CONTAINER_ID, incoming.RECORDED_AT,
                incoming.TEMPERATURE_C, incoming.HUMIDITY_PERCENT,
                incoming.VIBRATION_G
            )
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
        consumer.commit()
        print(f"Saved to Snowflake: {data}")

except KeyboardInterrupt:
    print("\nSnowflake consumer stopped.")

finally:
    consumer.close()
    cursor.close()
    connection.close()