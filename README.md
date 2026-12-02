# AtmoSync - Micro-Climate Arbitrage Analytics

This repository contains my internship project
assigned by Infotact Solutions.

Project: AtmoSync
Domain: Data Analytics
## Kafka to PostgreSQL Sensor Pipeline

### Start

Start the Kafka broker and open two VS Code terminals.

Terminal 1 — run the producer:

    python simulator\kafka_producer.py

Expected: `Sent to container-sensor-data...` messages.

Terminal 2 — run the consumer:

    python simulator\kafka_to_postgres.py

Enter the PostgreSQL password when prompted.

Expected: `Listening for sensor messages...` followed by `Saved to PostgreSQL: ...` messages.

### Verify in pgAdmin

Run this in the Query Tool:

    SELECT * FROM public.sensor_readings ORDER BY id DESC LIMIT 5;

Expected: sensor reading rows appear.

Press Ctrl+C in each terminal to stop the producer and consumer.