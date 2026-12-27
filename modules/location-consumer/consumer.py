"""
UdaConnect Location Consumer.

Reads location events from the Kafka topic and saves them into the
PostgreSQL/PostGIS "location" table.
"""
import json
import logging
import os
import time

import psycopg2
from confluent_kafka import Consumer

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "locations")

DB_USERNAME = os.environ["DB_USERNAME"]
DB_PASSWORD = os.environ["DB_PASSWORD"]
DB_HOST = os.environ["DB_HOST"]
DB_PORT = os.environ["DB_PORT"]
DB_NAME = os.environ["DB_NAME"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("udaconnect-location-consumer")

# Same convention as the original API: ST_Point(latitude, longitude)
INSERT_SQL = """
    INSERT INTO location (person_id, coordinate, creation_time)
    VALUES (%s, ST_Point(%s, %s), %s)
    RETURNING id;
"""


def connect_db():
    while True:
        try:
            conn = psycopg2.connect(
                dbname=DB_NAME, user=DB_USERNAME, password=DB_PASSWORD, host=DB_HOST, port=DB_PORT
            )
            logger.info("Connected to PostgreSQL at %s:%s/%s", DB_HOST, DB_PORT, DB_NAME)
            return conn
        except psycopg2.OperationalError as e:
            logger.warning("Database not ready (%s), retrying in 5s", e)
            time.sleep(5)


def save_location(conn, location: dict) -> int:
    with conn.cursor() as cur:
        cur.execute(
            INSERT_SQL,
            (
                int(location["person_id"]),
                float(location["latitude"]),
                float(location["longitude"]),
                location["creation_time"],
            ),
        )
        new_id = cur.fetchone()[0]
    conn.commit()
    return new_id


def main():
    conn = connect_db()
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_SERVER,
            "group.id": "udaconnect-location-consumer",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([KAFKA_TOPIC])
    logger.info("Listening to Kafka topic '%s' on %s", KAFKA_TOPIC, KAFKA_SERVER)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.warning("Kafka error: %s", msg.error())
                continue
            try:
                location = json.loads(msg.value().decode("utf-8"))
                new_id = save_location(conn, location)
                logger.info("Saved location id=%s: %s", new_id, location)
            except (ValueError, KeyError, TypeError) as e:
                logger.error("Skipping invalid message %r: %s", msg.value(), e)
            except psycopg2.Error as e:
                logger.error("Database error: %s", e)
                if conn.closed:
                    conn = connect_db()
                else:
                    conn.rollback()
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
