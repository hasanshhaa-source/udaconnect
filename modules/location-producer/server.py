"""
UdaConnect Location Producer.

gRPC server that receives location readings from mobile devices and publishes
them to a Kafka topic. A separate consumer service stores them in PostgreSQL.
"""
import json
import logging
import os
from concurrent import futures
from datetime import datetime

import grpc
from confluent_kafka import Producer

import location_pb2
import location_pb2_grpc

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "locations")
GRPC_PORT = os.getenv("GRPC_PORT", "5005")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("udaconnect-location-producer")

producer = Producer({"bootstrap.servers": KAFKA_SERVER})


def delivery_report(err, msg):
    if err is not None:
        logger.error("Kafka delivery failed: %s", err)
    else:
        logger.info("Queued in Kafka topic '%s': %s", msg.topic(), msg.value().decode())


def validate(request) -> str:
    """Return an error message if the request is invalid, otherwise an empty string."""
    if request.person_id <= 0:
        return "person_id must be a positive integer"
    try:
        float(request.latitude)
        float(request.longitude)
    except ValueError:
        return "latitude and longitude must be numbers"
    if request.creation_time:
        try:
            datetime.fromisoformat(request.creation_time)
        except ValueError:
            return "creation_time must be ISO 8601, e.g. 2020-08-15T10:37:06"
    return ""


class LocationServicer(location_pb2_grpc.LocationServiceServicer):
    def Create(self, request, context):
        error = validate(request)
        if error:
            logger.warning("Rejected location: %s", error)
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, error)

        location = {
            "person_id": request.person_id,
            "latitude": request.latitude,
            "longitude": request.longitude,
            "creation_time": request.creation_time or datetime.utcnow().isoformat(timespec="seconds"),
        }
        producer.produce(KAFKA_TOPIC, json.dumps(location).encode("utf-8"), callback=delivery_report)
        producer.poll(0)  # serve delivery callbacks

        return location_pb2.LocationMessage(**location)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    location_pb2_grpc.add_LocationServiceServicer_to_server(LocationServicer(), server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    server.start()
    logger.info("Location gRPC server listening on port %s, publishing to %s/%s", GRPC_PORT, KAFKA_SERVER, KAFKA_TOPIC)
    try:
        server.wait_for_termination()
    finally:
        producer.flush(5)


if __name__ == "__main__":
    serve()
