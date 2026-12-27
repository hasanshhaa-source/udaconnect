"""
Sample gRPC client that behaves like a mobile device sending one location.

Usage (inside the producer pod):
    python writer.py
Optional environment variables:
    GRPC_TARGET   address of the gRPC server (default: localhost:5005)
"""
import os

import grpc

import location_pb2
import location_pb2_grpc

target = os.getenv("GRPC_TARGET", "localhost:5005")
print(f"Sending sample location to {target} ...")

channel = grpc.insecure_channel(target)
stub = location_pb2_grpc.LocationServiceStub(channel)

location = location_pb2.LocationMessage(
    person_id=5,
    latitude="-122.290883",
    longitude="37.55363",
    creation_time="2020-08-15T10:37:06",
)

response = stub.Create(location)
print("Server accepted location:")
print(response)
