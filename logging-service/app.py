import sys
import os
import socket
import threading
import time
from concurrent import futures

import grpc
import hazelcast
import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from proto import logging_pb2
from proto import logging_pb2_grpc

HAZELCAST_HOST = os.environ.get("HAZELCAST_HOST", "localhost")
HAZELCAST_PORT = int(os.environ.get("HAZELCAST_PORT", "5701"))
GRPC_PORT = int(os.environ.get("GRPC_PORT", "50051"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", f"logging-service-{GRPC_PORT}")
CONFIG_SERVER_URL = os.environ.get("CONFIG_SERVER_URL", "http://localhost:8090")
REGISTRY_NAME = os.environ.get("REGISTRY_NAME", "logging-service")

hz_client = hazelcast.HazelcastClient(
    cluster_name="dev",
    cluster_members=[f"{HAZELCAST_HOST}:{HAZELCAST_PORT}"],
)
messages_map = hz_client.get_map("messages").blocking()


class LoggingServiceServicer(logging_pb2_grpc.LoggingServiceServicer):

    def LogMessage(self, request, context):
        uuid = request.uuid
        msg = request.msg

        if messages_map.contains_key(uuid):
            print(f"[{SERVICE_NAME}] [DEDUP] Message with UUID={uuid} already exists, skipping.")
            return logging_pb2.LogResponse(status="duplicate, ignored")

        messages_map.put(uuid, msg)
        print(f"[{SERVICE_NAME}] [LOG] Stored message: UUID={uuid}, msg='{msg}'")
        return logging_pb2.LogResponse(status="ok")

    def GetLogs(self, request, context):
        all_messages = list(messages_map.values())
        print(f"[{SERVICE_NAME}] [LOG] Returning {len(all_messages)} messages")
        return logging_pb2.GetLogsResponse(messages=all_messages)


def register_with_config_server():
    hostname = socket.gethostname()
    address = f"{hostname}:{GRPC_PORT}"
    for attempt in range(10):
        try:
            r = requests.post(
                f"{CONFIG_SERVER_URL}/register",
                json={"service_name": REGISTRY_NAME, "address": address},
                timeout=3,
            )
            if r.status_code == 200:
                print(f"[{SERVICE_NAME}] Registered with config-server as {address}")
                return
        except requests.RequestException as e:
            print(f"[{SERVICE_NAME}] Config-server registration attempt {attempt + 1} failed: {e}")
        time.sleep(2)
    print(f"[{SERVICE_NAME}] Failed to register with config-server after retries")


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    logging_pb2_grpc.add_LoggingServiceServicer_to_server(
        LoggingServiceServicer(), server
    )
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    print(f"=== {SERVICE_NAME} (gRPC) starting on port {GRPC_PORT} ===")
    print(f"=== Connected to Hazelcast at {HAZELCAST_HOST}:{HAZELCAST_PORT} ===")
    server.start()
    threading.Thread(target=register_with_config_server, daemon=True).start()
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
