import sys
import os
import socket
import threading
import time
from concurrent import futures
from http.server import BaseHTTPRequestHandler, HTTPServer

import grpc
import hazelcast

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from proto import logging_pb2
from proto import logging_pb2_grpc
from proto.consul_client import wait_for_consul, get_kv, register_service, deregister_service

GRPC_PORT = int(os.environ.get("GRPC_PORT", "50051"))
HEALTH_PORT = int(os.environ.get("HEALTH_PORT", "8000"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "logging-service")
INSTANCE_ID = os.environ.get("INSTANCE_ID", socket.gethostname())

print(f"=== {INSTANCE_ID} starting (gRPC :{GRPC_PORT}, health :{HEALTH_PORT}) ===")

wait_for_consul()

# --- Read Hazelcast config from Consul KV (no static cluster addresses in code) ---
HZ_CLUSTER = get_kv("config/hazelcast/cluster_name", "dev")
HZ_MEMBERS = get_kv("config/hazelcast/members", "hz1:5701,hz2:5701,hz3:5701").split(",")
HZ_MAP_NAME = get_kv("config/hazelcast/map_name", "messages")

print(f"[{INSTANCE_ID}] Hazelcast config from Consul KV: cluster={HZ_CLUSTER}, members={HZ_MEMBERS}, map={HZ_MAP_NAME}")

hz_client = hazelcast.HazelcastClient(
    cluster_name=HZ_CLUSTER,
    cluster_members=HZ_MEMBERS,
)
messages_map = hz_client.get_map(HZ_MAP_NAME).blocking()


class LoggingServiceServicer(logging_pb2_grpc.LoggingServiceServicer):

    def LogMessage(self, request, context):
        uuid_ = request.uuid
        msg = request.msg

        if messages_map.contains_key(uuid_):
            print(f"[{INSTANCE_ID}] [DEDUP] UUID={uuid_} already exists, skipping.")
            return logging_pb2.LogResponse(status="duplicate, ignored")

        messages_map.put(uuid_, msg)
        print(f"[{INSTANCE_ID}] [LOG] Stored: UUID={uuid_}, msg='{msg}'")
        return logging_pb2.LogResponse(status="ok")

    def GetLogs(self, request, context):
        all_messages = list(messages_map.values())
        print(f"[{INSTANCE_ID}] [LOG] Returning {len(all_messages)} messages")
        return logging_pb2.GetLogsResponse(messages=all_messages)


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args, **kwargs):
        return


def serve_health():
    HTTPServer(("0.0.0.0", HEALTH_PORT), HealthHandler).serve_forever()


def serve():
    threading.Thread(target=serve_health, daemon=True).start()

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    logging_pb2_grpc.add_LoggingServiceServicer_to_server(LoggingServiceServicer(), server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    server.start()
    print(f"=== {INSTANCE_ID} gRPC listening on :{GRPC_PORT} ===")

    hostname = socket.gethostname()
    health_url = f"http://{hostname}:{HEALTH_PORT}/health"
    sid = register_service(
        SERVICE_NAME,
        port=GRPC_PORT,
        tags=["grpc", INSTANCE_ID],
        health_url=health_url,
        service_id=INSTANCE_ID,
    )

    try:
        server.wait_for_termination()
    finally:
        deregister_service(sid)


if __name__ == "__main__":
    serve()
