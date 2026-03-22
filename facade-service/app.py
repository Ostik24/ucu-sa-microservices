import sys
import os
import uuid
import random

import grpc
import requests
from flask import Flask, request, jsonify

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from proto import logging_pb2
from proto import logging_pb2_grpc

app = Flask(__name__)

MESSAGES_SERVICE_URL = os.environ.get("MESSAGES_SERVICE_URL", "http://localhost:8082")

LOGGING_SERVICES = os.environ.get(
    "LOGGING_SERVICES", "localhost:50051,localhost:50052,localhost:50053"
).split(",")

print(f"[FACADE] Logging service instances: {LOGGING_SERVICES}")
print(f"[FACADE] Counter service URL: {MESSAGES_SERVICE_URL}")


def get_logging_stub(address):
    channel = grpc.insecure_channel(address)
    return logging_pb2_grpc.LoggingServiceStub(channel)


def grpc_call_with_failover(method, request_obj):
    """Call a gRPC method on a randomly chosen logging-service, with failover."""
    instances = list(LOGGING_SERVICES)
    random.shuffle(instances)

    for i, addr in enumerate(instances):
        try:
            stub = get_logging_stub(addr)
            print(f"[FACADE] Trying logging-service at {addr} ({i+1}/{len(instances)})")
            result = method(stub, request_obj)
            print(f"[FACADE] Success with {addr}")
            return result
        except grpc.RpcError as e:
            print(f"[FACADE] Failed with {addr}: {e.code()} — {e.details()}")
            if i == len(instances) - 1:
                raise

    raise Exception("All logging-service instances unavailable")


@app.route("/send", methods=["POST"])
def send_message():
    data = request.get_json()
    msg = data.get("msg")

    if not msg:
        return jsonify({"error": "msg is required"}), 400

    msg_uuid = str(uuid.uuid4())
    print(f"[FACADE] Received msg='{msg}', generated UUID={msg_uuid}")

    try:
        req = logging_pb2.LogRequest(uuid=msg_uuid, msg=msg)
        grpc_call_with_failover(
            lambda stub, r: stub.LogMessage(r, timeout=5),
            req,
        )
    except grpc.RpcError:
        return jsonify({"error": "logging-service unavailable after failover"}), 503

    try:
        requests.post(
            f"{MESSAGES_SERVICE_URL}/message",
            json={"uuid": msg_uuid, "msg": msg},
            timeout=5,
        )
    except requests.RequestException as e:
        print(f"[FACADE] Error sending to counter-service: {e}")

    return jsonify({"status": "ok", "uuid": msg_uuid}), 200


@app.route("/fetch", methods=["GET"])
def fetch_messages():
    try:
        req = logging_pb2.GetLogsRequest()
        resp = grpc_call_with_failover(
            lambda stub, r: stub.GetLogs(r, timeout=5),
            req,
        )
        logged_messages = ", ".join(resp.messages)
    except grpc.RpcError:
        logged_messages = "<logging-service unavailable>"

    try:
        msg_resp = requests.get(f"{MESSAGES_SERVICE_URL}/message", timeout=5)
        msg_data = msg_resp.json()
        counter_messages = ", ".join(msg_data.get("messages", []))
    except requests.RequestException as e:
        print(f"[FACADE] Error fetching from counter-service: {e}")
        counter_messages = "<counter-service unavailable>"

    combined = f"Logged: [{logged_messages}] | Counter: [{counter_messages}]"
    return jsonify({"result": combined}), 200


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    print(f"=== Facade Service starting on port {port} ===")
    app.run(host="0.0.0.0", port=port, debug=True)
