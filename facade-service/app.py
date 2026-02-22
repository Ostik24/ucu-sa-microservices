import sys
import os
import uuid
import time

import grpc
import requests
from flask import Flask, request, jsonify

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from proto import logging_pb2
from proto import logging_pb2_grpc

app = Flask(__name__)

MESSAGES_SERVICE_URL = "http://localhost:8082"

logging_channel = grpc.insecure_channel("localhost:50051")
logging_stub = logging_pb2_grpc.LoggingServiceStub(logging_channel)

MAX_RETRIES = 3
RETRY_DELAY_SEC = 2


def grpc_log_with_retry(msg_uuid, msg, retries=MAX_RETRIES, delay=RETRY_DELAY_SEC):
    """Send LogMessage via gRPC with retry logic."""
    for attempt in range(1, retries + 1):
        try:
            print(f"[FACADE] Attempt {attempt}/{retries} — gRPC LogMessage")
            req = logging_pb2.LogRequest(uuid=msg_uuid, msg=msg)
            resp = logging_stub.LogMessage(req, timeout=5)
            print(f"[FACADE] Success on attempt {attempt}, status='{resp.status}'")
            return resp
        except grpc.RpcError as e:
            print(f"[FACADE] Attempt {attempt} failed: {e.code()} — {e.details()}")
            if attempt < retries:
                print(f"[FACADE] Retrying in {delay}s...")
                time.sleep(delay)
            else:
                print(f"[FACADE] All {retries} attempts failed.")
                raise


@app.route("/send", methods=["POST"])
def send_message():
    data = request.get_json()
    msg = data.get("msg")

    if not msg:
        return jsonify({"error": "msg is required"}), 400

    msg_uuid = str(uuid.uuid4())
    print(f"[FACADE] Received msg='{msg}', generated UUID={msg_uuid}")

    try:
        grpc_log_with_retry(msg_uuid, msg)
    except grpc.RpcError:
        return jsonify({"error": "logging-service unavailable after retries"}), 503

    return jsonify({"status": "ok", "uuid": msg_uuid}), 200


@app.route("/fetch", methods=["GET"])
def fetch_messages():
    try:
        resp = logging_stub.GetLogs(logging_pb2.GetLogsRequest(), timeout=5)
        logged_messages = ", ".join(resp.messages)
    except grpc.RpcError as e:
        print(f"[FACADE] Error fetching logs via gRPC: {e.code()} — {e.details()}")
        logged_messages = "<logging-service unavailable>"

    try:
        msg_resp = requests.get(f"{MESSAGES_SERVICE_URL}/message", timeout=5)
        msg_data = msg_resp.json()
        static_message = msg_data.get("message", "")
    except requests.RequestException as e:
        print(f"[FACADE] Error fetching message: {e}")
        static_message = "<messages-service unavailable>"

    combined = f"Logged: [{logged_messages}] | Messages: {static_message}"
    return jsonify({"result": combined}), 200


if __name__ == "__main__":
    print("=== Facade Service starting on port 8080 ===")
    print("=== Using gRPC to communicate with logging-service on port 50051 ===")
    app.run(port=8080, debug=True)
