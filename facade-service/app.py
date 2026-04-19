import sys
import os
import json
import uuid
import random
import time

import grpc
import hazelcast
import requests
from flask import Flask, request, jsonify

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from proto import logging_pb2
from proto import logging_pb2_grpc

app = Flask(__name__)

CONFIG_SERVER_URL = os.environ.get("CONFIG_SERVER_URL", "http://localhost:8090")
HAZELCAST_HOST = os.environ.get("HAZELCAST_HOST", "localhost")
HAZELCAST_PORT = int(os.environ.get("HAZELCAST_PORT", "5701"))
QUEUE_NAME = os.environ.get("QUEUE_NAME", "transactions")
PORT = int(os.environ.get("PORT", "8080"))

print(f"[FACADE] Config-server URL: {CONFIG_SERVER_URL}")
print(f"[FACADE] Hazelcast: {HAZELCAST_HOST}:{HAZELCAST_PORT}")

hz_client = hazelcast.HazelcastClient(
    cluster_name="dev",
    cluster_members=[f"{HAZELCAST_HOST}:{HAZELCAST_PORT}"],
)
tx_queue = hz_client.get_queue(QUEUE_NAME).blocking()


def discover(service_name):
    try:
        r = requests.get(f"{CONFIG_SERVER_URL}/discover/{service_name}", timeout=3)
        r.raise_for_status()
        return r.json().get("instances", [])
    except requests.RequestException as e:
        print(f"[FACADE] Discovery failed for {service_name}: {e}")
        return []


def get_logging_stub(address):
    channel = grpc.insecure_channel(address)
    return logging_pb2_grpc.LoggingServiceStub(channel)


def grpc_call_with_failover(method, request_obj):
    instances = discover("logging-service")
    if not instances:
        raise RuntimeError("No logging-service instances registered")

    random.shuffle(instances)
    last_err = None
    for i, addr in enumerate(instances):
        try:
            stub = get_logging_stub(addr)
            print(f"[FACADE] Trying logging-service at {addr} ({i+1}/{len(instances)})")
            result = method(stub, request_obj)
            print(f"[FACADE] Success with {addr}")
            return result
        except grpc.RpcError as e:
            last_err = e
            print(f"[FACADE] Failed with {addr}: {e.code()} — {e.details()}")
    raise last_err if last_err else RuntimeError("All logging-service instances unavailable")


def pick_counter_instance():
    instances = discover("counter-service")
    if not instances:
        return None
    return random.choice(instances)


@app.route("/send", methods=["POST"])
def send_message():
    data = request.get_json() or {}
    user_id = data.get("user_id")
    amount = data.get("amount")
    msg = data.get("msg")

    if user_id is None or amount is None:
        return jsonify({"error": "user_id and amount are required"}), 400

    try:
        amount = int(amount)
    except (TypeError, ValueError):
        return jsonify({"error": "amount must be an integer"}), 400

    tx_id = str(uuid.uuid4())
    if msg is None:
        msg = f"{user_id}:{amount:+d}"

    log_payload = json.dumps({"transaction_id": tx_id, "user_id": user_id, "amount": amount, "msg": msg})

    print(f"[FACADE] Received tx: user={user_id}, amount={amount:+d}, tx_id={tx_id}")

    try:
        log_req = logging_pb2.LogRequest(uuid=tx_id, msg=log_payload)
        grpc_call_with_failover(lambda stub, r: stub.LogMessage(r, timeout=5), log_req)
    except Exception as e:
        return jsonify({"error": f"logging-service unavailable: {e}"}), 503

    try:
        tx_json = json.dumps({"transaction_id": tx_id, "user_id": user_id, "amount": amount})
        tx_queue.put(tx_json)
        print(f"[FACADE] Enqueued transaction {tx_id} to queue '{QUEUE_NAME}'")
    except Exception as e:
        print(f"[FACADE] Failed to enqueue to MQ: {e}")
        return jsonify({"error": f"message queue unavailable: {e}"}), 503

    return jsonify({"status": "ok", "transaction_id": tx_id}), 200


@app.route("/fetch", methods=["GET"])
def fetch():
    try:
        resp = grpc_call_with_failover(
            lambda stub, r: stub.GetLogs(r, timeout=5),
            logging_pb2.GetLogsRequest(),
        )
        logged = list(resp.messages)
    except Exception as e:
        print(f"[FACADE] Logs fetch failed: {e}")
        logged = None

    counter_addr = pick_counter_instance()
    balances = None
    if counter_addr:
        try:
            r = requests.get(f"{counter_addr}/balances", timeout=5)
            r.raise_for_status()
            balances = r.json()
        except requests.RequestException as e:
            print(f"[FACADE] Counter fetch failed: {e}")
            balances = None

    return jsonify({"transactions": logged, "balances": balances}), 200


@app.route("/balance/<user_id>", methods=["GET"])
def fetch_balance(user_id):
    counter_addr = pick_counter_instance()
    if not counter_addr:
        return jsonify({"user_id": user_id, "balance": None,
                        "error": "no counter-service registered"}), 200
    try:
        r = requests.get(f"{counter_addr}/balance/{user_id}", timeout=5)
        r.raise_for_status()
        return jsonify(r.json()), 200
    except requests.RequestException as e:
        return jsonify({"user_id": user_id, "balance": None, "error": str(e)}), 200


@app.route("/registry", methods=["GET"])
def show_registry():
    try:
        r = requests.get(f"{CONFIG_SERVER_URL}/registry", timeout=3)
        return jsonify(r.json()), 200
    except requests.RequestException as e:
        return jsonify({"error": str(e)}), 503


if __name__ == "__main__":
    print(f"=== Facade Service starting on port {PORT} ===")
    app.run(host="0.0.0.0", port=PORT, debug=False)
