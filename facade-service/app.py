import sys
import os
import json
import uuid
import random
import socket
import time
import threading

import grpc
import hazelcast
import requests
from flask import Flask, request, jsonify
from waitress import serve

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from proto import logging_pb2
from proto import logging_pb2_grpc
from proto.consul_client import wait_for_consul, get_kv, register_service, deregister_service, discover

app = Flask(__name__)

PORT = int(os.environ.get("PORT", "8080"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "facade-service")
INSTANCE_ID = os.environ.get("INSTANCE_ID", socket.gethostname())

print(f"=== {INSTANCE_ID} starting on :{PORT} ===")

wait_for_consul()

# --- MQ config from Consul KV (no static cluster addresses in code) ---
MQ_CLUSTER = get_kv("config/mq/cluster_name", "dev")
MQ_MEMBERS = get_kv("config/mq/members", "hz1:5701,hz2:5701,hz3:5701").split(",")
QUEUE_NAME = get_kv("config/mq/queue_name", "transactions")

print(f"[{INSTANCE_ID}] MQ from Consul KV: cluster={MQ_CLUSTER}, members={MQ_MEMBERS}, queue={QUEUE_NAME}")

hz_client = hazelcast.HazelcastClient(
    cluster_name=MQ_CLUSTER,
    cluster_members=MQ_MEMBERS,
)
tx_queue = hz_client.get_queue(QUEUE_NAME).blocking()

# --- Per-service timing accumulators (for performance testing) ---
timing_lock = threading.Lock()
timings = {
    "logging_service_total_ms": 0.0,
    "logging_service_calls": 0,
    "counter_service_total_ms": 0.0,
    "counter_service_calls": 0,
    "mq_total_ms": 0.0,
    "mq_calls": 0,
}


def record(metric, ms):
    with timing_lock:
        timings[f"{metric}_total_ms"] += ms
        timings[f"{metric}_calls"] += 1


def get_logging_stub(addr_tuple):
    address = f"{addr_tuple[0]}:{addr_tuple[1]}"
    channel = grpc.insecure_channel(address)
    return address, logging_pb2_grpc.LoggingServiceStub(channel)


def grpc_call_with_failover(method, request_obj):
    instances = discover("logging-service")
    if not instances:
        raise RuntimeError("No logging-service instances in Consul")

    random.shuffle(instances)
    last_err = None
    for i, inst in enumerate(instances):
        try:
            address, stub = get_logging_stub(inst)
            print(f"[{INSTANCE_ID}] -> logging-service @ {address} ({i + 1}/{len(instances)})")
            t0 = time.time()
            result = method(stub, request_obj)
            record("logging_service", (time.time() - t0) * 1000.0)
            print(f"[{INSTANCE_ID}] OK from {address}")
            return result
        except grpc.RpcError as e:
            last_err = e
            print(f"[{INSTANCE_ID}] FAIL @ {inst}: {e.code()} - {e.details()}")
    raise last_err if last_err else RuntimeError("All logging-service instances unavailable")


def pick_counter():
    instances = discover("counter-service")
    if not instances:
        return None
    addr, port = random.choice(instances)
    return f"http://{addr}:{port}"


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

    try:
        log_req = logging_pb2.LogRequest(uuid=tx_id, msg=log_payload)
        grpc_call_with_failover(lambda stub, r: stub.LogMessage(r, timeout=5), log_req)
    except Exception as e:
        return jsonify({"error": f"logging-service unavailable: {e}"}), 503

    try:
        tx_json = json.dumps({"transaction_id": tx_id, "user_id": user_id, "amount": amount})
        t0 = time.time()
        tx_queue.put(tx_json)
        record("mq", (time.time() - t0) * 1000.0)
        print(f"[{INSTANCE_ID}] Enqueued tx={tx_id} to '{QUEUE_NAME}'")
    except Exception as e:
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
        print(f"[{INSTANCE_ID}] logs fetch failed: {e}")
        logged = None

    counter_url = pick_counter()
    balances = None
    if counter_url:
        try:
            t0 = time.time()
            r = requests.get(f"{counter_url}/balances", timeout=5)
            r.raise_for_status()
            record("counter_service", (time.time() - t0) * 1000.0)
            balances = r.json()
        except requests.RequestException as e:
            print(f"[{INSTANCE_ID}] counter fetch failed: {e}")
            balances = None

    return jsonify({"transactions": logged, "balances": balances}), 200


@app.route("/balance/<user_id>", methods=["GET"])
def fetch_balance(user_id):
    counter_url = pick_counter()
    if not counter_url:
        return jsonify({"user_id": user_id, "balance": None,
                        "error": "no counter-service in Consul"}), 200
    try:
        t0 = time.time()
        r = requests.get(f"{counter_url}/balance/{user_id}", timeout=5)
        r.raise_for_status()
        record("counter_service", (time.time() - t0) * 1000.0)
        return jsonify(r.json()), 200
    except requests.RequestException as e:
        return jsonify({"user_id": user_id, "balance": None, "error": str(e)}), 200


@app.route("/discovery", methods=["GET"])
def show_discovery():
    return jsonify({
        "logging-service": [f"{a}:{p}" for a, p in discover("logging-service")],
        "counter-service": [f"{a}:{p}" for a, p in discover("counter-service")],
        "facade-service": [f"{a}:{p}" for a, p in discover("facade-service")],
    }), 200


@app.route("/timings", methods=["GET"])
def get_timings():
    with timing_lock:
        snap = dict(timings)
    return jsonify(snap), 200


@app.route("/timings/reset", methods=["POST"])
def reset_timings():
    with timing_lock:
        for k in timings:
            timings[k] = 0 if "calls" in k else 0.0
    return jsonify({"status": "reset"}), 200


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok", "instance": INSTANCE_ID}), 200


def main():
    hostname = socket.gethostname()
    sid = register_service(
        SERVICE_NAME,
        port=PORT,
        tags=["http", INSTANCE_ID],
        health_url=f"http://{hostname}:{PORT}/health",
        service_id=INSTANCE_ID,
    )
    try:
        serve(app, host="0.0.0.0", port=PORT, threads=64)
    finally:
        deregister_service(sid)


if __name__ == "__main__":
    main()
