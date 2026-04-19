import os
import json
import socket
import threading
import time

import hazelcast
import requests
from flask import Flask, jsonify
from pymongo import MongoClient

app = Flask(__name__)

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.environ.get("MONGO_DB", "counter_service")
HAZELCAST_HOST = os.environ.get("HAZELCAST_HOST", "localhost")
HAZELCAST_PORT = int(os.environ.get("HAZELCAST_PORT", "5701"))
QUEUE_NAME = os.environ.get("QUEUE_NAME", "transactions")
CONFIG_SERVER_URL = os.environ.get("CONFIG_SERVER_URL", "http://localhost:8090")
SERVICE_NAME = os.environ.get("SERVICE_NAME", "counter-service")
PORT = int(os.environ.get("PORT", "8082"))

mongo_client = MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB]
balances = db["balances"]
applied_txs = db["applied_transactions"]
applied_txs.create_index("transaction_id", unique=True)

hz_client = hazelcast.HazelcastClient(
    cluster_name="dev",
    cluster_members=[f"{HAZELCAST_HOST}:{HAZELCAST_PORT}"],
)
tx_queue = hz_client.get_queue(QUEUE_NAME).blocking()


def apply_transaction(tx):
    tx_id = tx.get("transaction_id")
    user_id = tx.get("user_id")
    amount = tx.get("amount")

    if tx_id is None or user_id is None or amount is None:
        print(f"[COUNTER] Skipping malformed transaction: {tx}")
        return

    try:
        applied_txs.insert_one({"transaction_id": tx_id})
    except Exception:
        print(f"[COUNTER] Transaction {tx_id} already applied, skipping (dedup)")
        return

    balances.update_one(
        {"_id": user_id},
        {"$inc": {"balance": amount}},
        upsert=True,
    )
    updated = balances.find_one({"_id": user_id})
    print(
        f"[COUNTER] Applied tx={tx_id}: user={user_id}, amount={amount:+d}, "
        f"new balance={updated['balance']}"
    )


def consumer_loop():
    print(f"[COUNTER] Consumer thread started, reading from queue '{QUEUE_NAME}'")
    while True:
        try:
            raw = tx_queue.take()
            tx = json.loads(raw) if isinstance(raw, str) else raw
            print(f"[COUNTER] Dequeued transaction: {tx}")
            apply_transaction(tx)
        except Exception as e:
            print(f"[COUNTER] Consumer error: {e}")
            time.sleep(1)


@app.route("/balance/<user_id>", methods=["GET"])
def get_balance(user_id):
    doc = balances.find_one({"_id": user_id})
    if not doc:
        return jsonify({"user_id": user_id, "balance": None}), 200
    return jsonify({"user_id": user_id, "balance": doc["balance"]}), 200


@app.route("/balances", methods=["GET"])
def get_all_balances():
    all_balances = {doc["_id"]: doc["balance"] for doc in balances.find()}
    return jsonify(all_balances), 200


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok"}), 200


def register_with_config_server():
    hostname = socket.gethostname()
    address = f"http://{hostname}:{PORT}"
    for attempt in range(10):
        try:
            r = requests.post(
                f"{CONFIG_SERVER_URL}/register",
                json={"service_name": SERVICE_NAME, "address": address},
                timeout=3,
            )
            if r.status_code == 200:
                print(f"[COUNTER] Registered with config-server as {address}")
                return
        except requests.RequestException as e:
            print(f"[COUNTER] Config-server registration attempt {attempt + 1} failed: {e}")
        time.sleep(2)
    print("[COUNTER] Failed to register with config-server after retries")


if __name__ == "__main__":
    threading.Thread(target=consumer_loop, daemon=True).start()
    threading.Thread(target=register_with_config_server, daemon=True).start()
    print(f"=== Counter Service starting on port {PORT} ===")
    print(f"=== Connected to MongoDB at {MONGO_URI} ===")
    print(f"=== Connected to Hazelcast at {HAZELCAST_HOST}:{HAZELCAST_PORT} ===")
    app.run(host="0.0.0.0", port=PORT, debug=False)
