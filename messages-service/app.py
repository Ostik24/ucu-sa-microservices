import os
import sys
import json
import socket
import threading
import time

import hazelcast
from flask import Flask, jsonify
from pymongo import MongoClient
from waitress import serve

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from proto.consul_client import wait_for_consul, get_kv, register_service, deregister_service

app = Flask(__name__)

PORT = int(os.environ.get("PORT", "8082"))
SERVICE_NAME = os.environ.get("SERVICE_NAME", "counter-service")
INSTANCE_ID = os.environ.get("INSTANCE_ID", socket.gethostname())

print(f"=== {INSTANCE_ID} starting on :{PORT} ===")

wait_for_consul()

# --- Read Mongo + MQ config from Consul KV ---
MONGO_URI = get_kv("config/mongo/uri", "mongodb://mongodb:27017")
MONGO_DB = get_kv("config/mongo/db", "counter_service")
MQ_CLUSTER = get_kv("config/mq/cluster_name", "dev")
MQ_MEMBERS = get_kv("config/mq/members", "hz1:5701,hz2:5701,hz3:5701").split(",")
QUEUE_NAME = get_kv("config/mq/queue_name", "transactions")

print(f"[{INSTANCE_ID}] Mongo: {MONGO_URI}/{MONGO_DB}")
print(f"[{INSTANCE_ID}] MQ: cluster={MQ_CLUSTER}, members={MQ_MEMBERS}, queue={QUEUE_NAME}")

mongo_client = MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB]
balances = db["balances"]
applied_txs = db["applied_transactions"]
applied_txs.create_index("transaction_id", unique=True)

hz_client = hazelcast.HazelcastClient(
    cluster_name=MQ_CLUSTER,
    cluster_members=MQ_MEMBERS,
)
tx_queue = hz_client.get_queue(QUEUE_NAME).blocking()


def apply_transaction(tx):
    tx_id = tx.get("transaction_id")
    user_id = tx.get("user_id")
    amount = tx.get("amount")

    if tx_id is None or user_id is None or amount is None:
        print(f"[{INSTANCE_ID}] Skipping malformed transaction: {tx}")
        return

    try:
        applied_txs.insert_one({"transaction_id": tx_id})
    except Exception:
        print(f"[{INSTANCE_ID}] tx={tx_id} already applied (dedup)")
        return

    balances.update_one({"_id": user_id}, {"$inc": {"balance": amount}}, upsert=True)
    updated = balances.find_one({"_id": user_id})
    print(f"[{INSTANCE_ID}] Applied tx={tx_id}: user={user_id}, amount={amount:+d}, new balance={updated['balance']}")


def consumer_loop():
    print(f"[{INSTANCE_ID}] Consumer thread started, queue='{QUEUE_NAME}'")
    while True:
        try:
            raw = tx_queue.take()
            tx = json.loads(raw) if isinstance(raw, str) else raw
            print(f"[{INSTANCE_ID}] Dequeued: {tx}")
            apply_transaction(tx)
        except Exception as e:
            print(f"[{INSTANCE_ID}] Consumer error: {e}")
            time.sleep(1)


@app.route("/balance/<user_id>", methods=["GET"])
def get_balance(user_id):
    doc = balances.find_one({"_id": user_id})
    if not doc:
        return jsonify({"user_id": user_id, "balance": None}), 200
    return jsonify({"user_id": user_id, "balance": doc["balance"]}), 200


@app.route("/balances", methods=["GET"])
def get_all_balances():
    return jsonify({doc["_id"]: doc["balance"] for doc in balances.find()}), 200


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok", "instance": INSTANCE_ID}), 200


def main():
    threading.Thread(target=consumer_loop, daemon=True).start()

    hostname = socket.gethostname()
    sid = register_service(
        SERVICE_NAME,
        port=PORT,
        tags=["http", INSTANCE_ID],
        health_url=f"http://{hostname}:{PORT}/health",
        service_id=INSTANCE_ID,
    )

    try:
        serve(app, host="0.0.0.0", port=PORT, threads=32)
    finally:
        deregister_service(sid)


if __name__ == "__main__":
    main()
