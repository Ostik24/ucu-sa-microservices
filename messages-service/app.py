import os
from flask import Flask, request, jsonify
from pymongo import MongoClient

app = Flask(__name__)

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.environ.get("MONGO_DB", "counter_service")

mongo_client = MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB]
messages_collection = db["messages"]


@app.route("/message", methods=["POST"])
def post_message():
    data = request.get_json()
    msg = data.get("msg", "")
    msg_uuid = data.get("uuid", "")

    if not msg:
        return jsonify({"error": "msg is required"}), 400

    messages_collection.insert_one({"uuid": msg_uuid, "msg": msg})
    print(f"[COUNTER] Stored message: UUID={msg_uuid}, msg='{msg}'")
    return jsonify({"status": "ok"}), 200


@app.route("/message", methods=["GET"])
def get_messages():
    all_msgs = list(messages_collection.find({}, {"_id": 0, "msg": 1}))
    messages = [m["msg"] for m in all_msgs]
    print(f"[COUNTER] Returning {len(messages)} messages")
    return jsonify({"messages": messages}), 200


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8082"))
    print(f"=== Counter Service (messages-service) starting on port {port} ===")
    print(f"=== Connected to MongoDB at {MONGO_URI} ===")
    app.run(host="0.0.0.0", port=port, debug=True)
