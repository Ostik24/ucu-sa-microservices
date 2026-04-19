import os
import threading
from flask import Flask, request, jsonify

app = Flask(__name__)

registry = {}
registry_lock = threading.Lock()


@app.route("/register", methods=["POST"])
def register():
    data = request.get_json()
    service_name = data.get("service_name")
    address = data.get("address")

    if not service_name or not address:
        return jsonify({"error": "service_name and address required"}), 400

    with registry_lock:
        instances = registry.setdefault(service_name, [])
        if address not in instances:
            instances.append(address)

    print(f"[CONFIG] Registered {service_name} -> {address}")
    print(f"[CONFIG] Current registry: {registry}")
    return jsonify({"status": "ok", "instances": registry[service_name]}), 200


@app.route("/deregister", methods=["POST"])
def deregister():
    data = request.get_json()
    service_name = data.get("service_name")
    address = data.get("address")

    with registry_lock:
        if service_name in registry and address in registry[service_name]:
            registry[service_name].remove(address)

    print(f"[CONFIG] Deregistered {service_name} -> {address}")
    return jsonify({"status": "ok"}), 200


@app.route("/discover/<service_name>", methods=["GET"])
def discover(service_name):
    with registry_lock:
        instances = list(registry.get(service_name, []))
    return jsonify({"service_name": service_name, "instances": instances}), 200


@app.route("/registry", methods=["GET"])
def get_registry():
    with registry_lock:
        snapshot = {k: list(v) for k, v in registry.items()}
    return jsonify(snapshot), 200


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8090"))
    print(f"=== Config Server starting on port {port} ===")
    app.run(host="0.0.0.0", port=port, debug=False)
