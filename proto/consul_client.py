"""Thin wrapper around python-consul for service registration, discovery and KV reads."""
import os
import random
import socket
import time
import uuid

import consul


def _client():
    host = os.environ.get("CONSUL_HOST", "consul")
    port = int(os.environ.get("CONSUL_PORT", "8500"))
    return consul.Consul(host=host, port=port)


def wait_for_consul(retries=30, delay=2):
    """Block until Consul agent is reachable."""
    c = _client()
    for i in range(retries):
        try:
            c.status.leader()
            print(f"[consul] Reachable on attempt {i + 1}")
            return c
        except Exception as e:
            print(f"[consul] Attempt {i + 1}/{retries}: {e}")
            time.sleep(delay)
    raise RuntimeError("Consul is not reachable")


def get_kv(key, default=None, retries=10, delay=1):
    """Read a single string value from Consul KV."""
    c = _client()
    for attempt in range(retries):
        try:
            _, data = c.kv.get(key)
            if data and data.get("Value") is not None:
                return data["Value"].decode("utf-8")
            return default
        except Exception as e:
            print(f"[consul] KV read '{key}' attempt {attempt + 1} failed: {e}")
            time.sleep(delay)
    return default


def register_service(service_name, port, tags=None, health_url=None, service_id=None):
    """Register an instance with Consul. Returns the service_id."""
    c = _client()
    address = os.environ.get("SERVICE_ADDRESS") or socket.gethostname()
    sid = service_id or f"{service_name}-{address}-{port}-{uuid.uuid4().hex[:6]}"

    check = None
    if health_url:
        check = consul.Check.http(health_url, interval="10s", timeout="3s", deregister="1m")

    c.agent.service.register(
        name=service_name,
        service_id=sid,
        address=address,
        port=port,
        tags=tags or [],
        check=check,
    )
    print(f"[consul] Registered {service_name} as {sid} -> {address}:{port}")
    return sid


def deregister_service(service_id):
    try:
        _client().agent.service.deregister(service_id)
        print(f"[consul] Deregistered {service_id}")
    except Exception as e:
        print(f"[consul] Deregister failed: {e}")


def discover(service_name, healthy_only=True):
    """Return list of (address, port) tuples for healthy instances."""
    c = _client()
    try:
        _, services = c.health.service(service_name, passing=healthy_only)
    except Exception as e:
        print(f"[consul] Discovery for '{service_name}' failed: {e}")
        return []

    out = []
    for entry in services:
        svc = entry.get("Service", {})
        addr = svc.get("Address") or entry.get("Node", {}).get("Address")
        port = svc.get("Port")
        if addr and port:
            out.append((addr, port))
    return out


def pick_random(service_name, healthy_only=True):
    instances = discover(service_name, healthy_only=healthy_only)
    if not instances:
        return None
    return random.choice(instances)
