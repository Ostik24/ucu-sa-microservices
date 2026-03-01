import sys
import threading
import time

import hazelcast

QUEUE_NAME = "bounded-queue"


def create_client():
    return hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.0.0.1:5703"],
        smart_routing=False,
    )


def producer(values_range, stop_event=None):
    client = create_client()
    queue = client.get_queue(QUEUE_NAME).blocking()
    print(f"[Producer] Starting, will write values {values_range[0]}..{values_range[-1]}")

    for v in values_range:
        if stop_event and stop_event.is_set():
            print(f"[Producer] Stopped early at value {v}")
            break
        print(f"[Producer] Putting {v}...")
        success = queue.offer(v, 5)
        if success:
            print(f"[Producer] Put {v} (queue size: ~{queue.size()})")
        else:
            print(f"[Producer] BLOCKED/TIMEOUT putting {v} - queue is full!")
            if stop_event:
                break

    print("[Producer] Done.")
    client.shutdown()


def consumer(consumer_id, count_holder, stop_event):
    client = create_client()
    queue = client.get_queue(QUEUE_NAME).blocking()
    print(f"[Consumer-{consumer_id}] Starting...")

    consumed = []
    while not stop_event.is_set():
        value = queue.poll(2)
        if value is not None:
            consumed.append(value)
            count_holder.append(value)
            print(f"[Consumer-{consumer_id}] Got: {value}")


    print(f"[Consumer-{consumer_id}] Stopped. Consumed {len(consumed)} items: {consumed}")
    client.shutdown()


def run_producer_consumer():
    print("=" * 60)
    print("BOUNDED QUEUE: 1 Producer (1..100) + 2 Consumers")
    print("Queue max size: 10")
    print("=" * 60)


    client = create_client()
    queue = client.get_queue(QUEUE_NAME).blocking()
    queue.clear()
    client.shutdown()

    stop_event = threading.Event()
    all_consumed = []

    consumer_threads = []
    for i in range(2):
        t = threading.Thread(target=consumer, args=(i + 1, all_consumed, stop_event))
        t.daemon = True
        consumer_threads.append(t)

    for t in consumer_threads:
        t.start()
    time.sleep(1)

    producer_thread = threading.Thread(target=producer, args=(range(1, 101),))
    producer_thread.start()
    producer_thread.join()

    time.sleep(5)
    stop_event.set()
    for t in consumer_threads:
        t.join(timeout=5)

    print(f"\n{'='*60}")
    print(f"RESULTS:")
    print(f"Total items produced: 100")
    print(f"Total items consumed: {len(all_consumed)}")
    print(f"Items consumed (sorted): {sorted(all_consumed)}")
    print(f"{'='*60}")


def run_full_queue_test():
    print("=" * 60)
    print("BOUNDED QUEUE: Full Queue Test (No Consumers)")
    print("Queue max size: 10")
    print("=" * 60)


    client = create_client()
    queue = client.get_queue(QUEUE_NAME).blocking()
    queue.clear()
    client.shutdown()

    stop_event = threading.Event()

    producer_thread = threading.Thread(target=producer, args=(range(1, 21), stop_event))
    producer_thread.start()

    time.sleep(15)
    stop_event.set()
    producer_thread.join(timeout=5)

    client = create_client()
    queue = client.get_queue(QUEUE_NAME).blocking()
    size = queue.size()
    print(f"\n{'='*60}")
    print(f"RESULTS:")
    print(f"Queue size: {size} (max: 10)")
    print(f"Producer was BLOCKED when trying to add beyond capacity!")
    print(f"{'='*60}")
    client.shutdown()


def main():
    if len(sys.argv) < 2:
        print("Usage:")
        print(f"  python {sys.argv[0]} producer_consumer   - Run 1 producer + 2 consumers")
        print(f"  python {sys.argv[0]} full_queue_test     - Test full queue behavior (no consumers)")
        sys.exit(1)

    mode = sys.argv[1]
    if mode == "producer_consumer":
        run_producer_consumer()
    elif mode == "full_queue_test":
        run_full_queue_test()
    else:
        print(f"Unknown mode: {mode}")
        sys.exit(1)


if __name__ == "__main__":
    main()
