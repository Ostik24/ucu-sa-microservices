import multiprocessing
import time

import hazelcast

ITERATIONS = 10_000
NUM_CLIENTS = 3
MAP_NAME = "optimistic-map"
KEY = "key"


def create_client():
    return hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.0.0.1:5703"],
        smart_routing=False,
    )


def increment_with_optimistic_lock(client_id):
    client = create_client()
    distributed_map = client.get_map(MAP_NAME).blocking()
    print(f"Client {client_id}: starting {ITERATIONS} increments (optimistic lock)...")

    for k in range(ITERATIONS):
        while True:
            old_value = distributed_map.get(KEY)
            new_value = old_value + 1
            if distributed_map.replace_if_same(KEY, old_value, new_value):
                break

    print(f"Client {client_id}: done.")
    client.shutdown()


def main():
    client = create_client()
    distributed_map = client.get_map(MAP_NAME).blocking()
    distributed_map.put(KEY, 0)
    client.shutdown()

    print(f"Starting {NUM_CLIENTS} clients, each incrementing '{KEY}' {ITERATIONS} times (OPTIMISTIC LOCK)")
    print(f"Expected final value: {NUM_CLIENTS * ITERATIONS}")
    print()

    start_time = time.time()

    processes = []
    for i in range(NUM_CLIENTS):
        p = multiprocessing.Process(target=increment_with_optimistic_lock, args=(i + 1,))
        processes.append(p)

    for p in processes:
        p.start()
    for p in processes:
        p.join()

    elapsed = time.time() - start_time

    client = create_client()
    final_value = client.get_map(MAP_NAME).blocking().get(KEY)
    client.shutdown()

    print(f"\n{'='*50}")
    print(f"OPTIMISTIC LOCK RESULTS")
    print(f"{'='*50}")
    print(f"Expected value: {NUM_CLIENTS * ITERATIONS}")
    print(f"Actual value:   {final_value}")
    print(f"Lost updates:   {NUM_CLIENTS * ITERATIONS - final_value}")
    print(f"Time elapsed:   {elapsed:.2f} seconds")
    print(f"{'='*50}")


if __name__ == "__main__":
    main()
