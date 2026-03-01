import multiprocessing
import time

import hazelcast

ITERATIONS = 10_000
NUM_CLIENTS = 3


def create_client():
    return hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.0.0.1:5703"],
        smart_routing=False,
    )


def increment_no_lock(map_name):
    client = create_client()
    m = client.get_map(map_name).blocking()
    for _ in range(ITERATIONS):
        value = m.get("key")
        value += 1
        m.put("key", value)
    client.shutdown()


def increment_pessimistic(map_name):
    client = create_client()
    m = client.get_map(map_name).blocking()
    for _ in range(ITERATIONS):
        m.lock("key")
        try:
            value = m.get("key")
            value += 1
            m.put("key", value)
        finally:
            m.unlock("key")
    client.shutdown()


def increment_optimistic(map_name):
    client = create_client()
    m = client.get_map(map_name).blocking()
    for _ in range(ITERATIONS):
        while True:
            old_value = m.get("key")
            new_value = old_value + 1
            if m.replace_if_same("key", old_value, new_value):
                break
    client.shutdown()


def run_test(name, func, map_name):
    client = create_client()
    m = client.get_map(map_name).blocking()
    m.put("key", 0)
    client.shutdown()

    print(f"\nRunning: {name}...")
    start = time.time()

    processes = []
    for i in range(NUM_CLIENTS):
        p = multiprocessing.Process(target=func, args=(map_name,))
        processes.append(p)

    for p in processes:
        p.start()
    for p in processes:
        p.join()

    elapsed = time.time() - start

    client = create_client()
    final_value = client.get_map(map_name).blocking().get("key")
    client.shutdown()

    print(f"  {name}: value={final_value}, time={elapsed:.2f}s")
    return final_value, elapsed


def main():
    expected = NUM_CLIENTS * ITERATIONS

    print("=" * 70)
    print(f"COMPARISON: {NUM_CLIENTS} clients x {ITERATIONS} increments = {expected} expected")
    print("=" * 70)

    results = {}

    results["No Lock"] = run_test("No Lock", increment_no_lock, "cmp-nolock")
    results["Pessimistic Lock"] = run_test("Pessimistic Lock", increment_pessimistic, "cmp-pessimistic")
    results["Optimistic Lock"] = run_test("Optimistic Lock", increment_optimistic, "cmp-optimistic")

    print(f"\n{'=' * 70}")
    print(f"{'Approach':<25} {'Final Value':>15} {'Expected':>10} {'Lost':>10} {'Time (s)':>10}")
    print(f"{'-' * 70}")
    for name, (value, elapsed) in results.items():
        lost = expected - value
        print(f"{name:<25} {value:>15} {expected:>10} {lost:>10} {elapsed:>10.2f}")
    print(f"{'=' * 70}")

    print("\nAnalysis:")
    print(f"  - No Lock: Lost {expected - results['No Lock'][0]} updates due to race conditions")
    print(f"  - Pessimistic Lock: {'Correct' if results['Pessimistic Lock'][0] == expected else 'INCORRECT'} result")
    print(f"  - Optimistic Lock: {'Correct' if results['Optimistic Lock'][0] == expected else 'INCORRECT'} result")

    pess_time = results["Pessimistic Lock"][1]
    opt_time = results["Optimistic Lock"][1]
    if pess_time < opt_time:
        print(f"  - Pessimistic locking was FASTER by {opt_time - pess_time:.2f}s")
    else:
        print(f"  - Optimistic locking was FASTER by {pess_time - opt_time:.2f}s")


if __name__ == "__main__":
    main()
