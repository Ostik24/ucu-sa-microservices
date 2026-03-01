import subprocess
import sys
import time

import hazelcast


def create_client():
    return hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.0.0.1:5703"],
        smart_routing=False,
    )


def populate_map(client, map_name="distributed-map", count=1000):
    distributed_map = client.get_map(map_name).blocking()
    print(f"\nPopulating '{map_name}' with {count} entries...")
    entries = {str(i): f"value-{i}" for i in range(count)}
    distributed_map.put_all(entries)
    size = distributed_map.size()
    print(f"Map '{map_name}' size: {size}")
    return distributed_map


def check_data(distributed_map, expected=1000):
    size = distributed_map.size()
    keys = [str(i) for i in range(expected)]
    result = distributed_map.get_all(keys)
    missing = [i for i in range(expected) if str(i) not in result or result[str(i)] is None]

    print(f"\n--- Data Check ---")
    print(f"Map size: {size}")
    print(f"Expected: {expected}")
    print(f"Missing keys: {len(missing)}")
    if missing and len(missing) <= 20:
        print(f"Missing key examples: {missing}")
    elif missing:
        print(f"Missing key examples (first 20): {missing[:20]}")
    if len(missing) == 0:
        print("NO DATA LOSS!")
    else:
        print(f"DATA LOSS: {len(missing)} entries lost ({len(missing)/expected*100:.1f}%)")
    return missing


def docker_stop(container):
    print(f"\nStopping container '{container}' (graceful)...")
    subprocess.run(["docker", "stop", container], capture_output=True)
    print(f"Container '{container}' stopped.")
    time.sleep(5)


def docker_kill(container):
    print(f"\nKilling container '{container}' (kill -9)...")
    subprocess.run(["docker", "kill", "--signal=KILL", container], capture_output=True)
    print(f"Container '{container}' killed.")


def docker_start(container):
    print(f"\nStarting container '{container}'...")
    subprocess.run(["docker", "start", container], capture_output=True)
    print(f"Container '{container}' started.")
    time.sleep(5)


def restart_all():
    print("\nRestarting all Hazelcast containers...")
    for c in ["hz1", "hz2", "hz3"]:
        subprocess.run(["docker", "start", c], capture_output=True)
    time.sleep(10)
    print("All containers restarted.")


def menu():
    print("\n" + "=" * 60)
    print("Hazelcast Distributed Map - Interactive Demo")
    print("=" * 60)
    print("1. Populate distributed-map (1000 entries, backup-count=1)")
    print("2. Populate safe-map (1000 entries, backup-count=2)")
    print("3. Check data in distributed-map")
    print("4. Check data in safe-map")
    print("5. Stop 1 node (hz3) - graceful")
    print("6. Stop 2 nodes sequentially (hz2, hz3)")
    print("7. Kill 2 nodes simultaneously (hz2, hz3) - kill -9")
    print("8. Restart all nodes")
    print("9. Show cluster members")
    print("0. Exit")
    print("=" * 60)


def main():
    client = create_client()
    dist_map = client.get_map("distributed-map").blocking()
    safe_map = client.get_map("safe-map").blocking()

    print("Connected to Hazelcast cluster!")

    while True:
        menu()
        choice = input("\nSelect option: ").strip()

        if choice == "1":
            populate_map(client, "distributed-map", 1000)
        elif choice == "2":
            populate_map(client, "safe-map", 1000)
        elif choice == "3":
            check_data(dist_map, 1000)
        elif choice == "4":
            check_data(safe_map, 1000)
        elif choice == "5":
            docker_stop("hz3")
            print("Waiting for cluster to rebalance...")
            time.sleep(5)
            print("You can now check data (options 3 or 4).")
        elif choice == "6":
            docker_stop("hz2")
            print("Waiting 20s for cluster to rebalance...")
            time.sleep(20)
            docker_stop("hz3")
            print("Waiting for cluster to rebalance...")
            time.sleep(10)
            print("You can now check data (options 3 or 4).")
        elif choice == "7":
            docker_kill("hz2")
            docker_kill("hz3")
            print("Both nodes killed simultaneously!")
            print("Waiting a moment...")
            time.sleep(5)
            print("You can now check data (options 3 or 4).")
        elif choice == "8":
            restart_all()
        elif choice == "9":
            cluster = client.cluster_service
            members = cluster.get_members()
            print(f"\nCluster has {len(members)} member(s):")
            for m in members:
                print(f"  - {m.address}")
        elif choice == "0":
            break
        else:
            print("Invalid option.")

    client.shutdown()
    print("Client disconnected.")


if __name__ == "__main__":
    main()
