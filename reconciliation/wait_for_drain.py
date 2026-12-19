import argparse
import os
import time
from common.kafka import end_offsets
from common.store import Store


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--timeout", type=int, default=240)
    args = parser.parse_args()
    topic = os.environ["KAFKA_TOPIC"]
    targets = end_offsets(topic)
    store = Store()
    deadline = time.monotonic() + args.timeout
    try:
        while True:
            current = {r.partition_id: r.kafka_offset for r in store.execute(
                "SELECT * FROM processed_offsets WHERE topic=?", (topic,))}
            lag = {p: max(0, offset - current.get(p, -1)) for p, offset in targets.items()}
            print(f"Raw offset backlog at captured barrier: {lag}", flush=True)
            if not any(lag.values()):
                return
            if time.monotonic() >= deadline:
                raise RuntimeError("Pipeline did not reach the captured Kafka offsets; inspect streaming logs")
            time.sleep(3)
    finally:
        store.close()


if __name__ == "__main__":
    main()
