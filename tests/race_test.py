"""HTTP concurrency checks; each run owns a fresh server and data."""
from concurrent.futures import ThreadPoolExecutor
import threading

from client import NodeClient
from tests.support import running_node


def fire_at_once(count, work):
    start = threading.Event()

    def worker(index):
        if not start.wait(timeout=10):
            raise TimeoutError("start event was never set")
        return work(index)

    with ThreadPoolExecutor(max_workers=count) as pool:
        pending = [pool.submit(worker, i) for i in range(count)]
        start.set()
        # Futures propagate exceptions, unlike unobserved background threads.
        return [future.result(timeout=15) for future in pending]


def check_races(store=None):
    with running_node(store) as port:
        client = NodeClient("127.0.0.1", port, timeout=5)
        statuses = fire_at_once(20, lambda i: client.put("key:%d" % i,
                                                        "value:%d" % i)[0])
        assert statuses == [201] * 20, statuses
        for i in range(20):
            status, body = client.get("key:%d" % i)
            assert status == 200 and body["value"] == "value:%d" % i
        print("PASS: 20 distinct simultaneous writes; all exact values read back")
        statuses = fire_at_once(20, lambda i: client.put("shared",
                                                        "writer:%d" % i)[0])
        assert statuses.count(201) == 1 and statuses.count(200) == 19, statuses
        assert client.get("shared")[1]["value"] in {"writer:%d" % i for i in range(20)}
        print("PASS: one shared key; exactly one 201 and nineteen 200 responses")


if __name__ == "__main__":
    check_races()
    print("OVERALL: PASS")
