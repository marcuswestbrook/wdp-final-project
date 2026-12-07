"""An isolated threaded HTTP server for each test context."""
from contextlib import contextmanager
import threading

from server import make_server


@contextmanager
def running_node(store=None, delay=0, recovering=False):
    server = make_server(0, store=store, quiet=True, delay=delay, recovering=recovering)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05},
                              daemon=True)
    thread.start()
    try:
        yield server.server_port
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)
        if thread.is_alive():
            raise RuntimeError("test server did not stop")
