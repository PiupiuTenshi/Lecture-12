import argparse
import time
from threading import Thread

from client import Client
from server import MetadataServer

PATH = "/course/note.txt"


def run_demo(address):
    c1, c2, c3 = (Client(name, address) for name in ("C1", "C2", "C3"))
    print("=== LOOKUP, writes flushed on close, and TTL ===")
    c1.rpc("CREATE", PATH)
    handle = c1.open(PATH)
    c1.write(handle, b"alpha-beta")
    c1.close(handle)
    reader = c2.open(PATH)
    print(f"C2 first read: {c2.read(reader)!r}")
    time.sleep(c2.ttl + 0.02)
    print(f"C2 after TTL: {c2.read(reader)!r}")
    c2.close(reader)

    print("\n=== Reopen revalidates mtime after another client closes ===")
    writer = c3.open(PATH)
    c3.write(writer, b"gamma-delta")
    c3.close(writer)
    reader = c2.open(PATH)
    print(f"C2 after reopen: {c2.read(reader)!r}")
    c2.close(reader)

    print("\n=== DataNode failure and 2x chunk repair ===")
    c1.rpc("LAYOUT", handle)
    c1.rpc("CRASH", "D1")
    c1.rpc("LAYOUT", handle)
    reader = c1.open(PATH)
    print(f"C1 read with D1 down: {c1.read(reader)!r}")
    c1.close(reader)
    c1.rpc("REPAIR", handle)
    c1.rpc("LAYOUT", handle)


def main():
    parser = argparse.ArgumentParser(description="Run the three-client VFS socket demo.")
    parser.add_argument("--port", type=int, help="Use a separately running server on this port")
    args = parser.parse_args()
    if args.port is not None:
        run_demo(("127.0.0.1", args.port))
        return

    with MetadataServer(("127.0.0.1", 0)) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            run_demo(server.server_address)
        finally:
            server.shutdown()
            worker.join()


if __name__ == "__main__":
    main()
