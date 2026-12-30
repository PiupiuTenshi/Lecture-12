import json
import time
from base64 import b64decode, b64encode
from dataclasses import dataclass
from socket import create_connection


def abbreviated(value):
    if isinstance(value, str) and len(value) == 32:
        return value[:8] + "..."
    return value


@dataclass
class CacheEntry:
    mtime: int
    data: bytes
    expires_at: float


class Client:
    def __init__(self, name, address, ttl=0.25):
        self.name = name
        self.address = address
        self.ttl = ttl
        self.cache = {}
        self.open_files = {}

    def rpc(self, op, *args):
        with create_connection(self.address, timeout=5) as sock:
            request = {"op": op, "args": args}
            sock.sendall(json.dumps(request).encode("utf-8") + b"\n")
            with sock.makefile("rb") as stream:
                response = json.loads(stream.readline())
        shown_args = ", ".join(str(abbreviated(arg)) for arg in args)
        if "error" in response:
            print(f"{self.name} RPC {op}({shown_args}) -> error: {response['error']}")
            raise OSError(response["error"])
        result = response["result"]
        print(f"{self.name} RPC {op}({shown_args}) -> {abbreviated(result)}")
        return result

    def refresh(self, handle):
        attributes = self.rpc("GETATTR", handle)
        cached = self.cache.get(handle)
        if cached is not None and cached.mtime == attributes["mtime"]:
            cached.expires_at = time.monotonic() + self.ttl
            print(f"{self.name} CACHE mtime unchanged; reuse data")
            return cached

        print(f"{self.name} CACHE {'mtime changed; invalidate' if cached else 'miss'}")
        result = self.rpc("READ", handle)
        entry = CacheEntry(result["mtime"], b64decode(result["data"]), time.monotonic() + self.ttl)
        self.cache[handle] = entry
        return entry

    def open(self, path):
        handle = self.rpc("LOOKUP", path)
        if handle in self.open_files:
            raise ValueError("file is already open for this client")
        self.refresh(handle)
        self.open_files[handle] = None
        return handle

    def read(self, handle):
        pending = self.open_files[handle]
        if pending is not None:
            return pending
        cached = self.cache[handle]
        if time.monotonic() >= cached.expires_at:
            print(f"{self.name} CACHE TTL expired; revalidate")
            cached = self.refresh(handle)
        else:
            print(f"{self.name} CACHE TTL hit")
        return cached.data

    def write(self, handle, data):
        if handle not in self.open_files:
            raise ValueError("file must be open for WRITE")
        self.open_files[handle] = data

    def close(self, handle):
        pending = self.open_files[handle]
        if pending is not None:
            result = self.rpc("WRITE", handle, b64encode(pending).decode("ascii"))
            self.cache[handle] = CacheEntry(result["mtime"], pending, time.monotonic() + self.ttl)
        del self.open_files[handle]
