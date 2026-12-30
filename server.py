import argparse
import json
import time
from base64 import b64decode, b64encode
from dataclasses import dataclass, field
from socketserver import StreamRequestHandler, TCPServer
from uuid import uuid4

CHUNK_BYTES = 4
REPLICATION = 2
MAX_REQUEST = 1 << 20


@dataclass
class DataNode:
    online: bool = True
    chunks: dict = field(default_factory=dict)


@dataclass
class File:
    mtime: int
    size: int = 0
    chunks: tuple = ()


class FileSystem:
    def __init__(self):
        self.paths = {}
        self.files = {}
        self.nodes = {name: DataNode() for name in ("D1", "D2", "D3")}

    def create(self, path):
        if not path.startswith("/") or path in self.paths:
            raise ValueError("CREATE requires a new absolute path")
        handle = uuid4().hex
        self.paths[path] = handle
        self.files[handle] = File(time.time_ns())
        return handle

    def lookup(self, path):
        return self.paths[path]

    def getattr(self, handle):
        file = self.files[handle]
        return {"mtime": file.mtime, "size": file.size}

    def locations(self, chunk_id):
        return [name for name, node in self.nodes.items()
                if node.online and chunk_id in node.chunks]

    def get_chunk(self, chunk_id):
        locations = self.locations(chunk_id)
        if not locations:
            raise OSError("chunk has no available copy")
        return self.nodes[locations[0]].chunks[chunk_id]

    def read(self, handle):
        file = self.files[handle]
        data = b"".join(self.get_chunk(chunk_id) for chunk_id in file.chunks)
        return {"data": b64encode(data).decode("ascii"), "mtime": file.mtime}

    def write(self, handle, data):
        file = self.files[handle]
        payload = b64decode(data, validate=True)
        online = [node for node in self.nodes.values() if node.online]
        if payload and len(online) < REPLICATION:
            raise OSError("WRITE needs two available DataNodes")
        mtime = max(time.time_ns(), file.mtime + 1)
        chunks = []
        for index, offset in enumerate(range(0, len(payload), CHUNK_BYTES)):
            chunk_id = (handle, mtime, index)
            content = payload[offset:offset + CHUNK_BYTES]
            for copy in range(REPLICATION):
                online[(index + copy) % len(online)].chunks[chunk_id] = content
            chunks.append(chunk_id)
        self.files[handle] = File(mtime, len(payload), tuple(chunks))
        for node in self.nodes.values():
            for chunk_id in file.chunks:
                node.chunks.pop(chunk_id, None)
        return self.getattr(handle)

    def layout(self, handle):
        return [self.locations(chunk_id) for chunk_id in self.files[handle].chunks]

    def crash(self, name):
        node = self.nodes[name]
        node.online = False
        node.chunks.clear()
        return {"online": False}

    def repair(self, handle):
        file = self.files[handle]
        online = {name: node for name, node in self.nodes.items() if node.online}
        if file.chunks and len(online) < REPLICATION:
            raise OSError("not enough live DataNodes to restore two copies")
        pending_copies = []
        for chunk_id in file.chunks:
            locations = self.locations(chunk_id)
            if len(locations) == REPLICATION:
                continue
            content = self.get_chunk(chunk_id)
            targets = [node for name, node in online.items() if name not in locations]
            for node in targets[:REPLICATION - len(locations)]:
                pending_copies.append((node, chunk_id, content))
        for node, chunk_id, content in pending_copies:
            node.chunks[chunk_id] = content
        return self.layout(handle)


class Handler(StreamRequestHandler):
    def handle(self):
        self.request.settimeout(5)
        try:
            line = self.rfile.readline(MAX_REQUEST + 1)
            if len(line) > MAX_REQUEST:
                raise ValueError("request too large")
            request = json.loads(line)
            operation, args = request["op"], request["args"]
            if not isinstance(operation, str) or not isinstance(args, list):
                raise ValueError("request requires an operation name and an argument array")
            response = {"result": self.server.operations[operation](*args)}
        except (KeyError, ValueError, TypeError, AttributeError, OSError) as error:
            response = {"error": str(error)}
        self.wfile.write(json.dumps(response).encode("utf-8") + b"\n")


class MetadataServer(TCPServer):
    allow_reuse_address = True

    def __init__(self, address):
        vfs = FileSystem()
        self.operations = {
            "CREATE": vfs.create, "LOOKUP": vfs.lookup, "GETATTR": vfs.getattr,
            "READ": vfs.read, "WRITE": vfs.write, "LAYOUT": vfs.layout,
            "CRASH": vfs.crash, "REPAIR": vfs.repair,
        }
        super().__init__(address, Handler)


def main():
    parser = argparse.ArgumentParser(description="Start the local VFS simulator.")
    parser.add_argument("--port", type=int, default=8012)
    args = parser.parse_args()
    with MetadataServer(("127.0.0.1", args.port)) as server:
        print(f"VFS server listening at {server.server_address}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
