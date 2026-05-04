import asyncio
import threading
from http.server import ThreadingHTTPServer

from raft.config import settings
from raft.node import RaftNode
from raft.router import make_handler


async def main() -> None:
    node = RaftNode(settings)
    loop = asyncio.get_event_loop()
    await node.start()

    handler = make_handler(node, loop)
    server = ThreadingHTTPServer((settings.host, settings.port), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    try:
        await asyncio.Event().wait()
    finally:
        server.shutdown()
        await node.stop()
