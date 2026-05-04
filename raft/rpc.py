import asyncio
import json
import urllib.request


def _sync(method: str, url: str, body: dict | None, timeout: float) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"} if data else {},
        method=method,
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


async def request(method: str, url: str, body: dict | None, timeout: float) -> dict:
    return await asyncio.get_event_loop().run_in_executor(
        None, _sync, method, url, body, timeout
    )
