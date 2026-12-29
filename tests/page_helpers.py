"""Help tests open pages."""

import asyncio

from main import app


def get(address: str, accept: str = "*/*") -> tuple[int, dict, str]:
    """Ask the app for one page, without starting a server."""
    sent = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        sent.append(message)

    scope = {
        "type": "http",
        "method": "GET",
        "path": address,
        "root_path": "",
        "query_string": b"",
        "headers": [(b"accept", accept.encode())],
    }
    asyncio.run(app(scope, receive, send))
    headers = {name.decode(): value.decode() for name, value in sent[0]["headers"]}
    body = b"".join(message.get("body", b"") for message in sent[1:])
    return sent[0]["status"], headers, body.decode()
