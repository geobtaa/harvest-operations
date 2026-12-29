"""Run a script in the background and send its messages to a web page."""

import asyncio
from pathlib import Path
import sys

from fastapi.responses import StreamingResponse

ROOT = Path(__file__).resolve().parents[1]
MAX_LINE_BYTES = 16 * 1024 * 1024

_running: set[str] = set()  # Jobs whose scripts have not ended.
_relays: set[asyncio.Task] = set()  # Kept here so Python does not discard them.


def format_sse_message(message: str) -> str:
    lines = str(message).splitlines() or [""]
    return "".join(f"data: {line}\n" for line in lines) + "\n"


def is_running(job_id: str) -> bool:
    return job_id in _running


def stream_script(job_id: str, script: str, *arguments: str) -> StreamingResponse:
    """Stream a script's printed messages. DONE is always the last message."""
    return StreamingResponse(
        script_messages(job_id, [sys.executable, "-u", str(ROOT / script), *arguments]),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


async def script_messages(job_id: str, command: list[str]):
    if job_id in _running:
        yield format_sse_message(
            f"ERROR: {job_id} is already running. Wait for it to finish, then try again."
        )
        yield format_sse_message("DONE")
        return

    _running.add(job_id)
    try:
        process = await asyncio.create_subprocess_exec(
            *command,
            cwd=ROOT,
            stdout=asyncio.subprocess.PIPE,
            limit=MAX_LINE_BYTES,
        )
    except BaseException:
        _running.discard(job_id)
        raise

    messages: asyncio.Queue = asyncio.Queue()
    relay = asyncio.create_task(_relay_output(job_id, process, messages))
    _relays.add(relay)
    relay.add_done_callback(_relays.discard)
    try:
        while (message := await messages.get()) is not None:
            yield format_sse_message(message)
        yield format_sse_message("DONE")
    finally:
        # The page was closed early, so ask the script to stop.
        if process.returncode is None:
            process.terminate()


async def _relay_output(job_id, process, messages: asyncio.Queue) -> None:
    """Read a script's output until it ends, even if the page has been closed.

    A script that is not read from would freeze while it finishes saving.
    """
    reported_error = False
    try:
        async for line in process.stdout:
            message = line.decode("utf-8", errors="replace").rstrip()
            reported_error = reported_error or message.startswith("ERROR")
            messages.put_nowait(message)
        status = await process.wait()
        if status != 0 and not reported_error:
            messages.put_nowait(
                f"ERROR: The run stopped before it finished (status {status}). "
                "Check the server log."
            )
    finally:
        _running.discard(job_id)
        messages.put_nowait(None)
