"""Mock backend for E2E: /v1/chat/completions with controllable
latency, errors and streaming.

Behavior is driven by the last message content:
  "u=<user>&id=<id>&d=<duration_s>[&fail=1]"
Streaming is requested with the standard "stream": true body field.
start/end events are appended as JSONL (monotonic time) to the file named by
the MOCK_LOG env var - tests assert concurrency and ordering on it.
"""

import asyncio
import json
import os
import time

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

app = FastAPI()
_active = 0
_log_path = os.environ["MOCK_LOG"]


def _log(ev: str, user: str, rid: str) -> None:
    with open(_log_path, "a") as f:
        f.write(
            json.dumps(
                {"t": time.monotonic(), "ev": ev, "u": user, "id": rid,
                 "active": _active}
            )
            + "\n"
        )


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/v1/chat/completions")
async def completions(request: Request):
    global _active
    body = await request.json()
    msg = body["messages"][-1]["content"]
    params = dict(p.split("=", 1) for p in msg.split("&") if "=" in p)
    user = params.get("u", "?")
    rid = params.get("id", "")
    dur = float(params.get("d", "0.1"))
    fail = params.get("fail") == "1"
    stream = bool(body.get("stream"))

    _active += 1
    _log("start", user, rid)
    try:
        if fail:
            await asyncio.sleep(0.05)
            return JSONResponse({"error": {"message": "mock failure"}},
                                status_code=500)
        if stream:

            async def gen():
                try:
                    for i in range(4):
                        await asyncio.sleep(dur / 4)
                        chunk = {
                            "id": f"chatcmpl-mock-{rid}",
                            "object": "chat.completion.chunk",
                            "model": "mock-model",
                            "choices": [{"index": 0,
                                         "delta": {"content": f"c{i}"},
                                         "finish_reason": None}],
                        }
                        yield f"data: {json.dumps(chunk)}\n\n"
                    yield ("data: " + json.dumps({
                        "id": f"chatcmpl-mock-{rid}",
                        "object": "chat.completion.chunk",
                        "model": "mock-model",
                        "choices": [{"index": 0, "delta": {},
                                     "finish_reason": "stop"}]}) + "\n\n")
                    yield "data: [DONE]\n\n"
                finally:
                    global _active
                    _active -= 1
                    _log("end", user, rid)

            return StreamingResponse(gen(), media_type="text/event-stream")

        await asyncio.sleep(dur)
        return {
            "id": f"chatcmpl-mock-{rid}",
            "object": "chat.completion",
            "model": "mock-model",
            "choices": [{"index": 0,
                         "message": {"role": "assistant", "content": f"ok {user}"},
                         "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1,
                      "total_tokens": 2},
        }
    finally:
        if not stream:
            _active -= 1
            _log("end", user, rid)


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1",
                port=int(os.environ.get("MOCK_PORT", "8399")),
                log_level="warning")
