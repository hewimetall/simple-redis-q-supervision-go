"""Handlers for the Go supervisor e2e suite.

Markers live in Redis under ``e2e:``. The supervisor does not import this module.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time

import redis
from simple_q import App, Client, Config, DeadLetter, actor, current_message


def _redis() -> redis.Redis:
    return redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)


def _meta() -> dict:
    message = current_message()
    if message is None:
        return {"retries": None, "deliveries": None, "pid": os.getpid(), "t": time.time()}
    return {
        "retries": message.retries,
        "deliveries": message.deliveries,
        "pid": os.getpid(),
        "t": time.time(),
        "message_id": message.message_id,
    }


@actor(name="ack", queue="e2e", max_retries=0, time_limit=30_000, max_deliveries=3)
async def ack(token: str) -> None:
    _redis().set(f"e2e:ack:{token}", json.dumps(_meta()))


@actor(name="hold", queue="e2e", max_retries=0, time_limit=180_000, max_deliveries=8)
async def hold(token: str, seconds: float = 0) -> None:
    client = _redis()
    client.hset(f"e2e:hold:{token}", mapping={"state": "started", **{k: str(v) for k, v in _meta().items()}})
    if float(seconds) > 0:
        await asyncio.sleep(float(seconds))
    else:
        deadline = time.time() + 90
        while time.time() < deadline:
            if client.get(f"e2e:release:{token}"):
                break
            await asyncio.sleep(0.05)
    client.hset(f"e2e:hold:{token}", mapping={"state": "finished", "finished_t": str(time.time())})


@actor(
    name="steps",
    queue="e2e",
    max_retries=5,
    min_backoff=500,
    max_backoff=2000,
    time_limit=60_000,
    max_deliveries=8,
)
async def steps(token: str, n: int = 4, step_s: float = 1) -> None:
    client = _redis()
    client.rpush(f"e2e:steps:{token}:attempts", json.dumps(_meta()))
    progress = int(client.get(f"e2e:steps:{token}:progress") or 0)
    total = int(n)
    for step in range(progress, total):
        if client.get(f"e2e:drain:{token}"):
            raise RuntimeError(f"checkpoint at {step}")
        await asyncio.sleep(float(step_s))
        client.set(f"e2e:steps:{token}:progress", step + 1)
    client.set(f"e2e:steps:{token}:done", "1")


@actor(name="fast", queue="e2e", max_retries=0, time_limit=30_000, max_deliveries=3)
async def fast(token: str, n: int) -> None:
    client = _redis()
    sent = client.get(f"e2e:fast:{token}:sent")
    now = time.time()
    gap_ms = None
    if sent:
        gap_ms = int((now - float(sent)) * 1000)
    client.rpush(f"e2e:fast:{token}:done", json.dumps({"n": int(n), "gap_ms": gap_ms, "t": now}))


@actor(name="poison", queue="e2e", max_retries=0, time_limit=120_000, max_deliveries=5)
async def poison(token: str) -> None:
    _redis().rpush(f"e2e:poison:{token}", json.dumps(_meta()))
    await asyncio.sleep(90)


@actor(name="noise", queue="e2e", max_retries=0, time_limit=30_000, max_deliveries=3)
async def noise(token: str) -> None:
    sys.stdout.write("x" * (2 * 1024 * 1024))
    sys.stdout.flush()
    _redis().set(f"e2e:noise:{token}", "done")


async def on_dead(letter: DeadLetter) -> None:
    token = str((letter.kwargs or {}).get("token") or "")
    if not token:
        return
    _redis().set(
        f"e2e:dead:{token}",
        json.dumps(
            {
                "reason": letter.reason,
                "deliveries": letter.deliveries,
                "retries": letter.retries,
                "t": time.time(),
            }
        ),
    )


def create():
    return App(
        client=Client(os.environ["REDIS_URL"], config=Config.from_env()),
        actors=[ack, hold, steps, fast, poison, noise],
        on_dead=[on_dead],
    )
