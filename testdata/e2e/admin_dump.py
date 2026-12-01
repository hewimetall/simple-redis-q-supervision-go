"""Print QueueAdmin.snapshot the way the stand recorded admin-simpleq.jsonl."""

import asyncio
import json
import os
from dataclasses import asdict, is_dataclass

from simple_q import Client, Config, QueueAdmin


def freeze(value):
    if is_dataclass(value):
        return freeze(asdict(value))
    if isinstance(value, dict):
        return {str(key): freeze(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [freeze(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


async def main() -> None:
    queue = os.environ.get("E2E_QUEUE", "e2e")
    admin = QueueAdmin(Client(os.environ["REDIS_URL"], Config.from_env()))
    snap = await admin.snapshot([queue])
    print(json.dumps(freeze(snap)))


if __name__ == "__main__":
    asyncio.run(main())
