# simple-redis-q-supervision-go

Родительский супервизор `agent-worker` на Go. Ребёнок (`agent-worker worker --child`) остаётся бинарём Rust: очередь, Apalis и Python-хендлеры отсюда не переезжают.

Родитель не берёт сообщения. Он запускает тот же argv, следит за памятью, шлёт сигналы и пишет `simple_q:supervisor:{host}.{pid}`. Настройки — только CLI, `REDIS_URL` и `SIMPLE_Q_*`. Python `App` он не грузит.

Контракт и план: [docs/PLAN.md](docs/PLAN.md).

## Сборка

```sh
CGO_ENABLED=0 go build -trimpath -o bin/agent-worker-supervisor ./cmd/agent-worker-supervisor
```

Версия в Redis — `internal/version.Pair` (сейчас `1.3.0`, как у wheel на `main`). На релизе:

```sh
CGO_ENABLED=0 go build -trimpath \
  -ldflags "-X github.com/hewimetall/simple-redis-q-supervision-go/internal/version.Pair=1.3.0" \
  -o bin/agent-worker-supervisor ./cmd/agent-worker-supervisor
```

Ребёнок ищется так: `AGENT_WORKER_BIN`, иначе `agent-worker.bin` рядом с этим бинарём (раскладка wheel), иначе `agent-worker` в `PATH`. Путь, который указывает на сам супервизор, отвергается.

```sh
AGENT_WORKER_BIN=/usr/local/bin/agent-worker.bin \
  REDIS_URL=redis://127.0.0.1:6379 \
  bin/agent-worker-supervisor worker --app demo:create --queues default
```

`--child` и любая команда кроме `worker` передаются бинарю ребёнка через `exec`. Так этот бинарь может стоять на месте launcher-а, не забирая себе очередь.

## Тесты

```sh
CGO_ENABLED=0 go test ./...
```

Нужен Linux: `memfd`, `pidfd`, cgroup v2. `CGO_ENABLED=0`.
