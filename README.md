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

Перед запуском ELF читается `pyvenv.cfg` на уровень выше каталога бинаря. Если там есть `home` и рядом лежит `libpython` нужного minor из `version`, этот каталог добавляется в начало `LD_LIBRARY_PATH`. Так же делает shell-launcher: в uv-venv без этого ребёнок не находит `libpython3.X.so.1.0`. То же окружение получают `metrics`, `info` и `admin`.

```sh
AGENT_WORKER_BIN=/usr/local/bin/agent-worker.bin \
  REDIS_URL=redis://127.0.0.1:6379 \
  bin/agent-worker-supervisor worker --app demo:create --queues default
```

`--child` и любая команда кроме `worker` передаются бинарю ребёнка через `exec`, уже с этим `LD_LIBRARY_PATH`.

## Тесты

```sh
CGO_ENABLED=0 go test ./...
```

Нужен Linux: `memfd`, `pidfd`, cgroup v2. `CGO_ENABLED=0`.

`agent-worker info --json` из пакета [simple-q-worker 1.3.0](https://pypi.org/project/simple-q-worker/) читает запись, которую написал этот супервизор. В CI пакет ставится перед `go test`. Локально то же самое: `pip install simple-q-worker==1.3.0`, чтобы `agent-worker` был в `PATH`.

Сценарии на живом Redis и этом бинаре лежат в `e2e/`. Без `REDIS_URL` и `AGENT_WORKER_BIN` они пропускаются. Фикстуры App — `testdata/e2e/`. Ожидание одного ключа в Redis не длиннее 60 с. Что прогнано локально и чего CI ещё не видел: [docs/E2E.md](docs/E2E.md).

Каждый такой тест делает `FLUSHDB`, а `TestX6MemoryLimits` ещё и `CONFIG SET maxmemory`. Чужой ключ (не `e2e:`, `simple_q:`, `delivery:`, `core:apalis:`, `lock:`) останавливает прогон. `E2E_REDIS_DISPOSABLE=1` снимает эту проверку и разрешает стереть базу как есть.

```sh
REDIS_URL=redis://127.0.0.1:6379/0 \
AGENT_WORKER_BIN=/path/to/venv/bin/agent-worker \
CGO_ENABLED=0 go test -count=1 -timeout 25m ./e2e/
```
