# E2E Go-супервизора на agent-worker 1.3.0

Локальный прогон 2026-12-01: Redis 7.0.15 (`redis-server v=7.0.15`), `agent-worker` 1.3.0 из `/tmp/sq-venv` (wheel `simple-q-worker`), linux/amd64.

```text
REDIS_URL=redis://127.0.0.1:6379/0 AGENT_WORKER_BIN=/tmp/sq-venv/bin/agent-worker \
  CGO_ENABLED=0 go test -count=1 -timeout 25m ./e2e/
ok  github.com/hewimetall/simple-redis-q-supervision-go/e2e  179.681s
```

Поведение супервизора не менялось. Ветка не пушилась: ссылки на прогон CI нет. Прогон делает `FLUSHDB` и в X6 ещё `CONFIG SET maxmemory`. Чужой ключ в `REDIS_URL` останавливает тесты, пока не выставлен `E2E_REDIS_DISPOSABLE=1`. Job `e2e` в `.github/workflows/ci.yml` готов (Redis 7 и 8, `ubuntu-24.04` и `ubuntu-24.04-arm`, `simple-q-worker==1.3.0`), но на этой машине Redis 8 и arm64 не запускались: нет бинаря Redis 8 и нет docker.

## Кто супервизор на стенде

`bench/simpleq_app.py` на 1.3.0 — только фабрика `App`. Процесс поднимает `bench/workers.py`: `agent-worker worker --app bench.simpleq_app:create_app --factory`. Это бинарь Rust из wheel, не Python-процесс. E2E берёт маленький `App` из `testdata/e2e/` и тот же `agent-worker` 1.3.0 как ребёнка. Под тестом — Go-супервизор.

Цифры стенда ниже — из `hewimetall/resurche_for_baground_tasks` на `4c48666`, каталоги `results/simpleq-1.3.0/` и `results/traces/`. Это не повторные измерения стенда. Числа rc7 не используются. Kind на 1.3.0 стенд не запускал: `results/kind/simpleq-1.3.0/kind.json` (`measured: false`, docker и kind не были установлены).

`t_drain_s=0.2` на коротких остановках стенда — шаг `time.sleep(0.2)` в `scripts/run_suite.py`, `Worker.stop`. Go мерит выход процесса, поэтому на пустой остановке получается ~0.021 с при том же коде 0.

## S1–S6

| | результат |
|---|---|
| S1 | запись `simple_q:supervisor:{host}.{pid}`, `child:{pid}` в состоянии `running`, член `simple_q:supervisors` |
| S2 | `enqueue` ack, `retries=0`, `deliveries=1`, в `info` очередь `e2e` с `done=1` |
| S3 | SIGTERM во время `hold` 3 с: в записи виден `draining`/`shutdown`, выход 0, drain 3.067 с, маркер `finished`, запись удалена |
| S4 | `max-tasks-per-process=2`, четыре ack, `recycled=2`, три старта слота |
| S5 | битый import: один старт, лог `failed at startup`, код 1. Цикла рестартов нет |
| S6 | `agent-worker info --json` у Go и у Rust-супервизора на той же задаче: 18 ключей супервизора и 16 ключей ребёнка, множества совпали |

S5 подтверждает замечание к `ddecc63`: ребёнок Rust по-прежнему выходит с кодом 1, не 3. Останавливает первое поколение окно 5 с (`internal/supervisor/options.go`, `defaultStartupWindow`), а не код 3.

## X1–X10

| | стенд | Go | |
|---|---|---|---|
| X1 early_sigterm | `early_sigterm.json`: задержки 0.4 / 1.5 / 2.5, `t_drain_s=0.2`, код 0 | drain 0.021 / 0.021 / 0.020 с, код 0 | код совпал. 0.2 с на стенде — шаг опроса |
| X2 long_on | `long_on.json`: drain 1.201 с, gap 1.4516 с, retries 0→1, deliveries 1, progress 4 | drain 1.014 с, gap 1.150 с, attempts 2, progress 4. Тест требует retries 0 затем 1 и deliveries 1 | механизм совпал, числа рядом и не равны |
| X2 long_off | `long_off.json`: drain 2.001 с, starts_after 0, одна попытка, progress 4 | drain 2.052 с, attempts 1, progress 4, код 0 | совпало |
| X3 sigkill | `sigkill.json`: gap 10.250 с, deliveries 1 затем 2, heartbeat 5, missed 2 | gap 10.229 с, deliveries 2 | совпало |
| X4 five_kills | `five_kills.json`: 5 заметок deliveries 1..5, `poison deliveries=6`, duration 62.61 с | 5 заметок, `reason=poison`, deliveries 6, retries 0 | исход совпал |
| X5 redis_down | `redis_down.json`: down 5 с, got 6, lost 0, worker_alive true | 6 задач `hold` по 8 с. На момент обрыва не закончена ни одна, за 5 с простоя тоже. После открытия прокси got 6, lost 0, процесс жив | совпало |
| X5 redis_loss | `redis_loss.json`: AOF выкл. dbsize 0, got 0, lost 3; AOF вкл. dbsize 8, got 3 | AOF выкл. dbsize 0, got 0; AOF вкл. dbsize 5, got 3. Процесс — Redis 7.0.15 | got совпал. dbsize 5 против 8: у фикстуры меньше ключей, чем у приложения стенда |
| X6 soft_memory | `soft_memory.json`: expected 8, lost 1, два pid, в логе hard kill | soft-лимит 1K дренит праздный процесс, файл `simple_q_child_memory.prom` пишется | не тот сценарий. Hard 1K в первую секунду убивает ребёнка и останавливает супервизор, см. C12/C17 |
| X6 maxmemory | `maxmemory.json`: accepted 0, errors 1 | accepted 0, errors 1 (`maxmemory 1000000`, `noeviction`, затем возврат к 0) | совпало |
| X7 recycle | `recycle.json`: got 12, 5 pid, max_tasks 3 | 12 ack, 4 старта | очередь совпала, число процессов нет (4 против 5) |
| X7 prom | `prom.json`: порт 9191, tcp true, http 200 | tcp true, http 200, порт свободный (35259), не 9191 | ответ совпал, порт другой, чтобы не занимать 9191 |
| X8 shell | `shell_sigterm.json`: bash/exec × группа/pid1, код 0, drain 0.2 с | четыре строки, код 0, drain ~0.021 с | код совпал. 0.2 с — шаг опроса стенда |
| X8 sigterm_short | `sigterm_short.json`: drain 5.004 с, код 0, attempts 2 | drain 5.074 с, код 0 | drain и код совпали. attempts стенда этот тест не считает |
| X8 sigterm_infinite | `sigterm_infinite.json`: grace 6, drain 6.006 с, killed, код -9 | drain 6.005 с, killed, код -9 | совпало |
| X9 idle_gap | `idle_gap.json`: heartbeat 15 → 0.332 с, heartbeat 5 → 0.326 с | 0.518 с и 0.518 с | baseline воркера, не контракт супервизора и не rc7. Цифра больше |
| X9 fast | `fast.json`: 80/80, elapsed 0.529 с, enqueue 0.011 с | 80/80. Постановка 80 раз через CLI 0.601 с, после неё ещё 0.405 с | 80/80 совпало. Часы другие: у стенда постановка пачкой |
| X10 admin | `results/simpleq-1.3.0/admin-simpleq.jsonl` и `results/admin-simpleq.jsonl`: supervisors host, pid, version, children | `QueueAdmin.snapshot` и hash: version `1.3.0`, pid совпал, дети есть | совпало |

Kind: `TestXKind` пропускается. На машине нет docker и kind, в репозитории нет манифеста кластера для этого бинаря. Job `kind` в CI тоже выходит 0 и пишет ту же причину, kind не ставится.

## C1–C27

Прошли: C1 (heartbeat виден в drain, код 0), C2 (второй SIGTERM, код 0), C3 (SIGKILL супервизора, ребёнок ушёл через pidfd), C4 (два супервизора, один host, разные pid, оба в `simple_q:supervisors`), C5 (чужие `child:` и `tasks:` снимаются), C6 (Redis на старте недоступен: процесс жив, в логе `heartbeat failed`), C8 (TTL 120 с при 15×4 и 12 с при 3×2), C9 (код 2, второй старт, пауза), C10 (код 3 → выход 1, текст `tracing configuration is invalid`), C11 (код 127, один старт, `failed at startup`), C13 (пауза 1.003 с затем 2.004 с, после короткого ребёнка не сбрасывается), C15 (каталог метрик — файл, код 1, `metrics directory`), C16 (soft 1K), C18 (доля cgroup 0.01/0.02, лог `container memory`), C19 (занятый слот не дренится 3 с, праздный после задачи дренится), C21 (фикстура `pyvenv.cfg` с `libpython3.12.so.1.0`, у ребёнка `LD_LIBRARY_PATH` на этот каталог), C22 (скрипт без `pyvenv.cfg` записал своё окружение: `LD_LIBRARY_PATH` нет), C23 (`AGENT_WORKER_BIN` на сам супервизор: `points at this supervisor`, процесса нет), C24 (`HOSTNAME=e2e-custom-host` и в hash, и в `info`), C25 (`max-tasks-per-process 0` отвергается), C27 (2 МиБ stdout, маркер `done`, процесс жив).

C7 — тот же обрыв Redis, что X5. Отдельных утверждений нет.

Пропущены:

- C14. Ошибка spawn одного слота требует cgroup `pids`. Тот же путь покрыт `internal/supervisor/run_test.go`, `TestSpawnErrorStopsOtherSlots`.
- C20. У этого процесса конечный `memory.max`, супервизора вне cgroup здесь нет. Доля проверяется в C18.

### Decision-pending

Оба теста фиксируют текущее поведение и не меняют его.

- C12. `TestC12StartupSIGKILLDecisionPending`. SIGKILL первого ребёнка внутри 5 с. Go останавливается (`failed at startup`, код 1). Rust такой слот перезапускает. Место: `internal/supervisor/run.go`, ветка `first && lived < window` (строки 260–265). У сигнала нет кода выхода, поэтому он попадает в эту ветку, а не в отдельный путь. Окно задано в `internal/supervisor/options.go`, `defaultStartupWindow`.
- C17 — тот же путь: hard RSS 1K шлёт SIGKILL в первую секунду, супервизор останавливается. Это не отдельное решение, а C12 на лимите памяти.
- C26. `TestC26PlusHeartbeatDecisionPending`. `SIMPLE_Q_HEARTBEAT_SECS=+15` принимается, TTL 120 с при missed 4. Оставлять ли знак `+` в контракте — открыто.

C6 описан как наблюдение, не как требуемый выход: при недоступном Redis на старте супервизор не завершается, heartbeat пишет ошибку и дети всё равно запускаются.

## Вне скоупа

У `hewimetall/simple-redis-q` на теге `v1.3.0` нет файла `LICENSE`. Запрос содержимого к GitHub возвращает 404, в корне тега этого файла нет. Для поставки это блокер, к этим тестам не относится.

`redis_loss` рестартит локальный `redis-server`. На этой машине это 7.0.15. В CI тот же пакет Ubuntu, поэтому половина с AOF и на job Redis 8 крутится бинарём дистрибутива, а не образом `redis:8`. Остальные сценарии job ходят в сервисный Redis той версии, которая в матрице.
