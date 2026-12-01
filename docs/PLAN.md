# Родительский супервизор на Go

Готового Go-супервизора под эту задачу нет. Библиотеки закрывают Redis, системные вызовы и чтение `/proc`. Политику памяти, запись в Redis и разбор кодов выхода пишем сами. Срок от выбора библиотек почти не меняется: около трёх недель работы и наблюдение в проде.

Переносится только родитель. Ребёнок (`agent-worker worker --child`) остаётся текущим бинарём: очередь, Apalis и Python-хендлеры в Go не переезжают. Родитель не берёт сообщения и не грузит Python `App`. Настройки — CLI, `REDIS_URL` и `SIMPLE_Q_*`.

Источник поведения — `supervisor.rs` на `main` репозитория [simple-redis-q](https://github.com/hewimetall/simple-redis-q), вместе с `parent_pidfd`, `slot_busy` и публикацией записи супервизора. Нереализованный форк 2.0 (другой launcher, другие коды выхода) сюда не входит.

## Что берём

| Задача | Библиотека | Что даёт |
|---|---|---|
| Redis | `redis/go-redis/v9` | Клиент, RESP2, Redis 7 и 8 |
| pidfd, memfd | `golang.org/x/sys/unix` | `PidfdOpen`, `MemfdCreate` |
| RSS детей | `prometheus/procfs` | `Stat().ResidentMemory()` |
| CLI | `alecthomas/kong` | Переменные окружения в тегах флагов |
| Остановка слотов | `x/sync/errgroup` | Дождаться слотов, вернуть первую фатальную ошибку |
| Логи | `log/slog` | Стандартная библиотека |

## Что пишем сами

- cgroup v2: `memory.current`, `memory.max`, `memory.stat`. `containerd/cgroups` тянет dbus и systemd.
- Backoff: 1 с, удвоение, потолок 30 с. Успех сбрасывает паузу в 1 с без сна.
- Чтение `SIMPLE_Q_*` родителя: heartbeat, missed, доли памяти, байтовые лимиты, factory.
- Запись в Redis: только своя.

## Что не берём

- `thejerf/suture` — деревья горутин. Своя политика рестартов туда не ложится.
- `ochinchina/supervisord` — демон с конфиг-файлом, не библиотека.
- `processman`, `go-supervisor` — тонкие обёртки над `os/exec`.
- `go-reaper` — перехватывает коды выхода у `os/exec`. Против зомби, если понадобится, — `tini` или `--init`.

Рантайм Go уже забирает `SIGCHLD`, иначе `os/exec.Wait` не получает статус. Своих `signal.Notify` и `signal.Ignore` на `SIGCHLD` нет. Ждём только через `Cmd.Wait`.

## Контракт

Запуск ребёнка:

```text
worker --child --app … [--factory] --queues … --concurrency … --max-tasks-per-process …
```

Рядом отдельный процесс `metrics`. Ему memfd и pidfd не достаются.

Окружение ребёнка: `AGENT_WORKER_CHILD=1`, `SIMPLE_Q_SLOT`, каталог Prometheus в четырёх именах (`PROMETHEUS_MULTIPROC_DIR`, `prometheus_multiproc_dir`, `DRAMATIQ_PROM_DB`, `dramatiq_prom_db`), `SIMPLE_Q_SLOT_FD`, `SIMPLE_Q_PARENT_PIDFD`. Остальное окружение наследуется, включая `REDIS_URL`. Повтор ключа заменяется: у glibc `getenv` берёт первое вхождение, дописать второе значение недостаточно.

Linux:

- Один `memfd` с именем `simple-q-slot`, seals `SHRINK|GROW|SEAL` (запись открыта). На слот — `AtomicU32`. Перед каждым спавном, в том числе после `SIGKILL`, туда пишется 0. Soft-сигнал не трогает ненулевой слот.
- Один `pidfd` родителя, `O_NONBLOCK`. Падение `pidfd_open` — воркеры не стартуют, отката на `/proc` нет.
- В Go дескрипторы ребёнка нумеруются с 3: memfd это 3, pidfd это 4. В окружение пишутся эти номера. Rust через `pre_exec` оставлял номер родителя и снимал `CLOEXEC`; здесь этого нет, `Cmd.ExtraFiles` делает то же наследование.

Сигналы: `SIGUSR1` — drain (мягкий RSS, мягкая доля, остановка), `SIGKILL` — жёсткий RSS и жёсткая доля. Коды: 0 — сразу новый ребёнок, 3 — стоп всего супервизора, остальное и смерть от сигнала — рестарт с паузой. `SIGTERM` и `SIGINT` родителя переводят слоты в drain через `SIGUSR1`.

Запись `simple_q:supervisor:{host}.{pid}` и sorted set `simple_q:supervisors` в том же виде, иначе `agent-worker info` и `QueueAdmin` разъедутся. `host` может содержать точки. Скаляры невыставленных лимитов — пустые строки. `exit` в JSON ребёнка — сигнал, если он был, иначе код. `ended_at == 0` до публикации заменяется на `TIME`, чтобы prune не выбросил строку в тот же heartbeat.

Политика (`plan_memory_signals`, рабочий набор `memory.current − inactive_file`, бюджет `processes × hard` против `memory.max`, классификация выхода) перенесена чистыми функциями. Тесты повторяют таблицы из `supervisor_tests.rs` и `admin` tests.

## Отличия от Rust на main, которые оставляем

- Родитель не вызывает `bridge::read_client` и не поднимает Python. URL Redis — только `REDIS_URL`.
- Плохой `SIMPLE_Q_CHILD_MEMORY_*` и плохой флаг `--child-memory-*` оба завершают процесс с кодом 3 и текстом супервизора. В Rust ошибка окружения на этом пути выходит с кодом 1 из `Config::from_env`, а флаг — с кодом 3. Флаг по-прежнему перекрывает окружение.
- Код 3 самого супервизора — только битые байтовые лимиты. Код 3 ребёнка останавливает супервизор с кодом 1 и текстом `tracing configuration is invalid`.
- Номера fd в окружении — детские (3 и 4), не родительские.
- Версия в Redis — версия wheel (`version.Pair`), её задают `-ldflags` при сборке. Исходник держит `1.3.0`.
- Первое поколение слота, которое умерло быстрее чем за 5 с и не с кодом 0 или 3, останавливает супервизор. Иначе битый App, чужой `SIMPLE_Q_*` и отсутствующий libpython (коды 1 и 127) крутят рестарт, а под жив. Код 3 по-прежнему фатален в любом поколении. Ребёнок, который успел поработать или уже выходил с 0, остаётся на backoff 1→30 с.
- `LD_LIBRARY_PATH` для ELF выставляется здесь, по тем же правилам, что `scripts/agent-worker-launch.sh`: `pyvenv.cfg` `home` и `version`, затем `libpython3.X.so.1.0`. Прямой запуск `agent-worker.bin` без этого в uv-venv не находит интерпретатор.

## Этапы

| Этап | Где | Содержание |
|---|---|---|
| 0 | `simple-redis-q` | Развилка launcher: `SIMPLE_Q_SUPERVISOR=go\|rust`, общие fixtures. В этот репозиторий не входит. |
| 1 | здесь | Те же флаги `worker`, чтение `SIMPLE_Q_*`, `SIGTERM`/`SIGINT`, errgroup. |
| 2 | здесь | `os/exec` + `ExtraFiles`, memfd, pidfd, коды 0/2/3, backoff, `SIGUSR1`, процесс `metrics`, чистка `.db`. |
| 3 | здесь | `plan_memory_signals`, RSS, три файла cgroup, тесты политики. |
| 4 | здесь | `ChildTrack`, счётчики, publish / forget / prune. Go пишет, разбор hash совпадает с тем, что читает `info --json`. |
| 5 | wheel и этот репозиторий | Сюда: статический бинарь, Dockerfile, CI amd64+arm64, `CGO_ENABLED=0`, версия через ldflags. В пакет Python: положить бинарь в wheel и поправить `install_worker_launcher.py`. |
| 6 | прод | Часть подов на Go, сравнить `info`, рестарты и память. Откат — смена `SIMPLE_Q_SUPERVISOR`. Потом удалить Rust-супервизор. |

В этом репозитории собраны этапы 1–4 и каркас этапа 5 (бинарь, образ, CI на Go 1.27). Этап 0 и упаковка wheel остаются в `simple-redis-q`. Этап 6 — наблюдение, не код.

Сверка живой записи с `agent-worker info --json` в CI этого репозитория не входит: для неё нужен собранный Rust-бинарь. Золотые JSON повторяют serde. Отдельная задача с Redis, `info --json` и этим супервизором остаётся в `simple-redis-q`.
