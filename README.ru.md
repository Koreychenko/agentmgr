# agentmgr — менеджер фоновых агентов

🇬🇧 [English](README.md) · 🇷🇺 [Русский](README.ru.md) · 🇪🇸 [Español](README.es.md)

Управляющая сессия (OMP, Claude Code или Codex) запускает фоновые сессии OMP, Claude Code, Codex, Cline и
Hermes Agent — на этой
машине или на удалённых Linux-хостах по ssh — через MCP и
**автоматически** получает в ту же сессию их вопросы, запросы разрешений, результаты и сбои — без
polling'а и без tmux/scraping терминала.

Дизайн: `docs/superpowers/specs/2026-12-11-agent-manager-design.md`.

```text
управляющая сессия ── MCP-инструменты ──────────┐
     └── события (расширение / хуки / мост) ───┤  unix socket 0600
                                               ▼
                 `agentmgr serve` (manager, SQLite, встроенный локальный supervisor)
                   │ unix socket          │ ssh <host-a> agentmgr supervisor attach   │ ssh <host-b> …
                   ▼                      ▼                                           ▼
          локальный supervisor    `agentmgr supervisor` на host-a       `agentmgr supervisor` на host-b
           ├─ omp --mode rpc        (systemd --user)                      (systemd --user)
           ├─ claude -p stream-json  ├─ omp / claude / codex               ├─ omp / claude / codex
           ├─ codex app-server       …                                     …
           └─ cline --acp / hermes acp (ACP)
```

## Установка

Нужны Linux с `systemd --user`, Go 1.26 и хотя бы один из агентов (`omp`, `claude`, `codex`, `cline`,
`hermes`) в `PATH`. Cline и Hermes — только воркеры, см. [docs/acp-workers.md](docs/acp-workers.md).

```bash
make install-local     # бинарник в ~/.local/bin, менеджер как systemd --user сервис
```

После этого доступен хост `local` — эта машина. Конфиг необязателен: `~/.config/agentmgr/config.json`
(любое поле, которого нет в файле, берётся по умолчанию), например `{"timeouts":{"host_loss":"45s"}}`.

## Удалённые хосты

Воркеры можно запускать на любом числе удалённых Linux-хостов. Правило одно: **на каждом удалённом хосте
работает свой `agentmgr supervisor` (сервис `systemd --user`), а менеджер на вашей машине держит с каждым
из них ssh-подключение** (`ssh <цель> agentmgr supervisor attach`). Воркеры принадлежат supervisor'у своего
хоста, поэтому переживают обрывы связи и рестарт менеджера.

Что нужно от хоста:

- Linux x86_64 или arm64 с `systemd --user`;
- вход по ssh **без пароля** (ключ или ssh-agent): `ssh <цель> true` должен проходить без вопросов;
- установленные на хосте агенты (`omp`, `claude`, `codex`, `cline`, `hermes`) с их собственными логинами и настройками —
  agentmgr их не ставит и не настраивает.

Подключение — одной командой, имя хоста вы выбираете сами (оно же `host` в `start_session`):

```bash
make install-remote HOST=devbox                    # ssh-цель = имя хоста (алиас из ~/.ssh/config)
make install-remote HOST=gpu SSH=me@10.0.0.7       # другая ssh-цель
```

`make install-remote` собирает agentmgr под архитектуру хоста и вызывает `agentmgr host add`, который:

1. проверяет ssh и определяет ОС и архитектуру хоста;
2. копирует бинарник в `~/.local/bin/agentmgr` на хосте и ставит сервис `agentmgr-supervisor`;
3. проверяет, какие агенты видны supervisor'у, и включён ли linger (без него `systemd --user` и воркеры
   останавливаются, когда вы выходите из всех сессий на хосте: `sudo loginctl enable-linger <user>`);
4. добавляет хост в `~/.config/agentmgr/config.json`;
5. просит работающий менеджер подключиться — без рестарта, локальные воркеры не страдают.

Если архитектура хоста совпадает с вашей, можно без make: `agentmgr host add devbox [-ssh me@host]`.
Повторный `host add` обновляет бинарник на хосте (откажется, если на хосте открыты сессии; `-force`
завершит их воркеров).

```bash
agentmgr host list                          # хосты и состояние подключения (то же — инструмент list_hosts)
agentmgr host remove devbox [-uninstall]    # убрать из конфига (и удалить supervisor с хоста)
```

Удаление или изменение хоста вступает в силу после рестарта менеджера
(`systemctl --user restart agentmgr-manager`; локальные воркеры при этом завершаются).

Запись хоста в конфиге: `{"hosts":{"devbox":{"kind":"ssh"},"gpu":{"kind":"ssh","ssh_target":"me@10.0.0.7"}}}`;
`ssh_target` по умолчанию равен имени, `remote_binary` — `.local/bin/agentmgr`.

Один supervisor обслуживает один менеджер: не подключайте один и тот же хост (и пользователя на нём) к двум
менеджерам — у supervisor'а общий журнал событий, и они будут подтверждать события друг за друга.

## Управляющая сессия

Управляющий агент запускается через agentmgr — в своём обычном интерфейсе, все аргументы передаются агенту:

```bash
agentmgr omp [аргументы omp]
agentmgr claude [аргументы claude]
agentmgr codex [аргументы codex]
```

- **`agentmgr omp`** — `omp -e <receiver>`: расширение (встроено в бинарник, пишется в
  `~/.cache/agentmgr/`) регистрирует инструменты agentmgr (через `agentmgr tools` / `agentmgr call`)
  и доставляет события в сессию (`sendMessage` + `triggerTurn`). Ничего в `~/.omp` не ставится.
- **`agentmgr claude`** — `claude --mcp-config … --settings …`: инструменты из `agentmgr mcp`, события — через
  хуки `SessionStart`/`Stop` с `asyncRewake`: фоновый `agentmgr claude-wait` ждёт значимые события, печатает
  их и завершается с кодом 2, что будит сессию (и простаивающую); после каждого хода waiter взводится заново,
  на сессию он один. В интерфейсе это «Stop hook feedback». Ваши настройки Claude не меняются.
  Claude Code channels сознательно не используются: экспериментальная функция, требующая разрешения организации.
- **`agentmgr codex`** — agentmgr поднимает собственный `codex app-server` (сокет в `$XDG_RUNTIME_DIR/agentmgr/`),
  запускает поверх него обычный интерфейс (`codex --remote unix://…`) и остаётся родителем обоих процессов.
  App-server получает MCP-сервер agentmgr (его инструменты одобрены заранее) и инструкции управляющего (`-c`),
  а мост (`internal/codexctl`) — второй клиент app-server по WebSocket — находит тред интерфейса и, когда он
  простаивает, запускает в нём ход с событиями (`turn/start`). Если идёт ход, события ждут его окончания.
  Запросы разрешений из таких ходов приходят в интерфейс, то есть вам. Журнал: `~/.cache/agentmgr/codex-controller.log`.

Восстановление сессий — штатными средствами агента, аргументы передаются как есть:
`agentmgr omp --resume <id>` (`--continue`, `--restore`), `agentmgr claude --resume <id>` (`--continue`),
`agentmgr codex resume <id>` (`resume --last`). Восстановленная сессия снова получает инструменты и события.
Подсказка Codex при выходе («codex --remote unix://… resume …») указывает на сокет, которого уже нет, —
используйте `agentmgr codex resume <id>`.

Управляющая сессия одна: события подтверждаются (ack) общим курсором менеджера.

## MCP-инструменты

`start_session`, `list_sessions`, `get_session`, `send_message`, `answer_question`, `resolve_permission`,
`interrupt_run`, `close_session`, `get_result`, `get_events`, `list_hosts`, `get_quota`. Все команды с побочными эффектами
идемпотентны по `command_id` (повтор → прежний исход, другой payload → `command_conflict`).
Ответ на закрытый/чужой/устаревший вопрос → `question_closed`; ответ и отзыв вопроса воркером решаются
одной атомарной транзакцией SQLite.

**Передача истории терминала воркеру.** Завершите исходный процесс, затем вызовите
`start_session` на том же хосте, под тем же пользователем и в том же каталоге:

```json
{
  "command_id": "handoff-1",
  "agent_type": "claude",
  "host": "local",
  "cwd": "/home/user/project",
  "resume_session_id": "bf93b17c-f870-4822-a59e-fdb58daaa208",
  "prompt": "Прочитай историю и скажи, на чём мы остановились."
}
```

`resume_session_id` — полный нативный UUID из CLI или `native_session_id` прежнего
воркера, не `ses_…`. Claude и OMP используют `--resume`, Codex — `thread/resume`
и временный MCP `agentmgr_worker` для связи с управляющим. Cline и Hermes этот
параметр не принимают. Без него запускается новая сессия.
Обновите MCP, менеджер и supervisor перед использованием. Новый `session_id`
и `run_id` подтверждают приём команды, а не восстановление: дождитесь `session.ready`
с исходным UUID или ошибки запуска. Старые события agentmgr не переигрываются.
Supervisor блокирует повторный захват известного ему UUID, но не видит отдельный
терминал. Перед возвращением в терминал вызовите `close_session` и дождитесь
`session.exited`. Для продолжения открытого воркера используйте `send_message`.

**Статистика сессий.** `list_sessions` и `get_session` показывают у каждой сессии поле `usage`: текущую
модель, токены всего и по моделям (вход без кэша, выход, чтение и запись кэша, рассуждения) и субагентов
(тип, модель, статус, токены). Токены субагентов входят в итог; у субагентов OMP известен только их общий
итог. Данные берутся из протокола агента (Claude — `modelUsage` и события задач; OMP — `message_end` и прогресс
инструмента `task`; Codex — `thread/tokenUsage/updated` и `subAgentActivity`; Hermes — `usage` ответа
ACP `session/prompt`; Cline токены по ACP не сообщает). Супервизор отправляет снимок
не чаще раза в 5 с и перед концом run; менеджер хранит последний снимок, в журнал событий он не попадает.
Стоимость не считается.

**Квота подписок.** `get_quota` опрашивает каждый хост: `omp usage --json` (все аккаунты, с которыми
залогинен OMP) и `account/rateLimits/read` короткоживущего `codex app-server` (логин Codex CLI). Для каждого
окна — процент использования и время сброса. Email, идентификаторы аккаунтов и тексты ошибок авторизации
отбрасываются. Квоту подписки Claude Code вне OMP программно получить нельзя.

## Как устроено

- **Вопросы.** OMP-воркер получает host-tool `ask_controller` (RPC `set_host_tools`); Codex-воркер —
  dynamic tool `ask_controller` (`thread/start{dynamicTools}`, нужен `experimentalApi`); Claude-воркер —
  MCP-инструмент `ask_controller` из `agentmgr worker-tools`; Hermes-воркер — он же, переданный в ACP
  `session/new{mcpServers}`. У Cline вопросов нет (сессионные MCP-серверы он игнорирует): вопрос — последнее
  сообщение хода. Собственный `request_user_input` Codex
  тоже становится вопросом. Интерактивные UI-запросы OMP
  (`select/input/editor` → вопрос, `confirm` → разрешение) тоже доставляются.
- **Разрешения.** Claude: штатный хук `PermissionRequest`; Codex: запросы `item/commandExecution|fileChange|
  permissions/requestApproval` и `mcpServer/elicitation/request`; OMP: `confirm`; Cline и Hermes: ACP
  `session/request_permission` (выбирается только `allow_once`/`reject_once`, никогда «always»). Всё это →
  `permission.required`; решение принимает только управляющий агент (`resolve_permission`).
  Политику прав (что вообще спрашивать) задаёт конфиг самого агента в проекте/`~/.codex`/`.claude`.
  По умолчанию ответ разовый. Если Claude предложил `options`, после явного согласия пользователя
  на конкретное изменение и место сохранения передайте `allow: true` и `option` с ID из этого запроса.
  Claude сам применит выбранное правило. При отказе `option` недопустим.
  Без `claude_permission_mode` используется режим `claude -p`, который может отличаться от терминала.
  Чтобы выбрать тот же режим, укажите, например, `"claude_permission_mode": "auto"` в конфиге
  на хосте воркера. Это включает штатную автоматическую оценку Claude для новых воркеров на этом хосте.
  Также доступны `manual`, `acceptEdits`, `plan`, `dontAsk` (при поддержке установленным CLI).
  Если хук отключён политикой Claude, запросы через него не поступают.
  Внимание: если в `~/.codex/config.toml` стоит `approvals_reviewer = "auto_review"`, Codex одобряет
  запросы своим ревьюером и они до управляющего не доходят; чтобы их получать, задайте в конфиге
  agentmgr `"codex_args": ["-c", "approvals_reviewer=\"user\""]`.
- **Конец выполнения.** OMP: `prompt_result{status, sessionSettled:true}` (учитывает продолжения и
  подагентов). Claude: кадр `result`. Codex: `turn/completed`; сообщения в очереди (`send_message` во время хода)
  запускают следующий ход того же выполнения, поэтому выполнение завершается один раз. Cline и Hermes: ответ
  на `session/prompt` со `stopReason`, очередь — как у Codex. `task.completed` — только по явному `report_task_complete`;
  иначе итог поручения `unknown`.
- **Сбои.** supervisor видит выход процесса (`agent.crashed` + `run.failed`, exit code/signal);
  watchdog (отдельная горутина, только таймстемпы): `session.start_failed` по startup-deadline,
  `run.stalled` (подозрение) по отсутствию прогресса — ожидание ввода таймер не запускает, активный
  инструмент имеет отдельный deadline; `agent.unresponsive` по probe (OMP `get_state`, Codex `thread/read`).
  Потеря связи с хостом → `agent.unreachable` (состояние процессов неизвестно), после
  переподключения — сверка snapshot → `agent.recovered` либо `agent.crashed{supervisor_restarted}`.
- **Доставка.** Событие сначала пишется в SQLite, потом уходит в SSE. Receiver: значимые события —
  сообщение с `attribution: "agent"` (`followUp` + `triggerTurn`: idle — новый ход, busy — после
  текущего), служебные (`session.starting`, `run.started`, `session.ready`, `*.resolved`) — только ack.
  Ack — после появления события в истории сессии, префиксом; replay распознаётся по `event_id`.
  Пропуск истории → `stream.gap` со snapshot. Недоступность менеджера > 45 s → одно локальное
  сообщение и одно — о восстановлении.

## Ограничения

- Один управляющий: любой, кто подключён к сокету менеджера, — управляющий (доступ = права 0600).
- Локальный supervisor встроен в менеджер: **рестарт менеджера завершает локальных воркеров** (о них
  приходит честный `agent.crashed{supervisor_restarted}`). Воркеры на удалённых хостах рестарт менеджера переживают.
  Рестарт supervisor'а завершает его воркеров (`KillMode=control-group`).
- Журнал supervisor'а в памяти: события хоста, не подтверждённые менеджером, теряются при рестарте
  supervisor'а (вместе с воркерами).
- Codex: если процесс `codex app-server` убит `kill -9`, запущенная им в песочнице команда может
  доработать сама (она в своей сессии); штатное закрытие такого не оставляет.
- Claude: `probe` не поддерживается (зависание определяется только по deadline фазы), `steer` — нет.
- Cline и Hermes (ACP): `probe` и `steer` не поддерживаются; у Cline нет вопросов, `report_task_complete`
  и учёта токенов; Hermes сам отказывает в разрешении через 60 с, а вопрос ждёт не дольше 300 с.
  Подробности и проверенные версии — [docs/acp-workers.md](docs/acp-workers.md).
- Удалённые хосты: только Linux с `systemd --user`. Новый хост подключается без рестарта менеджера,
  удалённый или изменённый — после рестарта.

## Разработка

```bash
make test   # go test -race ./... + bun test (receiver)
make lint
```
