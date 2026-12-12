# agentmgr — менеджер фоновых агентов (прототип)

Главная сессия OMP запускает фоновые сессии OMP, Claude Code и Codex (локально или на Rainbow) через MCP и
**автоматически** получает в ту же сессию их вопросы, запросы разрешений, результаты и сбои — без
polling'а и без tmux/scraping терминала.

Дизайн: `docs/superpowers/specs/2026-12-11-agent-manager-design.md`.

```text
главный OMP ── MCP stdio (`agentmgr mcp`) ─────┐
     └── receiver-extension ── SSE + ack ──────┤  unix socket 0600
                                               ▼
                         `agentmgr serve` (manager, SQLite, embedded local supervisor)
                               │ unix socket              │ ssh rainbow agentmgr supervisor attach
                               ▼                          ▼
                    local supervisor            `agentmgr supervisor` на Rainbow (systemd --user)
                     ├─ omp --mode rpc            ├─ omp --mode rpc
                     ├─ claude -p stream-json     ├─ claude -p stream-json (+ worker-tools MCP)
                     └─ codex app-server          └─ codex app-server
```

## Установка

```bash
make install-local     # бинарник в ~/.local/bin, менеджер как systemd --user сервис
make install-remote    # supervisor на Rainbow (REMOTE=rainbow по умолчанию)
```

Конфиг (необязательно): `~/.config/agentmgr/config.json`, например
`{"hosts":{"rainbow":{"kind":"ssh","ssh_target":"rainbow"}},"timeouts":{"host_loss":"45s"}}`.
Хосты по умолчанию: `local` и `rainbow`.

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
  Если раньше делали `make install-omp-global`, уберите `~/.omp/agent/extensions/agentmgr-receiver.ts`
  и запись `agentmgr` из `~/.omp/agent/mcp.json`, иначе инструменты будут дублироваться.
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
`interrupt_run`, `close_session`, `get_result`, `get_events`, `get_quota`. Все команды с побочными эффектами
идемпотентны по `command_id` (повтор → прежний исход, другой payload → `command_conflict`).
Ответ на закрытый/чужой/устаревший вопрос → `question_closed`; ответ и отзыв вопроса воркером решаются
одной атомарной транзакцией SQLite.

**Статистика сессий.** `list_sessions` и `get_session` показывают у каждой сессии поле `usage`: текущую
модель, токены всего и по моделям (вход без кэша, выход, чтение и запись кэша, рассуждения) и субагентов
(тип, модель, статус, токены). Токены субагентов входят в итог; у субагентов OMP известен только их общий
итог. Данные берутся из протокола агента (Claude — `modelUsage` и события задач; OMP — `message_end` и прогресс
инструмента `task`; Codex — `thread/tokenUsage/updated` и `subAgentActivity`). Супервизор отправляет снимок
не чаще раза в 5 с и перед концом run; менеджер хранит последний снимок, в журнал событий он не попадает.
Стоимость не считается.

**Квота подписок.** `get_quota` опрашивает каждый хост: `omp usage --json` (все аккаунты, с которыми
залогинен OMP) и `account/rateLimits/read` короткоживущего `codex app-server` (логин Codex CLI). Для каждого
окна — процент использования и время сброса. Email, идентификаторы аккаунтов и тексты ошибок авторизации
отбрасываются. Квоту подписки Claude Code вне OMP программно получить нельзя.

## Как устроено

- **Вопросы.** OMP-воркер получает host-tool `ask_controller` (RPC `set_host_tools`); Codex-воркер —
  dynamic tool `ask_controller` (`thread/start{dynamicTools}`, нужен `experimentalApi`); Claude-воркер —
  MCP-инструмент `ask_controller` из `agentmgr worker-tools`. Собственный `request_user_input` Codex
  тоже становится вопросом. Интерактивные UI-запросы OMP
  (`select/input/editor` → вопрос, `confirm` → разрешение) тоже доставляются.
- **Разрешения.** Claude: `--permission-prompt-tool`; Codex: запросы `item/commandExecution|fileChange|
  permissions/requestApproval` и `mcpServer/elicitation/request`; OMP: `confirm`. Всё это →
  `permission.required`; решение принимает только управляющий агент (`resolve_permission`).
  Политику прав (что вообще спрашивать) задаёт конфиг самого агента в проекте/`~/.codex`/`.claude`.
  Внимание: если в `~/.codex/config.toml` стоит `approvals_reviewer = "auto_review"`, Codex одобряет
  запросы своим ревьюером и они до управляющего не доходят; чтобы их получать, задайте в конфиге
  agentmgr `"codex_args": ["-c", "approvals_reviewer=\"user\""]`.
- **Конец выполнения.** OMP: `prompt_result{status, sessionSettled:true}` (учитывает продолжения и
  подагентов). Claude: кадр `result`. Codex: `turn/completed`; сообщения в очереди (`send_message` во время хода)
  запускают следующий ход того же выполнения, поэтому выполнение завершается один раз. `task.completed` — только по явному `report_task_complete`;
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

## Ограничения прототипа

- Один управляющий: любой, кто подключён к сокету менеджера, — управляющий (доступ = права 0600).
- Локальный supervisor встроен в менеджер: **рестарт менеджера завершает локальных воркеров** (о них
  приходит честный `agent.crashed{supervisor_restarted}`). Воркеры на Rainbow рестарт менеджера переживают.
  Рестарт supervisor'а завершает его воркеров (`KillMode=control-group`).
- Журнал supervisor'а в памяти: события хоста, не подтверждённые менеджером, теряются при рестарте
  supervisor'а (вместе с воркерами).
- Codex: если процесс `codex app-server` убит `kill -9`, запущенная им в песочнице команда может
  доработать сама (она в своей сессии); штатное закрытие такого не оставляет.
- Claude: `probe` не поддерживается (зависание определяется только по deadline фазы), `steer` — нет.
- На Rainbow `Linger=no`: без активной сессии пользователя `systemd --user` (и supervisor) может
  остановиться — при необходимости `loginctl enable-linger`.

## Разработка

```bash
make test   # go test -race ./... + bun test (receiver)
make lint
```
