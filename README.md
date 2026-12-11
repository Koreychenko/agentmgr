# agentmgr — менеджер фоновых агентов (прототип)

Главная сессия OMP запускает фоновые сессии OMP и Claude Code (локально или на Rainbow) через MCP и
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
                     └─ claude -p stream-json     └─ claude -p stream-json (+ worker-tools MCP)
```

## Установка

```bash
make install-local     # менеджер как systemd --user сервис, MCP `agentmgr` в ~/.omp/agent/mcp.json
                       # (остальные серверы сохраняются, бэкап mcp.json.bak-agentmgr),
                       # receiver в ~/.omp/agent/extensions/
make install-remote    # supervisor на Rainbow (REMOTE=rainbow по умолчанию)
```

Receiver подхватывается **новыми** сессиями OMP; уже открытые сессии не перезапускаются.
Конфиг (необязательно): `~/.config/agentmgr/config.json`, например
`{"hosts":{"rainbow":{"kind":"ssh","ssh_target":"rainbow"}},"timeouts":{"host_loss":"45s"}}`.
Хосты по умолчанию: `local` и `rainbow`.

## MCP-инструменты

`start_session`, `list_sessions`, `get_session`, `send_message`, `answer_question`, `resolve_permission`,
`interrupt_run`, `close_session`, `get_result`, `get_events`. Все команды с побочными эффектами
идемпотентны по `command_id` (повтор → прежний исход, другой payload → `command_conflict`).
Ответ на закрытый/чужой/устаревший вопрос → `question_closed`; ответ и отзыв вопроса воркером решаются
одной атомарной транзакцией SQLite.

## Как устроено

- **Вопросы.** OMP-воркер получает host-tool `ask_controller` (RPC `set_host_tools`); Claude-воркер —
  MCP-инструмент `ask_controller` из `agentmgr worker-tools`. Интерактивные UI-запросы OMP
  (`select/input/editor` → вопрос, `confirm` → разрешение) тоже доставляются.
- **Разрешения Claude** идут через `--permission-prompt-tool` → `permission.required`; решение принимает
  только управляющий агент (`resolve_permission`), ничего не подтверждается автоматически.
- **Конец выполнения.** OMP: `prompt_result{status, sessionSettled:true}` (учитывает продолжения и
  подагентов). Claude: кадр `result`. `task.completed` — только по явному `report_task_complete`;
  иначе итог поручения `unknown`.
- **Сбои.** supervisor видит выход процесса (`agent.crashed` + `run.failed`, exit code/signal);
  watchdog (отдельная горутина, только таймстемпы): `session.start_failed` по startup-deadline,
  `run.stalled` (подозрение) по отсутствию прогресса — ожидание ввода таймер не запускает, активный
  инструмент имеет отдельный deadline; `agent.unresponsive` по `get_state`-probe (только OMP).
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
- Claude: `probe` не поддерживается (зависание определяется только по deadline фазы), `steer` — нет.
- На Rainbow `Linger=no`: без активной сессии пользователя `systemd --user` (и supervisor) может
  остановиться — при необходимости `loginctl enable-linger`.

## Разработка

```bash
make test   # go test -race ./... + bun test (receiver)
make lint
```
