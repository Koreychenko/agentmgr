# Agent Manager — дизайн реализации

Источник требований: `~/Obsidian/Knowledge/Domains/Common/Agent Manager Specification.md` (далее «спека»). Этот документ не повторяет спеку, а фиксирует, *как* её реализуем. Всё, что в спеке названо обязательным (семантика MCP, A2S, модель состояний, надёжность, приёмочные сценарии), остаётся обязательным, **кроме отличий из раздела «Отличия от спеки» ниже**.

## 0. Отличия от спеки (решения пользователя, 2026-12-11)

1. **Одна управляющая сессия.** Есть ровно один управляющий — главный OMP, подключённый по MCP. Он видит все сессии и все события. Нет разделения на нескольких получателей, нет привязки по `controller_id`, нет изоляции между управляющими. Из приёмки убираются сценарии 6 (два получателя) и 15 (позднее событие после смены главной сессии); требования спеки §6 про аутентифицированную привязку получателя и §11 про изоляцию получателей не реализуются. Доступ к менеджеру защищён правами unix socket (0600, только текущий пользователь).
2. **Явное закрытие сессии.** Добавляется MCP-команда `close_session(session_id, command_id)`: корректно завершает worker, публикует `session.exited`, освобождает `cwd`. Никаких автоматических закрытий и таймаутов простоя: сессия живёт, пока управляющий её не закроет. Каталог считается занятым до `close_session`.

## 1. Зачем

Главная интерактивная сессия OMP должна раздавать работу фоновым сессиям OMP и Claude Code (локально и на Rainbow) и получать от них результаты, вопросы, запросы разрешений и сбои — в ту же сессию, автоматически, без polling'а моделью и без tmux/терминального scraping. Agent Deck решал это через терминалы; здесь нужна система вокруг жизненного цикла агента.

Успех: все приёмочные сценарии спеки пройдены с реальными OMP и Claude Code, локально и на Rainbow, с отчётом.

## 2. Цели / не-цели / анти-цели

- **Цели:** см. спеку §1, §4–§12 с поправками §0.
- **Не-цели:** спека §2 (UI, tmux, авто-retry, `--resume`-копии, bypass permissions, миграция рабочих сессий).
- **Анти-цели** (провал, даже если «работает»):
  - событие worker'а попало в главный OMP как слова пользователя или как разрешение;
  - разрешение/вопрос подтверждены автоматически;
  - «готово» объявлено по тишине, по окончанию одного ответа или по exit code 0;
  - дубль хода главного OMP при replay;
  - молчаливая потеря событий или ложное «всё наблюдалось непрерывно» после рестарта.

## 3. Ограничения окружения (проверено 2026-12-11)

- Локально: Go 1.26.2, OMP 18.6.1 (пользователь обновит до версии Rainbow), Claude Code 2.1.346.
- Rainbow (`ssh rainbow`, x86_64): OMP 19.5.0, Claude Code 2.1.346, бинарники в `~/.local/bin`, `systemd --user` работает, **Go нет** — поставляем статически собранный бинарник (`CGO_ENABLED=0`).
- OMP-расширения грузятся из `~/.omp/agent/extensions/*.{ts,js,mjs}`; MCP-серверы — из `~/.omp/agent/mcp.json` (сейчас там `agentdeck`, его не трогаем).
- Главный OMP работает только локально.
- Agent Deck и его инфраструктура продолжают работать параллельно до завершения приёмки.

## 4. Подходы (архитектура размещения)

Рассматривались:

- **А. Менеджер локально (рядом с главным OMP), на каждом хосте — supervisor-демон; связь менеджер↔supervisor по SSH.** *Выбран пользователем.* Главный OMP ходит к менеджеру без сети; потеря Rainbow естественно даёт `agent.unreachable`; workers на Rainbow переживают разрыв SSH и сон ноутбука, т.к. их держит удалённый supervisor.
- **Б. Менеджер на Rainbow.** Переживает закрытие ноутбука, но локальным запускам нужен ещё и локальный supervisor, а receiver зависит от сети. Отклонён.
- **В. Без supervisor'а, менеджер сам держит процессы по SSH.** Нарушает требование спеки «supervisor остаётся на удалённом хосте, а не исчезает вместе с SSH-соединением». Отклонён.

## 5. Компоненты

Один Go-модуль, один бинарник `agentmgr` с подкомандами, плюс TS-расширение для OMP.

```text
главный OMP (локально)
 ├─ MCP stdio: `agentmgr mcp`  ──unix socket──┐
 └─ receiver ext (TS) ──HTTP/SSE+ack (unix)───┤
                                              ▼
                               `agentmgr manager` (systemd --user, локально)
                               SQLite журнал/состояние
                                  │ unix socket            │ ssh rainbow `agentmgr supervisor attach`
                                  ▼                        ▼
                    `agentmgr supervisor` (локально)   `agentmgr supervisor` (Rainbow, systemd --user)
                       ├─ OMP adapter → omp --mode rpc(-ui)
                       └─ Claude adapter → claude (SDK/stream-json + hooks)
```

### 5.1 `agentmgr manager` — менеджер
- Долгоживущий демон, `systemd --user` unit на локальной машине.
- Слушает unix socket `$XDG_RUNTIME_DIR/agentmgr/manager.sock` (права 0600). Поверх него HTTP: внутренний API для MCP-шима, SSE-поток A2S, ack, регистрация receiver.
- Хранилище: SQLite (`modernc.org/sqlite`, без CGO), WAL. Таблицы: sessions, runs, questions, permissions, commands (идемпотентность: `command_id` + хеш payload + исход), events (append-only, один глобальный `sequence`), cursor/ack receiver'а.
- Правило «сначала записать, потом отправить»: событие отдаётся в SSE только после commit.
- Подключения к supervisor'ам: локальный — unix socket; Rainbow — дочерний процесс `ssh rainbow ~/.local/bin/agentmgr supervisor attach`, который мостит stdio к сокету удалённого supervisor'а. Протокол — JSON-строки (JSONL) запрос/ответ + поток событий с `generation` и seq supervisor'а для догона после разрыва.

### 5.2 `agentmgr mcp` — MCP-шим (stdio)
- Прописывается в `~/.omp/agent/mcp.json` как отдельный сервер (`agentmgr`). Тонкий: транслирует MCP-методы (спека §6 + `close_session`) во внутренний API менеджера. MCP SDK: `github.com/modelcontextprotocol/go-sdk`.
- Привязки к получателю нет (см. §0): любой клиент сокета — управляющий.

### 5.3 `agentmgr supervisor` — supervisor хоста
- Один демон на хост (`systemd --user`), не по сервису на сессию. Unix socket `$XDG_RUNTIME_DIR/agentmgr/supervisor.sock`.
- Запускает worker'ы как свои дочерние процессы (отдельная process group), фиксирует PID + start time (защита от повторного использования PID), exit code/signal.
- Собственный журнал (SQLite) событий адаптеров с локальным seq — чтобы при обрыве SSH менеджер догнал пропущенное, а не терял.
- Watchdog в отдельной горутине, независимой от чтения stdout адаптера: startup deadline, проверка отклика (для OMP — `get_state` RPC, для Claude — см. §6.2), deadline фазы. Ожидание ввода/разрешения исключено из таймера прогресса; долгий инструмент (есть открытый tool call) — не «stalled» до отдельного deadline инструмента.
- Heartbeat к менеджеру. Менеджер, не получив heartbeat в срок, публикует `agent.unreachable` для всех сессий хоста (состояние процессов — unknown), после переподключения — сверка snapshot'а и `agent.recovered`.
- Рестарт менеджера не трогает workers: они принадлежат supervisor'у. Рестарт supervisor'а убивает его workers (дети) — это документированная граница гарантии; менеджер видит потерю и публикует `agent.crashed`/`agent.unreachable` честно. Auto-restart workers — нет.
- Несколько сессий могут работать в одном `cwd` одновременно (например, каждая в своём git worktree по указанию управляющего); менеджер это не ограничивает. *(Изменено 2026-12-12 по решению пользователя: правило `cwd_busy` убрано.)*
- `close_session`: штатное завершение worker'а (OMP — `abort` + закрытие stdin, Claude — закрытие stdin), затем SIGTERM → SIGKILL по таймауту; итог — `session.exited` с причиной `closed_by_controller`. Активный run при закрытии получает `run.cancelled`.

### 5.4 Receiver — OMP-расширение (TypeScript)
- Файл `~/.omp/agent/extensions/agentmgr-receiver.ts` (устанавливается `agentmgr install-receiver`).
- На старте сессии подписывается на общий SSE-поток с последнего подтверждённого `sequence` (checkpoint хранит менеджер; ack двигает его). Перезапуск OMP или новая сессия OMP продолжает с того же checkpoint'а: неподтверждённые события будут доставлены заново.
- Доставка: событие форматируется как сообщение с явным источником (`attribution: "agent"`, префикс `[agentmgr event <type> <event_id>]`), отправляется штатным API: idle → новый ход, busy → очередь после текущего выполнения без прерывания. Точные опции (`sendMessage` + `triggerTurn` vs `sendUserMessage` + `deliverAs`) подтверждаются на шаге 1 реальным сценарием.
- Дедупликация: перед вставкой проверяет, нет ли уже `event_id` в истории сессии (persisted entry); ack отправляет после успешной вставки. Replay уже вставленного события → только ack, без нового хода.
- Агрегация: heartbeat'ы/token deltas не порождают ходов (менеджер их и не шлёт в A2S); повторяющиеся `agent.unresponsive` сворачиваются, первое и `agent.recovered` доставляются всегда.
- Потеря соединения с менеджером дольше порога → локальное сообщение в OMP «менеджер недоступен с T»; после восстановления — запрос snapshot'а и явное сообщение о периоде без наблюдения.

### 5.5 Кто решает вопросы и permissions
Главная модель OMP может сама ответить или разрешить через MCP в пределах своих полномочий, либо спросить пользователя (спека §4 п.7). «Не подтверждать автоматически» относится к менеджеру, supervisor'у и receiver'у: никто из них не отвечает сам и не применяет решение к другому `permission_id`. В событии `*.resolved` фиксируется, что решение пришло от управляющего через MCP.

## 6. Адаптеры

Общий интерфейс в Go: `Start`, `Send(message, policy)`, `Answer(question_id)`, `ResolvePermission`, `Interrupt`, `Probe` (отклик), поток нормализованных событий, `Capabilities()` с тремя значениями (`supported`/`unsupported`/`unknown`).

### 6.1 OMP
- Процесс `omp --mode rpc-ui` (или `rpc`, если вопросы/permissions там доставляются; выбрать на шаге 1) с `--cwd`. JSONL: `prompt`, `steer`, `follow_up`, `abort`, `get_state`; события сообщений/инструментов, `prompt_result`, `session_settled`, UI-запросы → `input.required`/`permission.required`.
- Конец выполнения — по `session_settled` с учётом отложенных продолжений и подагентов, а не по `agent_end`.
- Headless-режим, который сам отвечает default'ом, не используется.
- Если на шаге 1 окажется, что нативных вопросов/permissions в `rpc`/`rpc-ui` недостаточно, worker'у подключается тот же `agentmgr worker-tools` (MCP через `--config`-оверлей или worker-side extension) с `ask_controller`, а не сужается поддержка *(моё решение по аналогии со спекой §9 для Claude)*.

### 6.2 Claude Code
- Процесс `claude -p --input-format stream-json --output-format stream-json --verbose` с сохранением `session_id`; последовательные сообщения — в тот же процесс через stdin.
- Permissions: `--permission-prompt-tool` указывает на MCP-инструмент, который предоставляет supervisor (локальный MCP stdio-сервер `agentmgr worker-tools`, подключаемый worker'у через `--mcp-config`). Запрос блокируется до решения от главного OMP → `permission.required`.
- Вопросы: тот же MCP-сервер даёт worker'у инструмент `ask_controller(question)`, блокирующийся до ответа (§9 спеки: явный инструмент, если нативного недостаточно). Плюс hooks (`Stop`, `Notification`) для сигналов конца/ожидания.
- Конец выполнения — `result`-сообщение stream-json. `task.completed` — только через явный инструмент `report_task_complete`, иначе итог поручения `unknown`.
- Workspace trust для тестовых каталогов — не обходится; требует явного разрешения пользователя (как уже было в Agent Deck smoke).

## 7. Контракты

- **MCP**: методы и семантика — спека §6 плюс `close_session`. Ошибки — типизированные коды: `question_closed`, `stale_generation` (поколение процесса worker'а), `command_conflict`, `capability_unsupported`, `session_closed`, `host_unreachable`.
- **A2S envelope**: поля спеки §7 без `controller_id`.
- **A2S**: `schema_version = 1`. Большие результаты (> 16 КиБ, порог настраиваемый) — в событии усечённый текст + `result_ref`, полный — через `get_result`.
- **Retention**: события хранятся 14 дней или пока не подтверждены — что дольше; неподтверждённые вопросы/результаты не удаляются. Курсор старше retention → событие `stream.gap` + snapshot.
- **Пороги по умолчанию** (конфиг `~/.config/agentmgr/config.toml`): startup 60s, probe 30s, host heartbeat 10s / потеря 45s, фаза без прогресса 10 мин, инструмент 30 мин, reconnect backoff до 30s. Каждый порог покрыт тестом.

## 8. Тестирование

- Unit/property: машина состояний, идемпотентность, гонка answer vs close (одна атомарная транзакция SQLite), курсоры/gap.
- Интеграционные на fake-агенте (Go-бинарник, имитирующий OMP RPC и Claude stream-json): падение, зависание, долгий инструмент, ожидание ввода — сценарии 7, 8, 13, 14, 16–19 и `close_session`.
- E2E с реальными OMP/Claude в изолированных каталогах, локально и на Rainbow; отчёт `docs/e2e-report.md` с ограничениями. Аварии/рестарты — только над тестовыми компонентами.

## 9. Порядок работы

1. Capability matrix на реальных версиях (OMP rpc/rpc-ui, Claude stream-json + permission-prompt-tool + hooks, API расширений OMP, модель процессов MCP в OMP) → `docs/capabilities.md`.
2. Узкий сквозной путь: MCP `start_session` → локальный supervisor → OMP worker → событие → receiver → новый ход.
3. Claude-адаптер, вопросы, permissions, watchdog/bounded detection.
4. Rainbow: SSH attach, heartbeat, unreachable/recovered.
5. Персистентность/replay до прохождения всех сценариев (кроме 6 и 15).
6. Инструкции: установка (`agentmgr install` — units, mcp.json, receiver), эксплуатация, диагностика.

## 10. Оставлено исполнителю

Раскладка Go-пакетов, схема SQLite, точный формат внутреннего протокола manager↔supervisor, формат текста сообщения receiver'а в OMP — в рамках зафиксированного выше.
