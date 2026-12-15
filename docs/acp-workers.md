# Воркеры Cline, Hermes и OpenCode (ACP)

`agent_type: "cline"`, `agent_type: "hermes"` и `agent_type: "opencode"` запускают фоновые сессии через
[Agent Client Protocol](https://agentclientprotocol.com) (ACP v1): agentmgr — ACP-клиент, агент — дочерний
процесс, JSON-RPC 2.0 построчно по stdio. Общая часть — `internal/adapter/acp`, профили агентов —
`internal/adapter/cline`, `internal/adapter/hermes` и `internal/adapter/opencode`. OpenCode, в отличие от Cline и
Hermes, может быть и управляющей сессией (`agentmgr opencode`, см. README и раздел [OpenCode](#opencode)).

| | Cline | Hermes Agent | OpenCode |
|---|---|---|---|
| Команда | `cline --acp` (`cline_binary`, по умолчанию `cline`) | `hermes acp` (`hermes_binary`, по умолчанию `hermes`) | `opencode acp` (`opencode_binary`, по умолчанию `opencode`) |
| Проверенная версия | cline 3.0.76 | hermes-agent 0.19.0 (+ `agent-client-protocol` 0.9.0, `mcp` 1.26.0) | OpenCode 2.5.1 (только 2.x) |
| Запуск, текст, инструменты, результат | да | да | да |
| Разрешения (`permission.required`) | да | да (опасные команды и правки файлов) | да, по правилам `permissions` OpenCode |
| Вопросы (`ask_controller`) | **нет** | да, MCP-инструмент из `agentmgr worker-tools` | да: `worker-tools` (Code Mode) и собственный `question` OpenCode через `elicitation/create` |
| `report_task_complete` | **нет** | да | да |
| Продолжение (`send_message`) | да, новый ход той же сессии | да | да |
| Очередь сообщений во время хода | да (один run) | да (один run) | да (один run) |
| `steer` | **нет** | **нет** | да, `_session/steering` |
| Отмена (`interrupt_run`) | да | да | да |
| Сбой провайдера → `run.failed` | да | да | да, с именем ошибки и HTTP-статусом |
| Учёт токенов (`usage`) | **нет** (ACP-поток Cline их не содержит) | да, кумулятивно за сессию | да, по ходам (agentmgr суммирует) |
| Восстановление (`resume_session_id`) | да, `session/load` по ID Cline (`…_cli`) | да, `session/load` по UUID; загруженная сессия сверяется с `_meta.hermes.sessionProvenance.acpSessionId` | да, `session/resume` по `ses_…` OpenCode |
| Ручной перехват (README, «Manual takeover») | `cline --id <id>` | `hermes --resume <uuid>` | `opencode --standalone -s <ses_…>` |
| `probe` | **нет** (в ACP нет ping) | **нет** | **нет** |

Неподдерживаемые возможности объявлены в `capabilities` события `session.ready` (`unsupported`), `steer`
возвращает `capability_unsupported`.

## Источники

ACP:
[overview](https://agentclientprotocol.com/protocol/overview),
[initialization](https://agentclientprotocol.com/protocol/initialization),
[session setup](https://agentclientprotocol.com/protocol/session-setup),
[prompt turn](https://agentclientprotocol.com/protocol/prompt-turn),
[tool calls](https://agentclientprotocol.com/protocol/tool-calls),
[session modes](https://agentclientprotocol.com/protocol/session-modes),
[config options](https://agentclientprotocol.com/protocol/session-config-options),
[schema](https://agentclientprotocol.com/protocol/schema).

Cline:
[CLI overview](https://docs.cline.bot/cline-cli/overview),
[ACP](https://docs.cline.bot/usage/acp.md),
[CLI reference](https://docs.cline.bot/cli/cli-reference.md),
[auto-approve](https://docs.cline.bot/features/auto-approve.md),
[конфигурация](https://docs.cline.bot/getting-started/config.md),
[установка](https://docs.cline.bot/getting-started/installing-cline.md).

Hermes Agent (`https://hermes-agent.nousresearch.com/docs/` перенаправляет на `hermesagent.com/docs`):
[ACP](https://hermesagent.com/docs/user-guide/features/acp),
[ACP internals](https://hermesagent.com/docs/developer-guide/acp-internals),
[security / approvals](https://hermesagent.com/docs/user-guide/security),
[переменные окружения](https://hermesagent.com/docs/reference/environment-variables).

OpenCode (репозиторий [anomalyco/opencode](https://github.com/anomalyco/opencode), бывший `sst/opencode`):
релиз [v2.5.1](https://github.com/anomalyco/opencode/releases/tag/v2.5.1) — последний стабильный на 2026-12-14
(не prerelease, опубликован 2026-12-09); архив `opencode-linux-x64` сверен с `SHA256SUMS` и digest'ом
ассета GitHub (`44fb9fb3…1def`), `gh attestation verify` — успешно. Документация — в том же теге,
`services/site/src/docs/content/`: [CLI](https://github.com/anomalyco/opencode/blob/v2.5.1/services/site/src/docs/content/cli/commands.mdx),
[конфигурация](https://github.com/anomalyco/opencode/blob/v2.5.1/services/site/src/docs/content/config.mdx),
[разрешения](https://github.com/anomalyco/opencode/blob/v2.5.1/services/site/src/docs/content/permissions.mdx),
[MCP-серверы](https://github.com/anomalyco/opencode/blob/v2.5.1/services/site/src/docs/content/mcp-servers.mdx),
[инструкции](https://github.com/anomalyco/opencode/blob/v2.5.1/services/site/src/docs/content/instructions.mdx);
ACP-сервер — `packages/cli/src/acp/`, HTTP API и схема событий — `packages/server/src/handlers/session.ts`,
`packages/schema/src/session-event.ts`, `packages/schema/src/session-inbox.ts`. ACP SDK 1.6.0
(`@agentclientprotocol/sdk`) — для `elicitation/create` и `$/cancel_request`.

## Протокол со стороны agentmgr

1. `initialize{protocolVersion: 1, clientCapabilities: {fs: {readTextFile: false, writeTextFile: false},
   terminal: false}}` — клиент не предлагает ни файловую систему, ни терминал, поэтому агент выполняет
   инструменты сам и спрашивает согласие через `session/request_permission`. Встречные `fs/*`, `terminal/*`
   и любые другие запросы агента получают ошибку `-32601`. Версия протокола, отличная от 1, — ошибка запуска.
2. `session/new{cwd, mcpServers}`. Для Hermes в `mcpServers` передаётся
   `agentmgr worker-tools --session … --socket …` (только `ask_controller` и
   `report_task_complete`). Если агент сообщает булеву опцию `auto_approve = true` (так её называет Cline),
   agentmgr выключает её для сессии `session/set_config_option`; не получилось — запуск не удался.
   `auth_required` (`-32000`) превращается в ошибку запуска с подсказкой, как залогиниться.
3. Каждый ход — запрос `session/prompt`; ответ приходит в конце хода со `stopReason`:
   `end_turn` → `run.completed` (результат — последнее сообщение агента: текст `agent_message_chunk` после
   последнего вызова инструмента), `cancelled` → `run.cancelled`, `max_tokens` / `max_turn_requests` /
   `refusal` и JSON-RPC ошибка → `run.failed`. Сообщения, присланные во время хода, ждут его конца и идут
   одним следующим ходом того же выполнения; если ход упал, выполнение завершается `run.failed` с пометкой,
   сколько сообщений не доставлено.
   Первый промпт предваряется инструкцией воркера (с инструментами контроллера или, для Cline, — «задайте
   вопрос последним сообщением и закончите ход»).
4. `session/update`: `tool_call` / `tool_call_update` → начало и конец инструмента (для watchdog'а),
   остальное — признак активности. `usage_update` (заполненность контекста) в учёт токенов не идёт.
5. `session/request_permission` → `permission.required` (действие — `kind: title` вызова, вход — `rawInput`,
   варианты — названия опций). **Решение принимает только управляющий:** «разрешить» выбирает опцию ровно
   вида `allow_once`, «запретить» — `reject_once`; опции `allow_always`/`reject_always` (и
   `allow_session` Hermes) не выбираются никогда. Если нужной одноразовой опции нет, отправляется исход
   `cancelled` (агент не считает его согласием), а на «разрешить» управляющий получает ошибку.
   Причина отказа (`message`) по ACP не передаётся.
6. `interrupt_run` → уведомление `session/cancel`; все открытые запросы разрешений закрываются
   (`permission.resolved` от воркера) и получают исход `cancelled`, очередь сообщений сбрасывается. Запросы
   разрешений, пришедшие после прерывания, сразу получают `cancelled` и до управляющего не доходят.
   Сообщение, присланное после `interrupt_run`, не теряется: оно запускает следующий ход вместо прерванного,
   и выполнение завершается один раз. Отправка промпта и `session/cancel` упорядочены, поэтому прерывание
   между ходами одного выполнения не пропадает.
   Известное (не новое) поведение supervisor'а: `send_message` во время хода сразу переключает сессию на
   новый `run_id`, поэтому у предыдущего выполнения, продолженного очередью (или прерванного и продолженного
   сообщением), терминального события нет и его запись остаётся «running» — так же, как у Codex.
7. `close_session` → отмена хода и закрытие stdin (агенты завершаются по EOF).
8. Только для профилей, которые это включают (сейчас OpenCode): клиент объявляет `elicitation.form` и
   `_meta["opencode/child-session-updates"]`; `elicitation/create` (форма) превращается в вопросы,
   `$/cancel_request` от агента закрывает соответствующий вопрос или разрешение (`question.resolved` /
   `permission.resolved` от воркера) и получает ошибку `-32800`; `steer` во время хода идёт через
   `_session/steering`; `resume_session_id` — через `session/resume` (без переигрывания истории).

## Cline

- Учётные данные обязательны уже для `session/new`: ACP-режим принимает вход через Cline / ClinePass /
  подписку ChatGPT или `CLINE_API_KEY` в окружении supervisor'а (с `CLINE_PROVIDER`, если провайдер не
  облако Cline). Ключ, сохранённый `cline auth` для стороннего провайдера, без переменных окружения ACP-сессию
  не открывает (проверено с `openai-compatible`). Без них старт падает с `Authentication required` и
  подсказкой. Важно: `CLINE_API_KEY` без `CLINE_PROVIDER` отправляет запросы в облако Cline.
- Разрешения: `allow_once` / `allow_always` / `reject_once`. Отклонённый вызов модель видит как
  «User rejected the tool call».
- `--auto-approve` и `--yolo` не передаются; опция сессии `auto_approve` по умолчанию `false`
  и принудительно выключается, если включена.
- **Вопросы и `report_task_complete` не поддерживаются.** Cline игнорирует `mcpServers` из `session/new`;
  MCP-серверы живут в общем фоновом процессе Cline (hub), который переиспользуется всеми сессиями и
  стартует с окружением первой из них, а даже для MCP-инструментов Cline запрашивает разрешение
  (`autoApprove` из настроек MCP в ACP не действует). Сессионные инструменты контроллера так не подключить.
  Воркер получает инструкцию задавать вопрос последним сообщением хода; ответ управляющий шлёт `send_message`.
- **Скрытые сбои.** Если провайдер отвечает ошибкой авторизации, Cline пишет её только в свой журнал сессии и
  завершает ход `end_turn` без вывода; agentmgr считает пустой ход сбоем (`run.failed`). Ошибки HTTP 5xx
  приходят как JSON-RPC ошибка `session/prompt`.
- Учёт токенов недоступен: в ACP-потоке Cline нет `usage`.
- Фоновый hub Cline (`~/.cline/data/locks/hub/`) переживает ACP-процесс и не входит в его группу процессов —
  agentmgr его не завершает, это общий демон Cline пользователя.

## Hermes Agent

- Нужны extras `hermes-agent[acp]` (иначе `hermes acp` завершается «ACP dependencies not installed») и
  `hermes-agent[mcp]` (иначе `mcpServers` молча не регистрируются и вопросов не будет).
- Провайдер берётся из конфигурации Hermes пользователя (`$HERMES_HOME`, по умолчанию `~/.hermes`). Без него
  `session/new` отвечает «No LLM provider configured», старт падает с подсказкой `hermes model`.
- Разрешения: опасные команды (`allow_once` / `allow_session` / `allow_always` / `deny` / `deny_always`) и
  правки файлов в режиме по умолчанию (`allow_once` / `deny`). **Hermes сам отказывает через 60 с** — после
  этого agentmgr закрывает запрос (`permission.resolved` от воркера), поздний ответ отклоняется
  `question_closed`. Что считать опасным, решает `approvals.mode` в конфиге Hermes; `approvals.mode: off`
  (как и `--yolo`) отключает вопросы — agentmgr такой конфиг не меняет и не проверяет, но убирает
  `HERMES_YOLO_MODE` из окружения воркера.
- Вопросы — MCP-инструмент `mcp__agentmgr__ask_controller`; ограничение Hermes на вызов MCP-инструмента —
  300 с, дольше ответ ждать нельзя.
- Учёт токенов — `usage` в ответе `session/prompt` (нестабильное поле ACP); Hermes считает его за всю сессию,
  поэтому agentmgr заменяет снимок, а не суммирует. Модель — `models.currentModelId` из `session/new`
  (например `custom:<model>`).
- Сбой провайдера Hermes оформляет обычным `end_turn` с собственным сообщением
  («API call failed after N retries: …», «Billing or credits exhausted: …»); такие ходы — `run.failed`.
  Исключение внутри агента («Error: …») распознать надёжно нельзя — придёт как `run.completed` с этим текстом.
- После отмены Hermes склеивает прерванный промпт со следующим.
- `steer` не поддерживается: `/steer` отвечает служебным сообщением внутри текущего хода, а в гонке с концом
  хода ставит текст во внутреннюю очередь Hermes.

## OpenCode

Поддерживается только OpenCode 2.x; проверено на 2.5.1. OpenCode 1.x не поддерживается.

**Воркер** (`opencode acp`). `opencode acp` поднимает собственный приватный сервер (`serve --stdio`,
связан с ACP-процессом); фоновый сервис OpenCode (`opencode serve --service`, `~/.local/state/opencode/service.json`)
не используется и не запускается. Процессы живут в группе процессов воркера и завершаются вместе с ним,
в том числе после `SIGKILL`.

- Учётные данные и провайдер — из конфигурации OpenCode пользователя supervisor'а. Ошибка авторизации
  (`-32000`) — ошибка запуска с подсказкой `opencode auth login`.
- ID сессии — собственный формат OpenCode: `ses_`, 12 шестнадцатеричных цифр времени и 14 символов base62
  (`^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$`). `resume_session_id` проверяется по этому формату, а не как UUID;
  ID agentmgr (`ses_<uuid>`) отклоняются. `session/resume` не переигрывает историю; неизвестный ID или другой
  `cwd` — ошибка `-32602`, запуск не удаётся.
- Модель — из `configOptions` (`model`), поля `models` в ответе `session/new` у OpenCode нет.
- Разрешения: опции `once` / `always` / `reject` (виды `allow_once` / `allow_always` / `reject_once`);
  выбираются только одноразовые. По умолчанию OpenCode ничего не спрашивает (всё разрешено); спрашивать
  его заставляют правила `permissions` с `"effect": "ask"` в его конфигурации — agentmgr их не меняет.
  **Отказ завершает ход OpenCode** (`stopReason: cancelled`): agentmgr сообщает `run.completed` с пометкой, что
  ход закончился из-за отказа, а причину по ACP передать нельзя; `send_message` продолжает работу.
- Вопросы. MCP-серверы сессии OpenCode 2.x регистрирует как инструменты Code Mode: модель вызывает
  `ask_controller` и `report_task_complete` внутри своего инструмента `execute`
  (`await tools.agentmgr.ask_controller({...})`); инструкция воркера это не меняет. Собственный
  инструмент `question` работает, только если клиент объявил `elicitation.form` (иначе OpenCode отменяет форму
  и велит модели продолжать сама): каждое поле — отдельный вопрос (поля `q0…qN`, свободный ответ — `qN_custom`),
  поддерживаются строки с вариантами, множественный выбор, да/нет, числа с диапазоном; неподходящий ответ
  принимается, и поле спрашивается заново с объяснением. Форма другого вида (URL, вложенные схемы) получает
  `decline`. Когда все поля отвечены, OpenCode получает `accept` с ответами.
- Фоновые субагенты (`task`) переживают ход родителя. Их запросы разрешений и вопросы приходят с ID корневой
  сессии и доставляются как обычно. agentmgr подписывается на `opencode/session/child_update` и, если ход
  родителя закончился, пока субагенты работают, держит выполнение открытым; когда последний завершается,
  отправляет ход «[agentmgr] Your background subagents have finished…», и результат выполнения — ответ на него.
  Открытые запросы субагентов при конце хода родителя не закрываются. `interrupt_run` в это время завершает
  выполнение `run.cancelled`, но сами субагенты по ACP не останавливаются — до закрытия воркера. Если OpenCode
  не пришлёт итоговый статус субагента, выполнение ждёт до `interrupt_run`.
- `steer`: `_session/steering` (`outcome: injected`), не дольше 10 с; если ход уже закончился
  (`promptRequired`), текст запускает следующий ход. Если ход закончился между проверкой OpenCode и вставкой,
  OpenCode отвечает `injected`, но оставляет текст в своей очереди до следующего сообщения — по ACP это не видно. Результат выполнения — последнее сообщение агента (по `messageId`).
- Токены: `usage` ответа `session/prompt` — за ход, вход без кэша; agentmgr суммирует ходы воркера. Ходы
  субагентов и история до восстановления в сумму не входят.
- Сбой провайдера — JSON-RPC ошибка `-32603` с `{errorName, status}`; в `run.failed`:
  `Internal error [provider.internal, HTTP 500] (code -32603)`.
- Ответ на вопрос `websearch.provider` OpenCode сам сохраняет как свою настройку веб-поиска.

**Управляющая сессия** (`agentmgr opencode [mini] [аргументы]`). agentmgr запускает приватный
`opencode serve --hostname 127.0.0.1 --port 0` с паролем `OPENCODE_PASSWORD` (Basic-аутентификация
`opencode:<пароль>`, без него сервер отвечает 401), адрес берётся из строки `server listening on …`.
Обычный интерфейс подключается к нему через `--server`; фоновый сервис OpenCode не запускается, файл
регистрации не пишется. В `OPENCODE_CONFIG_CONTENT` сервера (у интерфейса этой переменной нет) добавляются
`mcp.servers.agentmgr` (`agentmgr mcp -socket …`, `codemode: false`), путь к инструкциям управляющего
(`~/.cache/agentmgr/opencode-instructions.md`) в `instructions` и правило
`{"action":"agentmgr_*","resource":"*","effect":"allow"}` последним в `permissions`. Ваши собственные
`instructions`, `permissions` и MCP-серверы из файлов конфигурации и из `OPENCODE_CONFIG_CONTENT` сохраняются.

Мост (`internal/opencodectl`) — второй клиент того же сервера:

- `GET /api/event` (SSE) — откуда он узнаёт целевую сессию: `session.created` и `session.forked` корневой
  сессии, `session.inbox.enqueued` пользовательского сообщения без метаданных agentmgr, `session.viewed`
  (интерфейс сообщает о просмотре сессии). Сессии с `parentID` (субагенты) пропускаются. `-s <id>` задаёт
  цель сразу; `-c` agentmgr сам превращает в `--session` последней корневой сессии каталога (как это делает
  OpenCode: `GET /api/session?directory=…&parentID=null&order=desc&limit=1`).
- `POST /api/session/:id/prompt {id, text, delivery: "queue", metadata: {agentmgr: …}}` — события ставятся в
  очередь сессии; OpenCode начинает с ними ход, когда агент свободен, и не прерывает идущий. `id` — ID
  сообщения в формате OpenCode (`msg_` + 12 hex + 14 base62, возрастающий): повтор того же запроса не создаёт
  дубль. Пока сообщение не доставлено (`session.inbox.delivered`), следующее не отправляется — пришедшее
  за это время уходит одним сообщением. Ack менеджеру — после того как OpenCode принял сообщение.
- Сообщение регистрируется до POST (OpenCode может доставить его простаивающей сессии раньше, чем ответит на
  POST), неудавшийся POST повторяется с тем же `id` (OpenCode мог его сохранить), а служебные ack, пришедшие
  до принятия сообщения, откладываются до него.
- `session.execution.interrupted` / `failed` при недоставленном сообщении — OpenCode оставляет его в очереди
  до следующего промпта, поэтому мост через 0,5 с повторяет тот же запрос (тот же `id`), чтобы разбудить
  сессию. `session.inbox.cancelled` (вы удалили его из очереди) — повтора нет. `404` (сессия удалена) — события
  ждут следующей сессии.
- Переход в другую сессию, пока сообщение в очереди старой: мост отменяет его там
  (`DELETE /api/session/:id/inbox/:msg`); если OpenCode ответил `session.inbox.cancelled`, события уходят в новую
  сессию, если сообщение уже доставлено — остаются там.
- Поток событий подписан только на нужные типы (`?types=…`); после переподключения (OpenCode не переигрывает
  пропущенное) мост сверяет сообщение с `GET /api/session/:id/inbox`. Если мост остановился окончательно,
  agentmgr пишет об этом в stderr после выхода из интерфейса.
- Ограничения: целевой становится любая новая корневая сессия приватного сервера; пароль сервера остаётся в
  окружении OpenCode (так `opencode serve` работает в обычном режиме), и команды агента могут обратиться к API
  сервера — они и так выполняются от того же пользователя.

## Проверка

- `go test ./internal/adapter/acp ./internal/opencodectl ./cmd/agentmgr` — модульные тесты. Для OpenCode:
  handshake с `elicitation.form` и `_meta`, форма → вопросы в порядке схемы, свободный ответ, повторный вопрос
  на неподходящий ответ, отмена, отзыв агентом (`$/cancel_request` → `-32800`), отказ в разрешении,
  завершающий ход, ожидание фоновых субагентов и прерывание во время него, `steer`, `usage` по ходам, ошибка
  провайдера, `session/resume`; мост — выбор целевой сессии, очередь и пакеты, ack, повтор после прерывания,
  удалённая сессия; разбор аргументов `agentmgr opencode` и сборка `OPENCODE_CONFIG_CONTENT`.
- `go test ./internal/adapter/acp` — модульные тесты на сценарном ACP-агенте (тот же тестовый бинарник):
  handshake, инструкции и `mcpServers`, текст/инструменты/usage, продолжение и очередь, выбор только
  одноразовых опций, отмена с закрытием разрешений, разрешение после отмены, сообщение после отмены,
  тайм-аут разрешения, отказ `fs/*`, ошибки запуска, выключение `auto_approve`, сбои (в том числе текст сбоя
  после промежуточных сообщений и очередь после упавшего хода).
- Сквозные тесты с настоящими CLI (opt-in, без секретов: временный `HOME`, фиктивный ключ, сценарный
  OpenAI-совместимый сервер на loopback, фейковый supervisor-сокет для worker-tools):

  ```bash
  AGENTMGR_ACP_E2E_CLINE=/path/to/cline AGENTMGR_ACP_E2E_HERMES=/path/to/hermes \
    go test ./internal/adapter/acp -run E2E -v
  ```

  Hermes: отказ в `rm -rf` (каталог цел), разрешённая правка (файл создан), вопрос через worker-tools (ответ
  дошёл до модели), `report_task_complete`, usage, отмена, HTTP 500 → `run.failed`, `HERMES_YOLO_MODE`
  отброшен. Cline: старт без учётных данных → ошибка с подсказкой, отказ в `rm -rf`, разрешённая правка,
  отмена, HTTP 500 → `run.failed`; тестовый hub Cline останавливается после проверки, что его PID принадлежит
  временному профилю.
- OpenCode (opt-in, изолированно: временные `HOME`, `XDG_*`, `OPENCODE_CONFIG_DIR`, `OPENCODE_DB`,
  `OPENCODE_DISABLE_AUTOUPDATE`, `OPENCODE_MODELS_PATH`, локальный OpenAI-совместимый сценарный сервер; установленный
  у пользователя OpenCode и его настройки не используются и не меняются):

  ```bash
  AGENTMGR_ACP_E2E_OPENCODE=/path/to/opencode go test ./internal/adapter/acp -run TestE2EOpenCode -v
  AGENTMGR_OPENCODE_E2E=/path/to/opencode go test ./internal/opencodectl -run TestE2EBridgeOnOpenCode -v
  ```

  Воркер: capabilities и формат ID, отказ в `rm -rf` (каталог цел, ход завершён с пометкой), разрешённая
  правка, собственный `question` (два вопроса, вариант и свободный ответ дошли до модели), `ask_controller` и
  `report_task_complete` через `execute`, разрешение субагента, `steer`, usage, отмена, HTTP 500 → `run.failed`,
  отсутствие процессов после закрытия и после `SIGKILL`, восстановление с историей, отказ восстановления в
  другом `cwd` и по неизвестному ID. Мост: доставка только после появления сессии, событие во время занятого
  хода приходит модели после его конца, переключение на сессию, в которую написал пользователь (вторая сессия
  ничего не получила), доставка после прерывания хода, ровно одна доставка каждого события, нет
  `service.json` и процессов после остановки. Управляющая сессия целиком (`agentmgr opencode` под pty,
  изолированный менеджер, локальный и эмулированный удалённый supervisor) проверена вручную на 2.5.1: вопрос,
  разрешение, результат и сбой воркеров пришли в нужную сессию, событие во время занятого хода — после
  него, `-c` продолжил ту же сессию без повторов, `SIGTERM` интерфейса, `SIGHUP` и `SIGKILL` agentmgr не оставили
  ни сервера, ни MCP-процесса.
