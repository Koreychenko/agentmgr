# Воркеры Cline и Hermes (ACP)

`agent_type: "cline"` и `agent_type: "hermes"` запускают фоновые сессии через
[Agent Client Protocol](https://agentclientprotocol.com) (ACP v1): agentmgr — ACP-клиент, агент — дочерний
процесс, JSON-RPC 2.0 построчно по stdio. Общая часть — `internal/adapter/acp`, профили агентов —
`internal/adapter/cline` и `internal/adapter/hermes`.

| | Cline | Hermes Agent |
|---|---|---|
| Команда | `cline --acp` (`cline_binary`, по умолчанию `cline`) | `hermes acp` (`hermes_binary`, по умолчанию `hermes`) |
| Проверенная версия | cline 3.0.76 | hermes-agent 0.19.0 (+ `agent-client-protocol` 0.9.0, `mcp` 1.26.0) |
| Запуск, текст, инструменты, результат | да | да |
| Разрешения (`permission.required`) | да | да (опасные команды и правки файлов) |
| Вопросы (`ask_controller`) | **нет** | да, MCP-инструмент из `agentmgr worker-tools` |
| `report_task_complete` | **нет** | да |
| Продолжение (`send_message`) | да, новый ход той же сессии | да |
| Очередь сообщений во время хода | да (один run) | да (один run) |
| `steer` | **нет** | **нет** |
| Отмена (`interrupt_run`) | да | да |
| Сбой провайдера → `run.failed` | да | да |
| Учёт токенов (`usage`) | **нет** (ACP-поток Cline их не содержит) | да, кумулятивно за сессию |
| `probe` | **нет** (в ACP нет ping) | **нет** |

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

## Протокол со стороны agentmgr

1. `initialize{protocolVersion: 1, clientCapabilities: {fs: {readTextFile: false, writeTextFile: false},
   terminal: false}}` — клиент не предлагает ни файловую систему, ни терминал, поэтому агент выполняет
   инструменты сам и спрашивает согласие через `session/request_permission`. Встречные `fs/*`, `terminal/*`
   и любые другие запросы агента получают ошибку `-32601`. Версия протокола, отличная от 1, — ошибка запуска.
2. `session/new{cwd, mcpServers}`. Для Hermes в `mcpServers` передаётся
   `agentmgr worker-tools --session … --socket … --no-permission-prompt` (только `ask_controller` и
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
7. `close_session` → отмена хода и закрытие stdin (оба агента завершаются по EOF).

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

## Проверка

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
