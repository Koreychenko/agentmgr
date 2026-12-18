# agentmgr — gestor de agentes en segundo plano

🇬🇧 [English](README.md) · 🇷🇺 [Русский](README.ru.md) · 🇪🇸 [Español](README.es.md)

Desde una sola sesión de OMP, Claude Code, Codex u OpenCode puedes ejecutar OMP, Claude Code, Codex, Cline, Hermes Agent y OpenCode en tu equipo o en equipos Linux remotos por SSH. Inicia los agentes mediante MCP y recibe automáticamente sus preguntas, solicitudes de permiso, resultados y errores en esa misma sesión. No hace falta consultar el estado periódicamente, usar tmux ni leer la salida del terminal.

[Diseño](docs/superpowers/specs/2026-12-11-agent-manager-design.md)

```text
Controlador (OMP / Claude Code / Codex / OpenCode)
  │ MCP ↓   ↑ eventos (extensión / hooks / puente)
  │ Socket Unix (0600)
agentmgr serve (SQLite)
  ├─ Supervisor local (integrado)
  │  ├─ omp --mode rpc
  │  ├─ claude -p stream-json
  │  ├─ codex app-server
  │  └─ cline --acp / hermes acp / opencode acp
  └─ ssh <host> agentmgr supervisor attach
     └─ agentmgr supervisor (systemd --user)
        └─ omp / claude / codex / cline / hermes / opencode
```

## Instalación

Necesitas Linux con `systemd --user`, Go 1.26 y al menos un agente (`omp`, `claude`, `codex`, `cline`, `hermes` u `opencode`) en el `PATH`. Cline y Hermes [solo pueden actuar como agentes de trabajo](docs/acp-workers.md), no como controladores. La compatibilidad con OpenCode es para OpenCode 2.x y se ha probado con la 2.5.1; OpenCode 1.x no es compatible.

```bash
make install-local
```

El comando instala el binario en `~/.local/bin` y el gestor como servicio de `systemd --user`. El nombre `local` identifica a este equipo. La configuración es opcional: en `~/.config/agentmgr/config.json` basta con indicar los valores que quieras cambiar, por ejemplo `{"timeouts":{"host_loss":"45s"}}`.

## Equipos remotos

Cada equipo remoto ejecuta su propio `agentmgr supervisor` como servicio de `systemd --user`. El gestor mantiene una conexión SSH con cada supervisor (`ssh <destino> agentmgr supervisor attach`). Como el supervisor controla los procesos, **los agentes remotos siguen en ejecución si se corta la conexión o se reinicia el gestor**. Puedes conectar tantos equipos como necesites.

Requisitos de cada equipo:

- Linux x86_64 o arm64 con `systemd --user`.
- Acceso SSH sin contraseña mediante clave o ssh-agent. `ssh <destino> true` debe funcionar sin pedir datos.
- Los agentes que vayas a utilizar, ya instalados, configurados y con la sesión iniciada. agentmgr no los configura por ti.

Elige el nombre que usarás en el campo `host` de `start_session`. Por defecto también es el destino SSH (puede ser un alias de `~/.ssh/config`). Usa `SSH` para indicar otro destino:

```bash
make install-remote HOST=devbox
make install-remote HOST=gpu SSH=me@10.0.0.7
```

`make install-remote` compila para la arquitectura de destino y ejecuta `agentmgr host add`. Este comando:

1. Comprueba el acceso SSH y detecta el sistema operativo y la arquitectura.
2. Copia el binario a `~/.local/bin/agentmgr` en el equipo remoto e instala el servicio `agentmgr-supervisor`.
3. Comprueba qué agentes detecta el supervisor y si está activada la opción linger. Sin ella, al cerrar la última sesión se detienen `systemd --user` y los agentes. Actívala con `sudo loginctl enable-linger <user>`.
4. Añade el equipo a `~/.config/agentmgr/config.json`.
5. Pide al gestor que se conecte sin reiniciarse ni interrumpir a los agentes locales.

Si las arquitecturas coinciden, puedes prescindir de Make: `agentmgr host add devbox [-ssh me@host]`. Repetir `host add` actualiza el binario remoto. Si hay sesiones abiertas, la actualización se cancela salvo que pases `-force`, **que detiene a los agentes de esas sesiones**.

```bash
agentmgr host list
agentmgr host remove devbox [-uninstall]
```

`host list` muestra el estado de conexión, igual que `list_hosts`. Al eliminar un equipo se borra su configuración; `-uninstall` también desinstala el supervisor remoto. Los cambios y las bajas se aplican tras ejecutar `systemctl --user restart agentmgr-manager`. **El reinicio detiene a los agentes locales.**

Ejemplo de configuración (por defecto, `ssh_target` es el nombre del equipo y `remote_binary` es `.local/bin/agentmgr`):

```json
{"hosts":{"devbox":{"kind":"ssh"},"gpu":{"kind":"ssh","ssh_target":"me@10.0.0.7"}}}
```

**Usa un solo gestor por supervisor.** Si dos gestores se conectan al mismo equipo con el mismo usuario, cada uno puede confirmar la recepción de eventos del otro en el registro compartido.

## Sesión de control

Inicia el controlador mediante agentmgr. Verás la interfaz habitual del agente, que recibe todos los argumentos:

```bash
agentmgr omp [argumentos]
agentmgr claude [argumentos]
agentmgr codex [argumentos]
agentmgr opencode [mini] [argumentos]
```

- **OMP** se ejecuta con `omp -e <receiver>`. La extensión integrada se guarda en `~/.cache/agentmgr/`. Registra las herramientas mediante `agentmgr tools` y `agentmgr call` y entrega los eventos con `sendMessage` y `triggerTurn`. No se instala nada en `~/.omp`.
- **Claude Code** se ejecuta con `claude --mcp-config … --settings …`. `agentmgr mcp` proporciona las herramientas. Los hooks `SessionStart` y `Stop` usan `asyncRewake`: un único proceso `agentmgr claude-wait` por sesión imprime los eventos relevantes y termina con el código 2 para reactivar incluso una sesión inactiva. Vuelve a esperar tras cada turno. La interfaz muestra «Stop hook feedback». Tu configuración no cambia. Así se evita depender de los canales experimentales de Claude Code, que requieren autorización de la organización.
- **Codex** usa un `codex app-server` dedicado con un socket en `$XDG_RUNTIME_DIR/agentmgr/` y la interfaz habitual (`codex --remote unix://…`). agentmgr sigue siendo el proceso padre de ambos. El servidor recibe el servidor MCP de agentmgr con herramientas preautorizadas y las instrucciones de control mediante `-c`. Un segundo cliente WebSocket (`internal/codexctl`) localiza el hilo de la interfaz y entrega los eventos mediante `turn/start` cuando termina el turno en curso. Las solicitudes de permiso aparecen en tu interfaz. Registro: `~/.cache/agentmgr/codex-controller.log`.
- **OpenCode** (2.x) inicia un `opencode serve` privado en `127.0.0.1` con puerto y contraseña aleatorios, en lugar del servicio en segundo plano compartido de OpenCode, y la interfaz habitual conectada a él (`opencode --server …`, u `opencode mini --server …` con `agentmgr opencode mini`). agentmgr sigue siendo el proceso padre de ambos y detiene el servidor al salir de la interfaz, también si se cierra el terminal o se mata a agentmgr. El servidor recibe el servidor MCP de agentmgr (sus herramientas, ofrecidas directamente y permitidas) y las instrucciones de control solo mediante `OPENCODE_CONFIG_CONTENT`; si ya defines esa variable, se conserva y se amplía, y no se escribe nada en tu configuración de OpenCode. Un puente (`internal/opencodectl`) sigue el flujo de eventos del servidor y encola los eventos en tu sesión con `POST /api/session/:id/prompt {delivery:"queue"}`: OpenCode los entrega en cuanto el agente termina el trabajo en curso, sin interrumpirlo nunca. El destino es la sesión que creaste, en la que escribiste, que bifurcaste o que abriste por última vez en esta interfaz (OpenCode no informa de qué sesión muestra la interfaz); las sesiones de subagentes nunca son destino. Las solicitudes de permiso aparecen en tu interfaz. Se rechazan `--server` y `--standalone`, y solo se inicia la interfaz interactiva (no `run`, `serve` ni otros subcomandos). Registro: `~/.cache/agentmgr/opencode-controller.log`.

Para recuperar las herramientas y los eventos, reanuda la sesión con los argumentos propios del agente:

- `agentmgr omp --resume <id>` (`--continue`, `--restore`)
- `agentmgr claude --resume <id>` (`--continue`)
- `agentmgr codex resume <id>` (`resume --last`)
- `agentmgr opencode -s <ses_…>` (`-c`: agentmgr busca la última sesión de primer nivel del directorio y la pasa como `--session`)

Ignora la sugerencia `codex --remote unix://… resume …` al salir: ese socket ya no existe. Usa `agentmgr codex resume <id>`. Ejecuta un solo controlador, ya que el gestor utiliza un único cursor para confirmar la recepción de eventos.

## Herramientas MCP

`start_session`, `list_sessions`, `get_session`, `send_message`, `answer_question`, `resolve_permission`, `interrupt_run`, `close_session`, `get_result`, `get_events`, `list_hosts`, `get_quota`.

Los comandos que modifican el estado son idempotentes por `command_id`. Al repetirlos se obtiene el resultado original; si cambian los datos, se devuelve `command_conflict`. Responder a una pregunta cerrada, caducada o ajena devuelve `question_closed`. Si el agente retira la pregunta mientras se responde, SQLite resuelve el conflicto en una sola transacción atómica.

### Transferir una sesión de terminal a un agente

Primero detén el proceso original. Llama a `start_session` en el mismo equipo, con el mismo usuario y en el mismo directorio:

```json
{
  "command_id": "handoff-1",
  "agent_type": "claude",
  "host": "local",
  "cwd": "/home/user/project",
  "resume_session_id": "bf93b17c-f870-4822-a59e-fdb58daaa208",
  "prompt": "Lee el historial y dime dónde nos quedamos."
}
```

Usa el UUID nativo completo de la CLI o el `native_session_id` de un agente anterior, no el identificador `ses_…` de agentmgr. Claude y OMP usan `--resume`. Codex utiliza `thread/resume` y un servidor MCP temporal `agentmgr_worker` para comunicarse con el controlador. OpenCode usa su propio identificador de sesión en lugar de un UUID: `ses_` seguido de 26 letras y dígitos, como `ses_d8be7f37fffequusAqKDCqizln` (`opencode session list` o el `native_session_id` de un agente); se rechazan los identificadores de agentmgr (`ses_<uuid>`). Se reanuda con `session/resume` de ACP, que falla si el identificador no existe o el `cwd` es otro. Cline y Hermes no admiten `resume_session_id`. Omite este campo para iniciar una sesión nueva.

Actualiza primero el servidor MCP, el gestor y el supervisor. Los nuevos valores de `session_id` y `run_id` confirman que se aceptó la solicitud, **no que se haya recuperado la sesión**. Espera a recibir `session.ready` con el UUID original o un error de inicio. No se repiten los eventos anteriores de agentmgr. El supervisor impide reutilizar un UUID que ya controla, pero no detecta un terminal independiente. Antes de volver al terminal, llama a `close_session` y espera a `session.exited`. Para continuar con un agente activo, usa `send_message`.

### Consumo por sesión

`list_sessions` y `get_session` devuelven `usage`: el modelo actual, los tokens totales y por modelo (entrada sin caché, salida, lecturas y escrituras de caché, razonamiento), además del tipo, modelo, estado y tokens de los subagentes. Los totales incluyen a los subagentes. OMP solo informa del total de tokens de cada subagente.

| Agente | Fuente |
| --- | --- |
| Claude | `modelUsage` y eventos de tareas |
| OMP | `message_end` y progreso de `task` |
| Codex | `thread/tokenUsage/updated`, `subAgentActivity` |
| Hermes | `usage` en la respuesta ACP a `session/prompt` |
| OpenCode | `usage` de cada turno en la respuesta ACP a `session/prompt`, sumado por agentmgr; solo los turnos de este agente, sin subagentes |
| Cline | No informa de tokens por ACP |

El supervisor envía una instantánea como máximo cada cinco segundos y antes de terminar la ejecución. El gestor solo conserva la última, fuera del registro de eventos. No calcula costes.

### Cuotas de suscripción

`get_quota` consulta cada equipo con `omp usage --json` para todas las cuentas conectadas a OMP y con `account/rateLimits/read` en un `codex app-server` temporal para la cuenta de Codex CLI. Indica el porcentaje consumido y la hora de reinicio de cada periodo. Descarta correos electrónicos, identificadores de cuenta y mensajes de error de autenticación. Fuera de OMP no se puede consultar por código la cuota de suscripción de Claude Code.

### Ejecuciones programadas

En una sesión guardada de `agentmgr omp`, `agentmgr claude`, `agentmgr codex`
o `agentmgr opencode`, usa `schedule_task` con `command_id`, `prompt` y
`run_at` (RFC 3339) o bien `cron` y `timezone`. El gestor abre una sesión
local independiente del mismo tipo en el directorio del proyecto, sin el
historial del controlador. Cerrar el terminal no detiene la tarea; para
pausar nuevos inicios usa `pause_schedule`. El servicio debe seguir activo
y tener acceso al ejecutable, su entorno y las credenciales.

Al reanudar la sesión original recibirás un aviso. Consulta el resultado con
`get_scheduled_result` y `run_id`; incluye `attempt_id` y, si está disponible,
el ID nativo `worker_session_id`. Antes de repetir un intento `ambiguous`,
comprueba su historial y sus efectos. Tras actualizar, reabre una vez los
controladores OMP existentes desde el directorio original con el nuevo
`agentmgr omp --resume <id>` para vincular sus tareas.

## Cómo funciona

### Preguntas

Los agentes pueden enviar preguntas al controlador mediante `ask_controller`:

- OMP: herramienta del host registrada por RPC con `set_host_tools`. Las solicitudes interactivas `select/input/editor` se convierten en preguntas y `confirm` en una solicitud de permiso.
- Codex: herramienta dinámica en `thread/start{dynamicTools}` que requiere `experimentalApi`. La solicitud nativa `request_user_input` también se convierte en pregunta.
- Claude: herramienta MCP de `agentmgr worker-tools`. Hermes recibe la misma herramienta a través de ACP `session/new{mcpServers}`.
- OpenCode: la misma herramienta MCP mediante `session/new{mcpServers}`. OpenCode 2.x ofrece los servidores MCP de la sesión como herramientas de Code Mode, así que el modelo las llama dentro de su herramienta `execute` (`tools.agentmgr.ask_controller(…)`). La herramienta `question` propia de OpenCode llega a agentmgr como un formulario ACP (`elicitation/create`): cada campo se convierte en una pregunta para el controlador, las opciones se ofrecen como opciones, una respuesta que no coincide con ninguna va al campo de texto libre de OpenCode y una respuesta inutilizable (por ejemplo, un número fuera de rango) se vuelve a preguntar.
- Cline ignora los servidores MCP de la sesión. Solo puede dejar una pregunta en el último mensaje del turno.

### Permisos

La configuración del agente (en el proyecto, `~/.codex` o `.claude`) determina cuándo pide permiso. agentmgr reenvía las solicitudes como `permission.required`. Solo el controlador puede responder mediante `resolve_permission`.

- Claude: hook nativo `PermissionRequest`. Si la política de Claude lo desactiva, no llegarán solicitudes por esta vía.
- Codex: `item/commandExecution/requestApproval`, `item/fileChange/requestApproval`, `item/permissions/requestApproval`, `mcpServer/elicitation/request`.
- OMP: `confirm`.
- Cline, Hermes y OpenCode: `session/request_permission` de ACP, solo con `allow_once` o `reject_once`, nunca con permisos permanentes. OpenCode pregunta según sus reglas `permissions` (por defecto lo permite todo). Al denegar una solicitud, OpenCode termina su turno; agentmgr completa entonces la ejecución con una nota de que el motivo no puede transmitirse por ACP.

Por defecto el permiso vale una sola vez. Si Claude ofrece `options`, pide autorización expresa al usuario para la regla concreta y el lugar donde se guardará antes de enviar `allow: true` y el identificador `option` de esa solicitud. Claude aplica la regla. No envíes `option` al denegar el permiso.

Sin `claude_permission_mode` se usa el modo predeterminado de `claude -p`, que puede diferir del terminal. Define `"claude_permission_mode": "auto"` en la configuración de agentmgr **en el equipo donde se ejecuta el agente** para activar la revisión automática nativa de Claude en los nuevos agentes. También se admiten `manual`, `acceptEdits`, `plan` y `dontAsk` si la CLI instalada los permite.

Con `approvals_reviewer = "auto_review"` en `~/.codex/config.toml`, Codex revisa las solicitudes por su cuenta. Para enviarlas al controlador, añade esta opción a la configuración de agentmgr:

```json
{"codex_args": ["-c", "approvals_reviewer=\"user\""]}
```

### Fin de la ejecución

OMP emite `prompt_result{status, sessionSettled:true}` cuando terminan las continuaciones y los subagentes. Claude envía un mensaje `result` y Codex emite `turn/completed`. Cline, Hermes y OpenCode devuelven `stopReason` en la respuesta a `session/prompt`. Los subagentes de OpenCode se ejecutan en segundo plano y pueden seguir después del turno: agentmgr los sigue (`opencode/session/child_update`) y, cuando termina el último, envía un turno más pidiendo al agente que concluya con sus resultados, de modo que la ejecución termina después de ellos. En Codex, Cline, Hermes y OpenCode, los mensajes encolados con `send_message` durante un turno inician otro turno de la misma ejecución, que finaliza una sola vez. Solo una llamada explícita a `report_task_complete` genera `task.completed`. En caso contrario, el resultado de la tarea es `unknown`.

### Fallos

El supervisor detecta la terminación de procesos (`agent.crashed` y `run.failed` con el código de salida o la señal). Un monitor en una goroutine independiente comprueba las marcas de tiempo:

- `session.start_failed`: se agotó el plazo de inicio.
- `run.stalled`: posible bloqueo por falta de progreso. La espera de una respuesta no activa el temporizador. Las herramientas en ejecución tienen su propio plazo.
- `agent.unresponsive`: falló una comprobación de respuesta (OMP `get_state` o Codex `thread/read`).

Los errores del proveedor de OpenCode terminan la ejecución con `run.failed`, indicando el error y el estado HTTP, por ejemplo `Internal error [provider.internal, HTTP 500]`.

Si se pierde la conexión con el equipo, se emite `agent.unreachable`: se desconoce el estado del proceso. Al reconectar, el gestor compara la instantánea y emite `agent.recovered` o `agent.crashed{supervisor_restarted}`.

### Entrega de eventos

Los eventos se guardan en SQLite antes de enviarse por SSE. El receptor de OMP entrega los eventos relevantes como mensajes con `attribution: "agent"` mediante `followUp` y `triggerTurn`, de inmediato si la sesión está inactiva o al terminar el turno actual. Para los eventos internos (`session.starting`, `run.started`, `session.ready`, `*.resolved`) solo confirma la recepción.

El receptor confirma la secuencia continua de eventos una vez que los mensajes aparecen en el historial de la sesión. Detecta repeticiones por `event_id`. Si falta parte del historial, se emite `stream.gap` con una instantánea. Si el gestor no está disponible durante más de 45 segundos, el receptor envía un aviso local y otro al recuperar la conexión.

Los puentes de Codex y OpenCode confirman un evento cuando el agente lo ha aceptado: Codex al empezar el turno y OpenCode al guardar el mensaje encolado en la sesión. El puente de OpenCode mantiene un solo mensaje encolado a la vez y envía juntos los eventos llegados entretanto, una vez que OpenCode lo ha entregado. Un mensaje se registra antes de enviarse y conserva su identificador al reintentar el envío, y las confirmaciones internas nunca adelantan a un mensaje que OpenCode no ha aceptado. Si interrumpes el turno tras el que espera, vuelve a enviar el mismo mensaje (con el mismo identificador, sin duplicarlo) para reactivar la sesión. Si pasas a otra sesión mientras sigue en cola, se retira de la anterior (`DELETE /api/session/:id/inbox/:msg`) y sus eventos van a la nueva. Al reconectar el flujo de eventos (OpenCode no repite eventos), el puente lo busca en la bandeja de la sesión. Si lo quitas de la cola en la interfaz, no se vuelve a ofrecer. Si el puente se detiene definitivamente, agentmgr lo indica al salir de la interfaz.

## Limitaciones

- Cualquiera con acceso al socket del gestor (modo `0600`) puede actuar como controlador único.
- **Reiniciar el gestor detiene a los agentes locales** porque el supervisor local está integrado. Se notifica `agent.crashed{supervisor_restarted}`. Los agentes remotos siguen activos. Reiniciar un supervisor detiene a sus propios agentes (`KillMode=control-group`).
- El supervisor guarda el registro en memoria. Al reiniciarlo se pierden los eventos que el gestor aún no ha confirmado.
- Si se termina `codex app-server` con `kill -9`, un comando aislado puede seguir ejecutándose en su propia sesión. Esto no ocurre con un cierre normal.
- Claude no admite `probe` ni `steer`. Los bloqueos solo se detectan al vencer el plazo de cada fase.
- OpenCode no admite `probe`. Una denegación de permiso no puede llevar un motivo y termina su turno. Interrumpir una ejecución que espera a subagentes en segundo plano no los detiene por ACP; se detienen al cerrar el agente. El turno final tras los subagentes en segundo plano es un mensaje de agentmgr en el historial de la sesión. En OpenCode 2.x, las herramientas MCP del agente son herramientas de Code Mode. Responder a la pregunta `websearch.provider` de OpenCode puede guardar la preferencia de búsqueda web de OpenCode. Un steer que coincide con el final del turno de OpenCode puede quedarse en la cola de OpenCode hasta el siguiente mensaje. Una ejecución espera a los subagentes en segundo plano hasta que OpenCode informa de su fin. Como controlador, la sesión de destino se deduce de lo que haces en la interfaz, y cualquier sesión raíz nueva del servidor privado (también una que cree el propio OpenCode) pasa a ser el destino. La contraseña del servidor privado está en el entorno de OpenCode, así que los comandos que ejecuta el agente pueden usar su API; ya se ejecutan con tu usuario.
- Cline y Hermes no admiten `probe` ni `steer`. Cline tampoco admite preguntas estructuradas, `report_task_complete` ni recuento de tokens. Hermes deniega los permisos tras 60 segundos y espera como máximo 300 segundos por una respuesta. Consulta los [detalles y versiones probadas de los agentes ACP](docs/acp-workers.md).
- Los equipos remotos requieren Linux con `systemd --user`. Las altas se aplican de inmediato; los cambios y las bajas requieren reiniciar el gestor.

## Desarrollo

```bash
make test   # go test -race ./... + bun test (receptor)
make lint
```

Las pruebas de extremo a extremo con agentes reales son opcionales; consulta [agentes ACP](docs/acp-workers.md#проверка). Para OpenCode, con un directorio personal, una configuración y un modelo local simulado aislados:

```bash
AGENTMGR_ACP_E2E_OPENCODE=$(command -v opencode) go test -run TestE2EOpenCode -v ./internal/adapter/acp/
AGENTMGR_OPENCODE_E2E=$(command -v opencode) go test -run TestE2EBridgeOnOpenCode -v ./internal/opencodectl/
```
