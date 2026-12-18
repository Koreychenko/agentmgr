# agentmgr — background agent manager

🇬🇧 [English](README.md) · 🇷🇺 [Русский](README.ru.md) · 🇪🇸 [Español](README.es.md)

Use a single OMP, Claude Code, Codex or OpenCode session to run OMP, Claude Code, Codex, Cline, Hermes Agent and OpenCode locally or on remote Linux hosts over SSH. Start workers through MCP. Their questions, permission requests, results and failures come back to the same session automatically. No polling, tmux or terminal scraping.

[Design](docs/superpowers/specs/2026-12-11-agent-manager-design.md)

```text
Controller (OMP / Claude Code / Codex / OpenCode)
  │ MCP ↓   ↑ events (extension / hooks / bridge)
  │ Unix socket (0600)
agentmgr serve (SQLite)
  ├─ Local supervisor (built in)
  │  ├─ omp --mode rpc
  │  ├─ claude -p stream-json
  │  ├─ codex app-server
  │  └─ cline --acp / hermes acp / opencode acp
  └─ ssh <host> agentmgr supervisor attach
     └─ agentmgr supervisor (systemd --user)
        └─ omp / claude / codex / cline / hermes / opencode
```

## Installation

You need Linux with `systemd --user`, Go 1.27.3 (an older `go` downloads it automatically with the default `GOTOOLCHAIN=auto`) and at least one agent (`omp`, `claude`, `codex`, `cline`, `hermes` or `opencode`) on your `PATH`. Cline and Hermes [can only run as workers](docs/acp-workers.md). OpenCode support targets OpenCode 2.x and was tested with 2.5.1; OpenCode 1.x is not supported.

```bash
make install-local
```

This installs the binary in `~/.local/bin` and the manager as a `systemd --user` service. The host `local` now points to this machine. Configuration is optional: set only the values you want to override in `~/.config/agentmgr/config.json`, for example `{"timeouts":{"host_loss":"45s"}}`.

## Remote hosts

Each remote host runs its own `agentmgr supervisor` as a `systemd --user` service. The manager keeps an SSH connection to each supervisor (`ssh <target> agentmgr supervisor attach`). The supervisor owns the worker processes, so **remote workers survive disconnects and manager restarts**. You can connect as many hosts as you need.

Each host needs:

- Linux on x86_64 or arm64 with `systemd --user`.
- Passwordless SSH via a key or ssh-agent. `ssh <target> true` must succeed without prompting.
- The agents you plan to use, already installed, configured and signed in. agentmgr does not set them up for you.

Choose a name for `host` in `start_session`. By default it doubles as the SSH target (including aliases from `~/.ssh/config`). Use `SSH` to specify a different target:

```bash
make install-remote HOST=devbox
make install-remote HOST=gpu SSH=me@10.0.0.7
```

`make install-remote` builds for the target architecture and runs `agentmgr host add`, which:

1. Checks SSH access and detects the OS and architecture.
2. Copies the binary to `~/.local/bin/agentmgr` on the host and installs the `agentmgr-supervisor` service.
3. Checks which agents the supervisor can find and whether lingering is enabled. Without it, logging out of the last session stops `systemd --user` and the workers. Enable it with `sudo loginctl enable-linger <user>`.
4. Adds the host to `~/.config/agentmgr/config.json`.
5. Asks the running manager to connect without restarting or interrupting local workers.

If the architectures match, you can skip Make: `agentmgr host add devbox [-ssh me@host]`. Running `host add` again updates the remote binary. It refuses to update with open sessions unless you pass `-force`, **which terminates their workers**.

```bash
agentmgr host list
agentmgr host remove devbox [-uninstall]
```

`host list` shows connection status, just like `list_hosts`. Removing a host drops it from the configuration; `-uninstall` also removes the remote supervisor. Changes and removals take effect after `systemctl --user restart agentmgr-manager`. **Restarting stops local workers.**

Example configuration (`ssh_target` defaults to the host name and `remote_binary` to `.local/bin/agentmgr`):

```json
{"hosts":{"devbox":{"kind":"ssh"},"gpu":{"kind":"ssh","ssh_target":"me@10.0.0.7"}}}
```

**Use one manager per supervisor.** Two managers connected to the same host and user would acknowledge each other's events in the shared supervisor log.

## Read-only session overview

With the manager running, start `agentmgr overview` separately and open
`http://127.0.0.1:8787/`. Stop it with Ctrl-C. It is off by default and always
binds to IPv4 loopback. `-port` changes the port; `-config` selects the same
configuration (and manager socket) as `agentmgr serve`. Starting or stopping
the page does not restart the manager or its workers.

The page covers **one manager**, including workers on its SSH hosts. It shows
open sessions and those closed in the last 24 hours, with requests, stalls,
failures and connection problems first. It follows `/api/overview/stream`
(server-sent events): the manager pushes a new snapshot as soon as a session
changes and confirms an unchanged one at least every 15 seconds. When the
connection drops, or nothing arrives for 45 seconds, the last snapshot stays
visible and is marked stale until a fresh one arrives. A manager older than
the stream is polled every 10 seconds instead; restart an upgraded manager
for live updates. Last contact is a worker observation received by the manager, not a
host heartbeat. Two minutes without an observation mark a session **quiet**,
which is not stale: while its host link is up, the state shown is current. A
session is stale only when the manager has lost its host link; an unreachable
host means process state is unknown, not a crash.

A Claude worker's turn can end while work it started in the background
(`run_in_background` shells, background subagents, monitors) goes on, and
Claude Code may start a turn of its own when such a task ends. The page keeps
such a session **Active** with a "Background" badge, from Claude Code's own
level signal of live background tasks (`background_tasks_changed`), for as
long as the worker process is observed. When it no longer is (host link lost,
worker exited, handed off or replaced by a new worker), the work is shown as
unknown or not at all, never as running. A command the agent detaches by
itself (e.g. `nohup … &`) is not tracked. Taking manual control waits until
background work has ended, as it waits for a turn.

Add an optional `"public_title": "Check release notes"` to `start_session`
or `send_message` for **that turn only**. Omit it for an untitled turn. Use
at most 80 printable characters, without `/` or `\`. Titles and host aliases
are visible to every viewer: never put prompts, paths or secrets in them.
The page never derives a title from the prompt or displays results, errors,
questions or permission details. It can show the latest recorded milestone
for the current run while its event is retained: a controller answer or
decision recorded, or an explicit worker report of task completion. These
are fixed labels with a source and time, not the underlying messages.
A completed turn alone says nothing about whether the task is done.

**Access:** The listener has no login. Other users on the same machine can
read it. Only the page, its two assets, the read-only overview JSON and its
event stream are served. The manager's Unix socket is privileged; **never proxy that socket**
or publish the listener to the Internet.

For phone access, you can optionally use your own private
[Tailscale Serve](https://tailscale.com/kb/1312/serve) setup. Restrict access
to trusted viewers with your tailnet policy. For example, with your actual
machine's HTTPS hostname in place of `workstation.example.ts.net`:

```sh
# In separate terminals on the manager machine:
agentmgr overview -serve-host workstation.example.ts.net
tailscale serve http://127.0.0.1:8787
```

Open the private HTTPS URL printed by Serve on your phone. `-serve-host`
accepts that extra Host header; it does not change the bind address or
authenticate viewers. Use a dedicated Serve root, not a path prefix or
public Funnel. You manage Serve independently; agentmgr does not set it up.

### Native window

`agentmgr overview --ui` shows the same overview in an ordinary, movable
desktop window: the connection state and a scrollable session list. Close
the window or press Ctrl-C to stop it. It opens no port: it follows the local
manager directly, so you don't need a running web overview. `-config` selects
the manager as for `serve`. Following the local manager on Linux, the window
also offers [manual takeover](#manual-takeover); with `-url` it is read-only.

The window is optional and not in the default build. `make build` and
`make build-remote` stay static and headless; their `--ui` prints how to get
the window. Build it with Go only (no cgo, no C toolchain):

```sh
make build-gui        # bin/agentmgr-gui for this machine
make build-gui-all    # bin/agentmgr-gui-{linux-amd64,windows-amd64.exe,darwin-arm64,darwin-amd64}
bin/agentmgr-gui overview --ui
```

It is drawn with [MyGo](https://mygo.run)'s native UI (v1.0.0-beta.13), not a
browser or web view. What each system needs at runtime:

- **Linux:** an X11 or Wayland session with GTK 4.14 or later (on Ubuntu 24.04,
  the `libgtk-4-1` package of a desktop install). The binary is dynamically
  linked to glibc and loads GTK, X11 and, if present, Vulkan when the window
  opens. That is why it is a separate build: never install it on a remote
  host. Without a display it fails with `cannot open display`.
- **Windows 10/11 and macOS 13+:** nothing extra. These builds are viewers
  only, because the manager and workers run on Linux. They follow a manager's
  web overview over a private tunnel instead of its socket:

  ```sh
  # On the manager machine:
  agentmgr overview
  # On the Windows or macOS machine, in one terminal:
  ssh -N -L 8787:127.0.0.1:8787 workstation
  # and in another:
  agentmgr overview --ui -url http://127.0.0.1:8787
  ```

  Your private Tailscale Serve URL works for `-url` too. `-url` also works on
  Linux. The Windows and macOS builds are cross-compiled and have not yet been
  run on those systems.

MyGo writes a crash log, and remembers the window's size and position, under
your configuration directory in `agentmgr-overview` (on macOS, logs go to
`~/Library/Logs/agentmgr-overview`).

### Dismissing sessions

In the same local window, a card that is not active has a small **×** in its
top-right corner to remove it from the session list (its tooltip and
accessible name say "Dismiss session" or "Close and dismiss session"). Web viewers, `-url` windows and the overview stream
stay read-only.

- On an open, idle worker session the × first closes the worker: agentmgr
  asks the owning supervisor to stop the worker (it refuses if a turn,
  question, permission or background work started in the meantime) and the
  card stays until the worker's exit is confirmed (up to two close grace
  periods). If the exit is not confirmed, the card stays and says so.
- A closed session (exited or crashed) is removed once its supervisor,
  asked at that moment, confirms that no worker and no other process (for
  example a manual `claude --resume`) uses its native session.
- Nothing is removed while its host is unreachable or no longer configured
  (the × is disabled): a lost link is never taken as proof that a worker
  exited. Active sessions,
  running turns, open questions or permissions, background work and sessions
  under manual control or in a handoff have no ×.

Dismissal is stored by the manager and survives restarts and reloads. It
only hides the card: the session, its runs and events (`list_sessions`,
`get_session`, the controller's journal) and the agent's native transcript
are kept.

### Manual takeover

Take over an idle worker session in the agent's own interactive CLI, type
in it yourself, then hand the same session back to its worker. The card
keeps its agentmgr session ID throughout. Use the native window on the
manager's Linux machine (`agentmgr-gui overview --ui`, without `-url`):

1. **Take control** is offered when the session is idle: no running turn,
   no open question or permission, worker responsive. A running turn is
   never interrupted; take control after it ends.
2. agentmgr stops the worker, waits until its host confirms the process
   exited, and opens a system terminal titled `agentmgr <agent> …<id>`. In
   it, a small launcher (`agentmgr handoff-run`) runs the agent's official
   CLI on the worker's host, as the same user, in the same directory, with
   the supervisor's `PATH`, `HOME`, `XDG_*` and profile variables, so it
   uses the same session storage and profile. For a remote host the
   terminal runs `ssh -t <target> <remote_binary> handoff-run …`.
3. While the CLI runs, **Focus terminal** raises that window (X11 with
   `wmctrl` or `xdotool`) instead of starting a second CLI.
4. Exit the CLI normally. When the host confirms the exit, **Return
   control** resumes the native session in a new worker. No prompt is sent
   and nothing is replayed: the worker waits for the controller's next
   `send_message` and sees your turns in its history.

| Agent | CLI started in the terminal | Worker resume |
| --- | --- | --- |
| Claude Code | `claude --resume <uuid>` | `--resume`; ready on `initialize` and the session ID |
| Codex | `codex resume <uuid> -c check_for_update_on_startup=false` | `thread/resume` |
| OMP | `omp --resume <uuid>` | `--resume`, ID checked with `get_state` |
| OpenCode | `opencode --standalone -s <ses_…>` | ACP `session/resume` |
| Cline | `cline --id <id>` | ACP `session/load` |
| Hermes Agent | `hermes --resume <uuid>` | ACP `session/load`, ID checked from its provenance |

The binaries are the ones configured for workers (`claude_binary` etc.),
resolved on the worker's host. OpenCode runs `--standalone` so that no
shared background server keeps writing the session after the TUI exits.

**Who owns the session.** The manager stores the state before each step,
and nothing reaches the session while it is not with its worker:
`send_message`, answers, permissions and interrupts return `busy`, and
`start_session` refuses to resume its native ID. `get_session` shows
`control` (`releasing`, `parked`, `launching`, `manual`, `returning`,
`uncertain`) and the controller's journal gets `control.changed` events (not
delivered as messages). The host supervisor follows the CLI process itself
(PID and start time), not the terminal or the SSH connection. It admits one
launcher per take, and refuses both a launch and a worker resume while
another process of the user names the native session in its arguments
(say, a `claude --resume <id>` started by hand). Events from the worker that
was stopped are dropped.

**Failures stay closed.** If the manager restarts, the host link drops, the
supervisor restarts or a launch is not confirmed in time, the session becomes
`uncertain` (**Check again** in the window) and nothing proceeds until the
host confirms who owns it: a tracked CLI (the launcher re-attaches to a
restarted supervisor), another process using the session, the worker, or
nothing at all (for example after a reboot). If the terminal or its SSH
connection closes, the launcher ends the CLI (`SIGHUP`, then `SIGTERM` and
`SIGKILL`) so that its exit is confirmed rather than left running without a
terminal. A launch authorization expires on the host if no terminal uses it
within three minutes, and one whose request failed is withdrawn before the
session parks. A returning worker takes over only once it is ready with the
same native session; a failed resume parks the session instead of closing it.
Manual sessions are checked against the host every few seconds, so a lost
exit report does not leave them stuck. A parked session (no worker, no CLI)
can also be closed, as can an uncertain one whose host was removed from the
configuration.

Terminals: kitty, konsole, gnome-terminal, xfce4-terminal, alacritty, xterm
or `x-terminal-emulator`, in that order; set `AGENTMGR_TERMINAL` to one of
these names to choose. The control endpoints (`/v1/handoff/take`, `return`,
`check`) exist only on the manager's `0600` socket; the web overview, its
stream and windows following `-url` cannot use them, and the overview shows
only the takeover state as a fixed label. Update remote hosts
(`agentmgr host add` again) before taking over their sessions; an older
supervisor is reported as `supervisor_outdated`. `remote_config` in a host's
configuration passes `-config` to its supervisor and launcher.

Your first turn in a directory may ask the CLI's own questions (Claude Code
and Codex ask whether you trust the folder); your answer is stored by the
CLI as usual.

## Controller session

Start the controller through agentmgr. You get the usual interface, and agentmgr passes all arguments through:

```bash
agentmgr omp [args]
agentmgr claude [args]
agentmgr codex [args]
agentmgr opencode [mini] [args]
```

- **OMP** runs as `omp -e <receiver>`. The embedded extension is written to `~/.cache/agentmgr/`. It registers tools via `agentmgr tools` and `agentmgr call` and delivers events via `sendMessage` and `triggerTurn`. Nothing is installed in `~/.omp`.
- **Claude Code** runs as `claude --mcp-config … --settings …`. `agentmgr mcp` provides tools. The `SessionStart` and `Stop` hooks use `asyncRewake`: one background `agentmgr claude-wait` per session prints actionable events and exits with code 2 to wake even an idle session. It rearms after each turn. The UI shows “Stop hook feedback”. Your settings stay intact. This avoids Claude Code channels, an experimental feature requiring organization approval.
- **Codex** starts a dedicated `codex app-server` with a socket under `$XDG_RUNTIME_DIR/agentmgr/` and the standard UI (`codex --remote unix://…`). agentmgr remains the parent of both. The server receives the agentmgr MCP server with preapproved tools and controller instructions via `-c`. A second WebSocket client (`internal/codexctl`) finds the UI thread and delivers events via `turn/start` once the thread is idle. Permission requests appear in your UI. Log: `~/.cache/agentmgr/codex-controller.log`.
- **OpenCode** (2.x) starts a private `opencode serve` on `127.0.0.1` with a random port and password, instead of OpenCode's shared background service, and the usual UI connected to it (`opencode --server …`, or `opencode mini --server …` with `agentmgr opencode mini`). agentmgr remains the parent of both and stops the server when the UI exits, also when the terminal closes or agentmgr is killed. The server gets the agentmgr MCP server (its tools offered directly and allowed) and the controller instructions only through `OPENCODE_CONFIG_CONTENT`; a value you set there is kept and extended, and nothing is written to your OpenCode configuration. A bridge (`internal/opencodectl`) follows the server's event stream and queues events into your session with `POST /api/session/:id/prompt {delivery:"queue"}`: OpenCode delivers them as soon as the agent finishes its current work, and never interrupts it. The target is the session you created, prompted, forked or opened last in this UI (OpenCode cannot report which session the UI shows); subagent sessions are never targets. Permission requests appear in your UI. `--server` and `--standalone` are rejected, and only the interactive UI starts (no `run`, `serve` or other subcommands). Log: `~/.cache/agentmgr/opencode-controller.log`.

Resume with the agent's own arguments to reconnect tools and events:

- `agentmgr omp --resume <id>` (`--continue`, `--restore`)
- `agentmgr claude --resume <id>` (`--continue`)
- `agentmgr codex resume <id>` (`resume --last`)
- `agentmgr opencode -s <ses_…>` (`-c`, resolved by agentmgr to the latest top-level session of the directory and passed as `--session`)

Ignore the `codex --remote unix://… resume …` hint on exit: that socket no longer exists. Use `agentmgr codex resume <id>` instead. Run only one controller because the manager uses a single event acknowledgment cursor.

## MCP tools

`start_session`, `list_sessions`, `get_session`, `send_message`, `answer_question`, `resolve_permission`, `interrupt_run`, `close_session`, `get_result`, `get_events`, `list_hosts`, `get_quota`.

Commands with side effects are idempotent by `command_id`. Retrying returns the original outcome; changing the payload yields `command_conflict`. Answering a closed, stale or unrelated question returns `question_closed`. SQLite resolves races between answering a question and the worker withdrawing it in a single atomic transaction.

### Schedule an isolated subagent run

Use a saved session in `agentmgr omp`, `agentmgr claude`, `agentmgr codex`
or `agentmgr opencode`. The scheduler binds to the calling controller,
not to a session ID in a prompt. Cline and Hermes are workers only.

Call `schedule_task` with a `command_id`, `prompt`, and **either** an
absolute `run_at` (RFC 3339 with offset, millisecond precision) **or** a
five-field `cron` and IANA `timezone`. For “in ten minutes”, calculate
the instant ten minutes from now. Examples:

```json
{"command_id":"reminder-1","prompt":"Remind me to check the build.","run_at":"2027-01-05T10:10:00+01:00"}
{"command_id":"weekly-1","prompt":"Summarize this week's open items.","cron":"0 9 * * MON","timezone":"Europe/Paris"}
```

- `list_schedules`, `get_schedule`, `edit_schedule` and `pause_schedule`
  manage the series. Use `paused: false` to resume. Pausing holds pending
  work; elapsed occurrences catch up on resume.
- `list_scheduled_runs` (optional `schedule_id`, `limit`, `offset`) and
  `get_scheduled_run` show individual occurrences, including the next cron
  occurrence. `edit_scheduled_run`, `reschedule_run` and
  `cancel_scheduled_run` change only a **pending** run. The original
  `occurrence` stays fixed when its `run_at` moves.
- `get_scheduled_result` by `run_id` reads the persisted final text or
  `no_text`, `interrupted`, `failed` or `ambiguous` outcome, together with
  the occurrence `prompt`, `attempt_id` and the worker's native
  `worker_session_id`. A reply is evidence of what the subagent said, not
  proof that an external action succeeded or background work finished.

The **manager**, not the terminal, starts a fresh local worker of the
same type in the registered project directory. It does not copy the
controller's conversation. Closing the terminal neither pauses schedules
nor cancels a running job. Keep `agentmgr serve` running; a stopped
manager cannot execute work. Only one attempt per controller runs at a
time. To stop future starts, pause the schedule before closing the session.

Workers use the manager's environment, credentials, configured binaries
and project settings. Make sure the service can find the CLI **and its
runtime** (for example `node` for an npm-installed Codex). Shell startup
files and interactive model or permission overrides are not inherited.
Don't schedule work that needs someone to answer an interactive prompt.

The manager saves the outcome before offering a short notice to the
original session. Resume that same interactive controller to receive
pending notices. One-shot `agentmgr claude -p` calls can schedule work
but do not start a background listener or consume pending notices.
A notice identifies the run, attempt and native worker session when
available. If delivery is uncertain the notice is not replayed; use
`get_scheduled_result` to retrieve the stored result. An `ambiguous`
attempt is never automatically repeated: inspect the native history and
external effects before scheduling a replacement.

**Upgrade:** reopen existing saved OMP controllers once with the updated
launcher from the original project so the manager learns where to run
their jobs. Keep `$XDG_STATE_HOME/agentmgr/controllers` (default
`~/.local/state/agentmgr/controllers`) private and intact. Controller keys
separate sessions, not processes running as the same OS user.

### Hand off a terminal session to a worker

Stop the original process first. Call `start_session` on the same host, as the same user and in the same directory:

```json
{
  "command_id": "handoff-1",
  "agent_type": "claude",
  "host": "local",
  "cwd": "/home/user/project",
  "resume_session_id": "bf93b17c-f870-4822-a59e-fdb58daaa208",
  "prompt": "Read the history and tell me where we left off."
}
```

Use the full native UUID from the CLI or a previous worker's `native_session_id`, not an agentmgr `ses_…` ID. To move an agentmgr worker into a terminal and back under the same card, use [manual takeover](#manual-takeover) instead. Claude and OMP use `--resume`. Codex uses `thread/resume` and a temporary `agentmgr_worker` MCP server to contact the controller. OpenCode takes its own session ID instead of a UUID: `ses_` followed by 26 letters and digits, such as `ses_d8be7f37fffequusAqKDCqizln` (`opencode session list`, or a worker's `native_session_id`); agentmgr's IDs (`ses_<uuid>`) are rejected. It is resumed with ACP `session/resume`, which fails for an unknown ID or a different `cwd`. Cline (`1797330136026_hbSyZ_cli`) and Hermes (a UUID) are resumed with ACP `session/load`; Hermes' loaded session is checked against its provenance because its `session/resume` would create a new session for an unknown ID. Omit it to start a new session.

Update the MCP server, manager and supervisor first. New `session_id` and `run_id` values confirm acceptance, **not successful recovery**. Wait for `session.ready` with the original UUID or a startup error. Prior agentmgr events are not replayed. The supervisor prevents duplicate use of IDs it knows about. For Claude, Codex, OMP, OpenCode, Cline and Hermes it also refuses a resume while another process of the user names the native ID in its arguments; a CLI opened through a picker (`claude --continue`) is not detected. Before returning to the terminal, call `close_session` and wait for `session.exited`. To continue with an open worker, use `send_message`.

### Session usage

`list_sessions` and `get_session` return `usage`: the current model, total tokens and per-model counts (uncached input, output, cache reads and writes, reasoning), plus subagent type, model, status and tokens. Totals include subagents. OMP reports only an aggregate token count for each subagent.

| Agent | Source |
| --- | --- |
| Claude | `modelUsage` and task events |
| OMP | `message_end` and `task` progress |
| Codex | `thread/tokenUsage/updated`, `subAgentActivity` |
| Hermes | `usage` in the ACP `session/prompt` response |
| OpenCode | `usage` per turn in the ACP `session/prompt` response, summed by agentmgr; only this worker's turns, without subagents |
| Cline | No token counts over ACP |

The supervisor sends a snapshot at most once every five seconds and before a run ends. The manager keeps only the latest snapshot, outside the event log. It does not calculate costs.

### Subscription quotas

`get_quota` queries each host via `omp usage --json` for all signed-in OMP accounts and `account/rateLimits/read` on a short-lived `codex app-server` for the Codex CLI account. It reports the percentage used and reset time for each window, discarding email addresses, account IDs and authentication error text. Claude Code subscription quotas are not available programmatically outside OMP.

## How it works

### Questions

Workers can ask the controller questions via `ask_controller`:

- OMP: host tool registered via RPC `set_host_tools`. Interactive `select/input/editor` requests become questions; `confirm` becomes a permission request.
- Codex: dynamic tool in `thread/start{dynamicTools}`, requiring `experimentalApi`. Native `request_user_input` also becomes a question.
- Claude: MCP tool from `agentmgr worker-tools`. Hermes receives the same tool via ACP `session/new{mcpServers}`.
- OpenCode: the same MCP tool via `session/new{mcpServers}`. OpenCode 2.x offers session MCP servers as Code Mode tools, so the model calls them inside its `execute` tool (`tools.agentmgr.ask_controller(…)`). OpenCode's own `question` tool reaches agentmgr as an ACP form elicitation (`elicitation/create`): each field becomes a controller question, options are offered as options, an answer matching no option goes into OpenCode's free-text field, and an unusable answer (a number out of range, say) is asked again.
- Cline ignores session MCP servers. It can only leave a question in the final message of a turn.

### Permissions

The agent's own settings (project configuration, `~/.codex` or `.claude`) determine when it asks. agentmgr forwards these requests as `permission.required`. Only the controller can respond with `resolve_permission`.

- Claude: native `PermissionRequest` hook. If Claude policy disables it, no requests arrive through it.
- Codex: `item/commandExecution/requestApproval`, `item/fileChange/requestApproval`, `item/permissions/requestApproval`, `mcpServer/elicitation/request`.
- OMP: `confirm`.
- Cline, Hermes and OpenCode: ACP `session/request_permission`, using only `allow_once` or `reject_once`, never persistent approvals. OpenCode asks according to its `permissions` rules (by default it allows everything). Rejecting a request ends OpenCode's turn; agentmgr then completes the run with a note that the reason could not be passed over ACP.

Approvals apply once by default. If Claude supplies `options`, get explicit user consent for the exact rule and where to save it before passing `allow: true` and an `option` ID from that request. Claude applies the rule. Never send `option` with a denial.

Without `claude_permission_mode`, workers use the `claude -p` default, which may differ from the terminal. Set `"claude_permission_mode": "auto"` in the agentmgr configuration **on the worker host** to enable Claude's native automatic review for new workers there. Other modes are `manual`, `acceptEdits`, `plan` and `dontAsk`, subject to CLI support.

With `approvals_reviewer = "auto_review"` in `~/.codex/config.toml`, Codex reviews requests itself. To forward them to the controller, set this in the agentmgr configuration:

```json
{"codex_args": ["-c", "approvals_reviewer=\"user\""]}
```

### Completion

OMP reports `prompt_result{status, sessionSettled:true}` after continuations and subagents settle. Claude sends a `result` frame. Codex sends `turn/completed`. Cline, Hermes and OpenCode return `stopReason` in the `session/prompt` response. OpenCode's subagents run in the background and can outlive the turn: agentmgr follows them (`opencode/session/child_update`) and, when the last one finishes, sends one more turn asking the agent to finish with their results, so the run ends after them. For Codex, Cline, Hermes and OpenCode, messages queued with `send_message` during a turn start another turn in the same run, so the run finishes only once. Only an explicit `report_task_complete` produces `task.completed`. Otherwise the task outcome is `unknown`.

### Failures

The supervisor detects process exits (`agent.crashed` and `run.failed` with the exit code or signal). A watchdog runs in a separate goroutine and tracks timestamps:

- `session.start_failed`: startup exceeded its deadline.
- `run.stalled`: suspected lack of progress. Waiting for input does not start the timer. Active tools have their own deadline.
- `agent.unresponsive`: a probe failed (OMP `get_state` or Codex `thread/read`).

OpenCode's provider errors end the run with `run.failed` naming the error and HTTP status, for example `Internal error [provider.internal, HTTP 500]`.

Losing the host connection produces `agent.unreachable`, not a crash report: the process state is unknown. On reconnect, the manager checks the snapshot and reports `agent.recovered` or `agent.crashed{supervisor_restarted}`.

### Event delivery

Events go to SQLite before streaming over SSE. The OMP receiver delivers actionable events as messages with `attribution: "agent"` via `followUp` and `triggerTurn`, immediately if idle or after the current turn. It only acknowledges housekeeping events (`session.starting`, `run.started`, `session.ready`, `*.resolved`).

The receiver acknowledges a continuous sequence after delivery appears in session history. It recognizes replays by `event_id`. Missing history produces `stream.gap` with a snapshot. If the manager is unavailable for more than 45 seconds, the receiver sends one local notice and another when it reconnects.

The Codex and OpenCode bridges acknowledge an event once the agent has accepted it: Codex when the turn starts, OpenCode when the queued message is stored in the session. The OpenCode bridge keeps one message queued at a time and sends what arrived meanwhile together after OpenCode delivered it. A message is registered before it is posted and keeps its ID when a post is retried, and bookkeeping acknowledgements never pass a message OpenCode has not accepted. If you interrupt the turn it waits behind, it posts the same message again (same ID, so it is not duplicated) to wake the session. If you move to another session while it is still queued, it is withdrawn from the old session (`DELETE /api/session/:id/inbox/:msg`) and its events go to the new one. After the event stream reconnects (OpenCode does not replay events), the bridge checks the session's inbox for it. If you remove it from the queue in the UI, it is not offered again. If the bridge stops for good, agentmgr says so when the UI exits.

## Limitations

- Anyone with access to the manager socket (mode `0600`) can act as the single controller.
- **Restarting the manager stops local workers** because the local supervisor is built in. They report `agent.crashed{supervisor_restarted}`. Remote workers survive. Restarting a supervisor stops its own workers (`KillMode=control-group`).
- The supervisor log lives in memory. Restarting the supervisor loses events the manager has not acknowledged.
- Killing `codex app-server` with `kill -9` can leave a sandboxed command running in its own session. Normal shutdown does not.
- Claude supports neither `probe` nor `steer`. Only phase deadlines detect stalls.
- OpenCode lacks `probe`. A permission denial cannot carry a reason and ends its turn. Interrupting a run that waits for background subagents does not stop them over ACP; they stop when the worker is closed. The final turn after background subagents is an agentmgr message in the session history. Worker MCP tools are Code Mode tools in OpenCode 2.x. Answering OpenCode's `websearch.provider` question may store OpenCode's own web-search preference. A steer that races the end of OpenCode's turn can stay queued in OpenCode until the next message. A run waits for background subagents until OpenCode reports their end. As a controller, the target session is inferred from what you do in the UI, and any new root session on the private server (also one OpenCode creates itself) becomes the target. The private server's password is in OpenCode's environment, so commands the agent runs can reach its API; they already run as your user.
- Cline and Hermes lack `probe` and `steer`. Cline also lacks structured questions, `report_task_complete` and token accounting. Hermes denies permissions after 60 seconds and waits at most 300 seconds for answers. See [ACP workers and tested versions](docs/acp-workers.md).
- Remote hosts require Linux with `systemd --user`. Adding a host takes effect immediately; changing or removing one requires a manager restart.

## Development

```bash
make test   # go test -race ./... + bun test (receiver)
make lint
```

End-to-end checks against real agents are opt-in; see [ACP workers](docs/acp-workers.md#проверка). For OpenCode, with an isolated home, configuration and a local scripted model:

```bash
AGENTMGR_ACP_E2E_OPENCODE=$(command -v opencode) go test -run TestE2EOpenCode -v ./internal/adapter/acp/
AGENTMGR_OPENCODE_E2E=$(command -v opencode) go test -run TestE2EBridgeOnOpenCode -v ./internal/opencodectl/
```
