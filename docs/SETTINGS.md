# Settings

Put these in `settings.env`, next to `server.py`, one `NAME=value` per line. Start from [`settings.env.example`](../settings.env.example). The file is read when the server starts, so restart after a change:

```bash
service/control.sh restart server
```

A variable already set in the environment wins over the file.

## Access

| Variable | Default | Meaning |
|---|---|---|
| `CSM_ALLOW_WRITE` | `0` | `1` lets the client send prompts, start sessions and answer approvals. `0` is read-only |
| `CSM_ALLOWED_ROOTS` | empty | Folders Claude may be run in, separated by `:`. Subfolders are included. Add more one at a time with `jobs.py grant` |
| `CSM_ALLOWED_SESSIONS` | empty (any) | Only these session ids or names accept prompts, separated by commas |
| `CSM_PERMISSION_MODE` | `default` | Permission mode when neither the call nor a saved default gives one: `default` (Manual), `auto`, `acceptEdits`, `plan` or `dontAsk` |
| `CSM_ALLOWED_PERMISSION_MODES` | those five | Modes a caller may choose. `bypassPermissions` is never listed here; it needs `jobs.py grant <folder> --bypass-permissions` |
| `CSM_REMOTE_APPROVALS` | `1` | `0` stops approvals from being answered remotely |
| `CSM_APPROVAL_TIMEOUT` | `3600` | Seconds before an unanswered permission request is denied |

## Jobs

| Variable | Default | Meaning |
|---|---|---|
| `CSM_MAX_CONCURRENT_JOBS` | `3` | Jobs running at once, across sessions |
| `CSM_JOB_TIMEOUT` | `14400` | Seconds a job may run before it is stopped |
| `CSM_MAX_BUDGET_USD` | none | Spending cap per job |
| `CSM_DUPLICATE_WINDOW` | `600` | Seconds within which an identical prompt counts as a retry |
| `CSM_KEEP_AWAKE` | `1` | Keep the Mac from idle sleep while a job runs |
| `CSM_CLAUDE_BIN` | newest found | Claude Code to run. By default the newest on your PATH or bundled with Claude Desktop |
| `CSM_OPEN_IN_DESKTOP` | `when_done` | `never` stops adding copies and new sessions to Claude Desktop when their job ends |
| `CSM_AUTO_RELEASE_QUIET` | `300` | For `when_open="release"`: seconds the chat selected in Claude Desktop must be quiet before it is freed |
| `CSM_RELEASE_MIN_AGE` | `10` | Seconds a Claude Desktop process must have run before it can be released |

## Notifications and events

| Variable | Default | Meaning |
|---|---|---|
| `CSM_SLACK_WEBHOOK_URL` | none | Slack incoming webhook to post to |
| `CSM_WEBHOOK_URL` | none | Any URL that accepts a JSON POST |
| `CSM_WEBHOOK_SECRET` | none | Signs webhook bodies (`X-CSM-Signature: sha256=…`) |
| `CSM_NOTIFY_EVENTS` | `completed,failed,waiting_for_approval,interrupted` | Which job events notify |
| `CSM_EVENTS` | `1` | `0` turns MCP Events off |

## Server

| Variable | Default | Meaning |
|---|---|---|
| `CSM_TOKEN` | read from `.token` by the scripts | The key every HTTP request needs, 24 characters or more |
| `CSM_HOST` / `CSM_PORT` | `127.0.0.1` / `8765` | Where it listens. If you change the port and use a named tunnel, change it in `cloudflared.yml` too |
| `CSM_DATA_DIR` | `./data` | Job database, logs and audit log |
| `CSM_REDACT` | `1` | `0` turns off masking of keys and tokens in returned text |
| `CSM_SEARCH_SECONDS` | `25` | Longest time a search spends reading conversation text |
| `CSM_STATELESS_HTTP` | `1` | `0` keeps a session per connection, so a restart makes the client reconnect |
| `CSM_DEPLOY_HEALTH_TIMEOUT` / `CSM_DEPLOY_TEST_TIMEOUT` | `90` / `1500` | Seconds a deploy waits for the restarted server, and for the tests |

## Where sessions are read from

| Variable | Default | Meaning |
|---|---|---|
| `CLAUDE_CONFIG_DIR` | `~/.claude` | Where Claude Code keeps sessions |
| `CSM_DESKTOP_DIR` | `~/Library/Application Support/Claude` | Where Claude Desktop keeps session names and Cowork data |
| `CSM_COWORK` | `1` | `0` leaves Cowork sessions out |
