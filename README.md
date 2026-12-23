# Longleash

**Drive Claude Code on your Mac from ChatGPT, with you holding the other end.**

Longleash is an [MCP](https://modelcontextprotocol.io) server that runs on your Mac. It lets ChatGPT (or any MCP client) find, read and search your Claude Code sessions. If you turn it on, ChatGPT can also send prompts to them, start new ones and follow the work. Claude does the work on your Mac, in your folders, with your Claude account. When Claude needs permission, the question comes to you in ChatGPT.

```mermaid
flowchart LR
    A[ChatGPT] -- HTTPS + key --> B[Cloudflare tunnel]
    B --> C[Longleash on your Mac]
    C -- reads --> D[Your Claude sessions]
    C -- runs jobs with --> E[Claude Code]
    E --> F[Your project folders]
```

What you can ask ChatGPT once it's connected:

- "Find my session about the checkout bug and tell me where it got to."
- "Send that session: run the tests and fix what fails."
- "Start a new session in my-app and review PR 123."
- "What is Claude doing right now? Tell it to leave the API alone."

> [!WARNING]
> The connector URL contains your key. Anyone who has it can read your Claude sessions and, with write mode on, run Claude on your Mac. Treat it like a password, and read [Security](#security) before you turn on write mode.

## What you need

- A Mac. The background service and the Claude Desktop features are macOS only.
- Python 3.10 or newer. The setup script installs it with Homebrew if it's missing.
- [Claude Code](https://code.claude.com/docs), signed in. Claude Desktop is optional.
- For ChatGPT: an account that can add custom MCP connectors (Developer mode), and `cloudflared`, which the tunnel script installs with [Homebrew](https://brew.sh).

## Set it up

### 1. Install and start the server

```bash
git clone https://github.com/ahmadfaraz629/longleash.git
cd longleash
cp settings.env.example settings.env
"./1 Setup and Start.command"
```

This creates a Python environment, makes your key (in `.token`) and starts the server in the background. You can also double-click the file in Finder. At the end it shows the status:

```
Longleash
  Server   running in the background (process 12345, release working copy, 4 tools)
  Tunnel   stopped
```

It starts **read-only**: 4 tools that list, read and search your sessions. It listens only on your own Mac until you start a tunnel.

### 2. Give it an address ChatGPT can reach

ChatGPT runs in the cloud, so your Mac needs a public HTTPS address. The quickest way needs no account:

```bash
"./2 Start ChatGPT Tunnel.command"
```

It prints your connector URL, which looks like `https://something.trycloudflare.com/mcp?key=...`. Leave that window open. This address changes every time you start the tunnel. For one that never changes, see [A stable URL](#a-stable-url).

### 3. Connect ChatGPT

1. In ChatGPT, open **Settings**, find the apps, connectors or plugins page, and turn on **Developer mode** under its advanced settings. (OpenAI moves and renames this page from time to time.)
2. Create a connector:
   - **Name:** Longleash
   - **URL:** the whole URL from step 2, including `?key=...`
   - **Authentication:** none. The key in the URL is the password.
3. In a new chat, ask: *"Use Longleash to list my recent Claude sessions."*

If you lose the URL, `service/control.sh url` copies it to the clipboard.

### 4. Let ChatGPT send prompts (optional)

Read [Security](#security) first. Then:

1. Sign in the `claude` command line once. Claude Desktop's own sign-in doesn't count.
   ```bash
   claude auth login
   ```
2. In `settings.env`, turn on write mode and name the folders Claude may work in:
   ```bash
   CSM_ALLOW_WRITE=1
   CSM_ALLOWED_ROOTS=/Users/you/code/my-app:/Users/you/code/another-app
   CSM_PERMISSION_MODE=default
   ```
3. Restart the server:
   ```bash
   service/control.sh restart server
   ```
4. In ChatGPT, open the connector's settings and click **Refresh tools**, then start a new chat.

Try: *"Start a new Claude session in my-app and ask it to summarise the README."*

## A stable URL

With a domain on a free Cloudflare account, the address never changes and the tunnel reconnects by itself. Do this once:

```bash
cloudflared tunnel login                                   # opens the browser: sign in, pick your domain
cloudflared tunnel create longleash                        # prints the tunnel id, writes ~/.cloudflared/<id>.json
cloudflared tunnel route dns longleash longleash.<your domain>
cp cloudflared.example.yml cloudflared.yml                 # then fill in the tunnel id, your user name and domain
"./2 Start ChatGPT Tunnel.command"
```

The tunnel now runs in the background, so you can close the window. Put the new URL in ChatGPT; it's the last time you need to.

## Everyday use

| To | Run |
|---|---|
| See what's running | `service/control.sh status` |
| Start, stop or restart | `service/control.sh start` / `stop` / `restart` (add `server` or `tunnel` for one of them) |
| Read the logs | `service/control.sh logs server -f` |
| Copy the ChatGPT URL | `service/control.sh url` |
| Start when you log in | `service/control.sh login on` (the tunnel part needs the stable URL) |
| Do all this from a menu | `"./3 Server Control.command"` |
| Watch a job live | `.venv/bin/python jobs.py watch <job_id>` |

## What ChatGPT can do

**Always on (read-only):**

| Tool | What it does |
|---|---|
| `list_sessions` | Recent sessions: name, project, last message, whether it's running |
| `read_session` | One session's conversation, optionally with tool calls |
| `search_sessions` | Find sessions by name, id, folder or what was said |
| `session_sources` | What was found where, and the current settings |

**With write mode on:**

| Tool | What it does |
|---|---|
| `send_prompt` | Send a prompt to a session. It can wait its turn, join the running job (`send_now`) or stop the current step first (`interrupt`) |
| `start_session` | Start a new session in an allowed folder |
| `get_job_status`, `get_job_progress`, `get_job_result`, `list_jobs`, `get_message_status` | Follow the work |
| `respond_to_approval` | Allow or deny one action Claude asked about |
| `cancel_job` | Stop a job |
| `set_defaults` | Set the permission mode, model, effort and more once, for all projects or one folder |
| `open_in_desktop`, `release_session` | Show a session in Claude Desktop, or free one it holds open but idle |
| `project_permissions`, `server_status` | What jobs may do in a folder and why; what the server is running |
| `deploy_server`, `rollback_server` | Test and switch to changed server code, or go back |

Every prompt is a background job: ChatGPT gets a job id at once, and Claude keeps working if ChatGPT disconnects or the server restarts. Replies go into the same session, so they're there when you open it on your Mac.

Cowork sessions can be listed and read, not prompted. [Here's why](docs/HOW_IT_WORKS.md#why-cowork-is-read-only).

## Security

Longleash puts a door to your Mac on the internet. The key in the URL is the lock.

- **Keep the URL private.** Don't paste it into chats, issues or screenshots. If it leaks, [change the key](#change-the-key).
- **Reading isn't limited to the allowed folders.** Even in read-only mode, whoever has the URL can read all your Claude sessions, and those can contain code, secrets and client data. Common keys and tokens are masked in what's returned, but masking works on patterns and can miss some.
- **Prompts run only in folders you allowed**, in `settings.env` or with `jobs.py grant`. Keep that list short.
- **Claude's own permission system stays in charge.** In the default mode it asks before edits and most commands. You answer one action at a time.
- **Watch out for instructions hidden in content.** A web page, email or pull request that ChatGPT reads could try to make it send a prompt you didn't ask for. Set ChatGPT to ask before it uses the write tools.
- **Everything is logged.** Every prompt, approval, refusal and setting change goes to `data/audit.log`.
- **Stop the tunnel** when you don't need it: `service/control.sh stop tunnel`, or close the window of a quick tunnel.

### Bypass mode

In `bypassPermissions` mode Claude runs commands and edits files **without asking**. It's off everywhere, and no MCP tool can approve it. You allow it for one folder at a time, in Terminal, by typing a confirmation:

```bash
.venv/bin/python jobs.py grant /Users/you/code/my-app --bypass-permissions --for 8h
```

Whoever has your URL can then run anything as you, and shell commands aren't confined to that folder: they can reach the rest of your Mac, Longleash's key and settings included. `jobs.py grants` lists your approvals and `jobs.py revoke <folder>` removes one. For fewer questions without giving that up, try `auto` or `acceptEdits` first.

### Change the key

```bash
service/control.sh stop
rm .token
"./1 Setup and Start.command"
"./2 Start ChatGPT Tunnel.command"
```

Then put the new URL in ChatGPT. The old one stops working at once.

## Use it with Claude Desktop

No tunnel needed. Add this to `~/Library/Application Support/Claude/claude_desktop_config.json`, with your own path, and restart Claude Desktop:

```json
{
  "mcpServers": {
    "longleash": {
      "command": "/Users/you/longleash/.venv/bin/python",
      "args": ["/Users/you/longleash/server.py", "--stdio"]
    }
  }
}
```

## Troubleshooting

| Problem | What to do |
|---|---|
| ChatGPT can't connect | `service/control.sh status`. With a quick tunnel, the address changed if you restarted it: copy the new URL into ChatGPT |
| ChatGPT doesn't show a new tool or option | Click **Refresh tools** in the connector's settings, then start a new chat |
| "Port 8765 is used by another program" | Set `CSM_PORT` in `settings.env`, and the same port in `cloudflared.yml` if you have one |
| Jobs are refused because Claude isn't signed in | `claude auth login` |
| A folder is refused | Add it to `CSM_ALLOWED_ROOTS`, or run `.venv/bin/python jobs.py grant <folder>` |
| A job stays queued | Its `session_state` says why. Usually the session is open in Claude Desktop or a terminal; see [how open sessions are handled](docs/HOW_IT_WORKS.md#sessions-that-are-open-somewhere) |
| macOS won't open a `.command` file | Right-click it, choose **Open**, and confirm once |

## Update it

```bash
git pull
service/control.sh restart server
```

If you've used `deploy.py` or `deploy_server`, the server runs its deployed copy, not this folder. Run `.venv/bin/python deploy.py release` instead: it runs the tests, tries the new code on a spare port, switches over and rolls back by itself if something's wrong.

## Working on the code

```bash
.venv/bin/python tests/jobs_e2e.py
```

The suite starts a real server with a stand-in for Claude Code in a temporary folder, so it never touches your sessions or account. It takes about 5 minutes. To run its two halves at the same time:

```bash
CSM_TEST_PART=main .venv/bin/python tests/jobs_e2e.py & CSM_TEST_PART=deploy .venv/bin/python tests/jobs_e2e.py & wait
```

| File | What's in it |
|---|---|
| `server.py` | The MCP server and its tools; finds and reads sessions |
| `jobs.py` | Background jobs, approvals, folder grants, defaults |
| `events.py` | MCP Events, so ChatGPT can be told when a job ends |
| `deploy.py`, `launch.py` | Tested releases and rollback |
| `chromium_cache.py` | Reads the cloud Cowork chats Claude Desktop has cached |
| `common.py` | Settings and masking of secrets |
| `service/` | Runs the server and tunnel in the background |

More detail: [How it works](docs/HOW_IT_WORKS.md) · [All settings](docs/SETTINGS.md)

## Good to know

- This is an independent project. It isn't made or endorsed by Anthropic or OpenAI.
- It relies on files and behaviour of Claude Code and Claude Desktop that aren't documented, such as where sessions are stored. An update to either can break parts of it. Last tested with Claude Code 2.1.345 and Claude Desktop 19.9903.1.
- Jobs use your Claude plan and its limits.

## License

[MIT](LICENSE)
