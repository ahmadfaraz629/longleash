# How it works

Longleash reads the files the Claude apps already keep on your Mac, and runs prompts with the official `claude` command line. It never signs in to claude.ai and never types into another program's window.

- [Where sessions come from](#where-sessions-come-from)
- [How jobs run](#how-jobs-run)
- [Sessions that are open somewhere](#sessions-that-are-open-somewhere)
- [Messages into a running job](#messages-into-a-running-job)
- [Approvals](#approvals)
- [Allowed folders and bypass](#allowed-folders-and-bypass)
- [Defaults](#defaults)
- [Copies and Claude Desktop](#copies-and-claude-desktop)
- [Events and notifications](#events-and-notifications)
- [Releases and deploys](#releases-and-deploys)
- [Why Cowork is read-only](#why-cowork-is-read-only)

## Where sessions come from

| Type | Read from | History |
|---|---|---|
| Claude Code (terminal and desktop) | `~/.claude/projects/`; names from Claude Desktop's own records | Full |
| Cowork on this Mac | Claude Desktop's `local-agent-mode-sessions` folder | Full |
| Cowork in the cloud | The copy Claude Desktop keeps in its cache | Only what the app has loaded, as fresh as the last time you opened the chat there |

Only names, times, folders, models and conversations are read. Account details, cookies and sign-in tokens are not.

Long conversations continue in a new file after they're compacted. Longleash shows the chain as one session, as the app does. Search checks ids first, then names (small typos are fine), folders and what was said.

## How jobs run

- `send_prompt` and `start_session` save a job in `data/jobs.sqlite3` and return its id at once.
- Each job runs in its own background process, so it carries on if ChatGPT disconnects, a request times out or the server restarts.
- The job resumes the session in its own folder with `claude -p --resume <id>`. The reply is added to the same session.
- One job at a time per session, in order. Up to 3 jobs run at once across sessions.
- An identical prompt to the same session within 10 minutes counts as a retry and returns the first job.
- If a job's process dies, the job is marked `interrupted`. It's never run again by itself, so finished work isn't repeated.
- The Mac is kept from idle sleep while a job runs.

`cost_usd` is filled in only when the job's own cost is known. Claude Code reports a running total for the whole session, which is in `session_cost_usd`.

## Sessions that are open somewhere

A session can be open in Claude Desktop or a terminal when a prompt arrives. That program keeps the conversation in memory and doesn't see turns another process adds. Its next message would then split the conversation in two. So Longleash never writes to a session while something else holds it, even if it's idle.

It looks at Claude Code's own list of running processes (`~/.claude/sessions/`), at running `claude` processes and at when the conversation was last written.

`when_open` decides what happens then:

| Value | What it does |
|---|---|
| `wait` (default) | The job waits and starts by itself once the session is free |
| `fork` | Runs now, in a named copy with the full history. The original isn't touched |
| `release` | If Claude Desktop holds the session **idle**, frees it and runs in the session itself. Otherwise waits |

While a job waits, its `session_state` says what holds the session and what would free it:

| State | Meaning |
|---|---|
| `open_idle` | Open, but Claude isn't working. Claude Desktop lets go by itself after 15 to 30 minutes, unless Remote Control is on for that chat |
| `active` | Claude is working in it |
| `waiting_for_input` | Claude is waiting for you there: a permission prompt or a question |
| `possibly_open` | A Claude process works in the same folder, but doesn't say on which session |

### Releasing a session

`release_session`, and `when_open="release"`, stop the idle process Claude Desktop keeps for a chat. They send it SIGINT, which Desktop treats like its own idle stop. They do this only when:

- the process belongs to Claude Desktop, not a terminal or another program;
- Claude Code reports it idle, and the last turn finished;
- it has run for at least 10 seconds;
- the session is in an allowed folder.

The automatic kind is stricter. It leaves alone any chat with Remote Control on, and the chat selected in Desktop until it has been quiet for 5 minutes.

**Don't open a chat in Claude Desktop while a job is running in it.** Desktop would start a second process on the same conversation.

## Messages into a running job

`send_prompt` takes a `delivery_mode`:

| Mode | What happens |
|---|---|
| `queue` (default) | A new job, after the current one |
| `send_now` | Goes into the running job. Claude reads it after the tool call it's on |
| `interrupt` | Stops Claude's current step, then delivers the message. Work already done stays |

`get_message_status` shows whether the message reached Claude. If it can't be delivered it's rejected with the reason; it's never quietly queued or copied instead. This works only for jobs Longleash started, not for sessions open in Desktop or a terminal.

## Approvals

When Claude wants to do something your Claude Code rules don't already allow, the job becomes `waiting_for_approval`. ChatGPT shows you the request and answers with `respond_to_approval`. An answer covers that one action and never adds a rule. Unanswered requests are denied after an hour.

Your own allow and deny rules in Claude Code's settings files apply first, in every mode.

## Allowed folders and bypass

Jobs run only in folders from `CSM_ALLOWED_ROOTS`, or folders you approve yourself:

```bash
.venv/bin/python jobs.py grant <folder>                         # Claude still asks
.venv/bin/python jobs.py grant <folder> --bypass-permissions    # Claude never asks there
.venv/bin/python jobs.py grants
.venv/bin/python jobs.py revoke <folder>
```

- `grant` works only in a real terminal and asks you to type a word. No MCP tool can approve a folder. A job that asks before commands can't do it without your say either, but **a job already in bypass mode could**, through the shell.
- `--for 8h` makes an approval end by itself.
- It refuses your home folder and any folder that contains Longleash. Bypass in Longleash's own folder needs `--include-server-folder` as well, because a job there could change the server itself.
- Bypass is checked when a job is sent and again when it starts. Every use is in the audit log.

Every job runs with rules that keep Claude's file tools away from the key, the connector URL, `settings.env`, `data/` and `~/.cloudflared`, in every mode. **In bypass mode, shell commands can still read those files.** That's why bypass should stay limited to folders where you accept it.

## Defaults

`set_defaults`, or `jobs.py defaults` in Terminal, sets once what a call leaves out: permission mode, model, effort and `when_open`. For each one, in order:

1. what the call says;
2. for the model of a resumed session, the session's own model;
3. the closest folder's default;
4. the default for all projects;
5. for the permission mode, `CSM_PERMISSION_MODE`;
6. Manual mode, and Claude Code's own model and effort.

`get_job_status` shows where each came from in `settings_from`. Bypass can be a folder's default only through its approval: `jobs.py grant <folder> --bypass-permissions --default-bypass`. If a default would be bypass where it isn't allowed, the job runs in Manual mode instead.

## Copies and Claude Desktop

Claude Desktop lists only sessions it knows about. When a job made a copy or a new session, Longleash names it and opens `claude://resume?session=<id>` once the job ends, which adds it to Desktop. That brings Desktop to the front. Turn it off with `CSM_OPEN_IN_DESKTOP=never`.

Desktop picks its own permission mode when you carry on there. It never takes bypass over from another program.

## Events and notifications

- **Slack or a webhook:** set `CSM_SLACK_WEBHOOK_URL` or `CSM_WEBHOOK_URL` to hear when a job finishes, fails, needs approval or is interrupted.
- **MCP Events:** ChatGPT can subscribe to job events instead of asking again and again. ChatGPT decides where it uses this; in testing, Work chats and scheduled agents did and normal chats didn't. Callbacks must be HTTPS on a public address, pass a signed challenge first, and are signed. Text is masked.

## Releases and deploys

`deploy.py release` (or `deploy_server`) checks that the code compiles, runs the test suite, copies the code to `releases/`, starts a trial server from that copy, then switches the live server over in place. If the new version doesn't answer, it goes back by itself. Running jobs aren't interrupted, and ChatGPT doesn't need to reconnect.

Until the first deploy, the server runs the code in the project folder.

## Why Cowork is read-only

There's no documented way for another program to send a prompt into an existing Cowork session. (Checked in December 2026.)

- **Cowork on this Mac** runs inside Claude Desktop's virtual machine. Resuming its conversation outside would run its tools on your Mac instead, against folders that aren't there.
- **Cowork in the cloud** runs on Anthropic's servers and is reached through the Claude apps. The other way in would be their private web API with your login cookie, which Longleash doesn't use.

So `send_prompt` to a Cowork session sends nothing. It returns the session's name, where it runs and the steps to send the prompt in the Claude app.
