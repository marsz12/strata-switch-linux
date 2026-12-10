# strata-switch

Local addition on top of Strata: **Strata + ComfyUI + multi-agents on one GPU**.

Layout:

- `switch-linux.py` — supervisor + dashboard backend (`:8081`). Starts/stops the
  stack as child processes, applies ready Strata launch presets, passes launch
  options (batch, conversation-cache budget — fixed MiB or a percent token such as
  `"70%"` of free RAM resolved at launch — and SSD spill) to serve as `user_args`.
- `relay-sy/relay-sy.py` — orchestrator (`:8080`): OpenAI-compatible entry for all
  agents, engine-slot semaphore, chat/render GPU arbitration (`heavy_task` graphs
  fully unload the engine; light graphs resize the expert cache), workflow registry
  client (`/wf/run`, `/wf/register`).
- `dashboard.html` — the switch dashboard.
- `keeper.sh` / `start-all.sh` / `stop-all.sh` / `run-switch.sh` — lifecycle scripts
  (paths relative to the scripts, no hardcoded home directory).
- `strata-switch.service` — optional systemd unit (uses `%h`, run from a root shell
  install only; the keeper is the normal path).

Setup, engine build and the beta status of the workflow path are described in the
**strata-switch** section at the top of the repo-root `README.md` — start there.
In short: compile the engine from this repo first, create a Strata preset serving
on port **8082** for relay, then run `start-all.sh`.

Workflow graphs (`relay-sy/data/workflows/`) are deliberately **not** in this repo:
they are beta/raw project content, continuously rebuilt on the deployment host,
and gitignored. Runtime logs (`*.log`, `*.err`, `*.pid`) are likewise gitignored
and created on first run.
