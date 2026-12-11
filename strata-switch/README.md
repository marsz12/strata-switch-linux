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
- **Video input (relay-side)**: `video_url` / `input_video` / `video` parts are
  decoded by ffmpeg into JPEG frames (fps 2.0, ≤120 frames ≈ first 60 s, 360 px,
  black-bar cropdetect) with `<t seconds>` labels. Config: the `video` block in
  `relay-sy.json` (`ffmpeg`/`ffprobe` paths, `fps`, `max_frames`, `max_side`,
  `quality`, `max_mb`, `cache`, `crop`).
- `dashboard.html` — the switch dashboard.
- `keeper.sh` / `start-all.sh` / `stop-all.sh` / `run-switch.sh` — lifecycle scripts
  (paths relative to the scripts, no hardcoded home directory).
- `strata-switch.service` — optional systemd unit (uses `%h`, run from a root shell
  install only; the keeper is the normal path).

Setup, engine build and the beta status of the workflow path are described in the
**strata-switch** section at the top of the repo-root `README.md` — start there.
In short: compile the engine from this repo first, create a Strata preset serving
on port **8082** for relay, copy the example configs
(`cp switch.example.json switch.json` and
`cp relay-sy/relay-sy.example.json relay-sy/relay-sy.json`) and adjust the paths
for your host, then run `start-all.sh`. Live configs are gitignored
(host-specific); the examples carry placeholders for the control-component
version, the ComfyUI venv and your preset's launch args.

Video input setup: install ffmpeg/ffprobe (e.g. static build in `~/.local/bin`),
set `video.ffmpeg` / `video.ffprobe` in `relay-sy.json`, restart relay, then send
video as normal chat content parts. Only the first ~60 s are sampled per request —
read longer videos in ~60 s chunks.

Workflow graphs (`relay-sy/data/workflows/`) are deliberately **not** in this repo:
they are beta/raw project content, continuously rebuilt on the deployment host,
and gitignored. Runtime logs (`*.log`, `*.err`, `*.pid`) are likewise gitignored
and created on first run.
