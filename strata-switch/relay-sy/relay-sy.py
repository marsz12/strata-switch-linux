#!/usr/bin/env python3
# relay-sy v0.2.0 — stack orchestrator: single entry :8080, stdlib only, Python 3.13.
#
#   - /v1/chat/completions (+ /v1/models, other chat paths) — proxy to serve;
#     admission: engine slot semaphore (engine gate), no queue, priorities or tags.
#     The engine loads lazily before the first request, SSE streaming (chunked) is preserved.
#   - Workflow registry: POST /wf/register|/wf/run (+async), GET /wf (schemas + sha1),
#     GET /wf/status/<job_id>, GET /v1/tools + transparent comfy proxy under /comfy/...
#     Before a render: heavy_task graph — full engine unload (exit-flush writes KV
#     to the SSD spill), otherwise VRAM resize for comfy; comfy comes up via the supervisor
#     :8081 /api/start?id=comfy. A comfy crash is detected by fingerprint/health-gate.
#   - KV is held by the Strata engine (conversation-cache RAM + SSD spill + exit-flush on QUIT);
#     no file slots/lanes, handover = switching the current session in the engine.
#   - Fault tolerance: timeouts on all HTTP calls; comfy not responding — the job errors
#     and the engine comes back; serve died during chat — 503; SIGTERM — drain.
#
# Key timings and thresholds — in relay-sy.json next to this file.


import base64
import hashlib
import json
import os
import random
import re
import shutil
import signal
import socket
import socketserver
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler

VERSION = "relay-sy/0.2.0"

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

HERE = os.path.dirname(os.path.abspath(__file__))
CFG_PATH = os.path.join(HERE, "relay-sy.json")
PID_PATH = os.path.join(HERE, "relay-sy.pid")

DEFAULT_CFG = {
    "listen_host": "127.0.0.1",
    "listen_port": 8080,
    "serve_base": "http://127.0.0.1:8082",      # Strata serve (OpenAI-compatible)
    "comfy_base": "http://127.0.0.1:8188",      # ComfyUI
    "supervisor_base": "http://127.0.0.1:8081",  # switch-linux
    "comfy_component": "comfy",                  # comfy id in switch.json
    "auth_token": "",                            # empty = open access (donor)
    # --- KV slots (donor relay.json) ---
    "kv_slots_dir": "",                          # serve slot_save_path; empty = no chat registry/quarantine
    "kv_agents": "main",                         # scoped lanes ("three KV states" contract)
    "default_agent": "main",
    "kv_save_gap_s": 300,                        # trigger saves in chats: at most once per N s (SSD wear)
    "kv_save_growth_tok": 2000,                  # ...and only if the conversation grew by at least N tokens
    # --- KV-slot RAM tier (KV-TIER-RAM): tmpfs instead of SSD, spill when RAM is short ---
    "kv_min_free_gb": 2.5,                       # serve session-IO floor = 2560 MiB; below it — evict KV
    "kv_floor_gb": 2.5,                          # engine floor on restore (STRATA_SLOT_RAM_RESERVE_GIB)
    "kv_headroom_gb": 0.0,                       # headroom above size+floor (comfy evicts itself)
    "kv_chat": True,                             # KV per chat: chat-<hash>.kv (donor v0.3.10)
    "kv_chat_max": 10,
    "miner_hold_path": "",                       # directory of the load_hold TTL file (donor v0.2.4b); empty = off
    # --- engine timings ---
    "load_wait_s": 900,                          # engine load budget (donor load_wait_s)
    "unload_wait_s": 180,
    "free_timeout_s": 90,                        # how long to wait for VRAM to actually drop
    "settle_after_unload_s": 2,
    "idle_unload_s": 600,                        # 0 = never unload the engine on idle
    "comfy_idle_free_s": 600,                    # 0 = never free comfy weights on idle
    "comfy_idle_stop_s": 900,                    # 0 = never stop the comfy process on idle
    "hold_starve_s": 600,                        # anti-starvation for chat behind a render-hold (donor)
    "prio_starve_s": 120,                        # anti-starvation in priority gates (donor v0.3.11)
    # --- scheduler ---
    "queue_cap": 64,                             # admission: too many waiters — 429
    "text_concurrency": 1,                       # parallel chats (donor: the engine has one slot)
    # --- request queue: primary agent (priority) ---
    "primary_hold_s": 120,                       # anti-starvation: how long others wait while the primary is queued
    "owner_batch_max": 3,                        # consecutive requests of one bot (except the primary) before queue handover
    "chat_quiet_s": 15,                          # chat quiet before a render (donor switchyard)
    "chat_wait_cap_s": 240,                      # chat-wait cap during a render before a forced load
    # --- pre-flight (donor switchyard.json) ---
    "vram_free_need_mib": 9000,
    "vram_total_mib": 12288,                     # RTX 3060; used as fallback
    "ram_need_gb": 45,                           # donor host_ram_need_gb; 0 = disable
    "ram_wait_s": 120,                           # how long to wait for RAM to free up
    # --- comfy ---
    "comfy_start_wait_s": 90,                    # wait for /system_stats after /api/start
    "comfy_start_stop_timeout_s": 60,            # wait for comfy to actually die after /api/stop
    "render_timeout_s": 3600,
    # --- images/workflows (v0.2.0) ---
    "public_base": "http://127.0.0.1:8080",      # base for building /view URLs
    "workflows_dir": "",                         # workflow registry; empty = data/workflows next to relay-sy.py
    "stuck_timeout_s": 600,                      # watchdog: no progress AND comfy not responding -> unresponsive
    "health_gate_n": 2,                          # after a comfy restart: N /system_stats responses before the first job
    "wf_jobs_ttl_s": 3600,                       # how long to remember finished async jobs
    # --- misc ---
    "notify_url": "",                            # event webhook; empty = off
    "drain_s": 60,                               # SIGTERM: wait for in-flight requests <= N s
    "log_file": "relay-sy.log",
}

def load_cfg():
    if not os.path.isfile(CFG_PATH):
        try:
            with open(CFG_PATH, "w", encoding="utf-8") as f:
                json.dump(DEFAULT_CFG, f, ensure_ascii=False, indent=2)
                f.write("\n")
            print(f"[relay-sy] created default config: {CFG_PATH}", flush=True)
        except OSError:
            pass
        return dict(DEFAULT_CFG)
    try:
        with open(CFG_PATH, encoding="utf-8") as f:
            cfg = json.load(f)
    except ValueError as e:
        print(f"[relay-sy] config corrupted ({e!r}) — using defaults", flush=True)
        return dict(DEFAULT_CFG)
    out = dict(DEFAULT_CFG)
    out.update({k: v for k, v in cfg.items() if v is not None})
    return out


CFG = load_cfg()

def num(key, default):
    try:
        return float(CFG.get(key, default))
    except (TypeError, ValueError):
        return float(default)

def cfg_int(key, default):
    return int(num(key, default))

SERVE = str(CFG.get("serve_base", "")).rstrip("/")
COMFY = str(CFG.get("comfy_base", "")).rstrip("/")
SUPERV = str(CFG.get("supervisor_base", "")).rstrip("/")
COMFY_COMP = str(CFG.get("comfy_component") or "comfy")
PUBLIC = str(CFG.get("public_base") or f"http://127.0.0.1:{CFG.get('listen_port', 8080)}").rstrip("/")
SLOT_DIR = os.path.expanduser(str(CFG.get("kv_slots_dir") or ""))
# --- KV-slot RAM tier (KV-TIER-RAM) ---
# The engine itself sets the floor for reading a session file (engine 0.1.69: 2560 MiB; no knob —
# STRATA_SLOT_RAM_RESERVE_GIB concerns batch slots). Relay has no floor knobs of its own
# anymore: it LEARNS the real floor from the serve response and computes from it.
ENGINE_FLOOR_GB = num("kv_engine_floor_gb", 2.5)
# Per-request KV policy: model = "<base>@keep|sub|drop|compress[:<slot-id>]"
POLICIES = ("keep", "sub", "drop", "compress")
VRAM_NEED = cfg_int("vram_free_need_mib", 9000)
# --- #533: render without unloading the engine ---
# Unloading kills the engine conversation RAM cache (our only warm prefix in
# the no-KV-lanes mode): 110k tokens get re-read from scratch. Expert-cache resize
# gives VRAM to comfy and keeps the process alive.
COMFY_VRAM_MODE = str(CFG.get("comfy_vram_mode") or "shrink")   # "shrink" | "unload"
SHRINK_RESERVE = cfg_int("comfy_shrink_reserve_mib", 6000)      # VRAM we ask to keep free
SHRINK_MIN_FREE = cfg_int("comfy_shrink_min_free_mib", 4000)    # below this — comfy goes with offload
VRAM_RESIZE_S = num("vram_resize_wait_s", 300)
SHRINK_MIN_AVAIL_GB = num("comfy_shrink_min_avail_gb", 12.0)   # below this — the render unloads the engine
COMFY_VIDEO_UNLOAD = bool(CFG.get("comfy_video_unload", False))
# false — video goes via resize (engine alive, cache intact, but comfy gets only ~6 GiB and heavy RAM-offload)
RESTORE_RESERVE_MIB = num("comfy_restore_reserve_mib", 512)   # reserve after a render: triggers expert-cache refill
RAM_NEED_GB = num("ram_need_gb", 45)
AUTH = str(CFG.get("auth_token") or "")
DEFAULT = re.sub(r"[^a-z0-9_-]", "", str(CFG.get("default_agent") or "main").lower())[:48] or "main"
CHAT_KV = bool(CFG.get("kv_chat", True)) and bool(SLOT_DIR)
CHAT_MAX = max(1, cfg_int("kv_chat_max", 10))
TEXT_CONC = max(1, cfg_int("text_concurrency", 1))
# how many requests to the engine at once: must match the engine --batch.
# The real cap comes from serve (concurrency.serving); this key is a ceiling.
ENGINE_SLOTS = max(1, cfg_int("engine_slots", TEXT_CONC))
# --- queue: primary agent (priority) -----------------------------------
# "primary" mode: requests of the PRIMARY_AGENT bot go first, others wait —
# the engine does not switch between KV lanes (handover costs ~40 s on a slow SSD).
LOAD_WAIT_S = num("load_wait_s", 900)
UNLOAD_WAIT_S = num("unload_wait_s", 180)
CHAT_QUIET_S = num("chat_quiet_s", 10)   # quiet gap after the last chat before a heavy (full-unload) render
FREE_TIMEOUT_S = num("free_timeout_s", 90)
SETTLE_S = num("settle_after_unload_s", 2)
RENDER_TIMEOUT_S = num("render_timeout_s", 3600)
DRAIN_S = num("drain_s", 60)

# donor paths: KV slots are written and read by serve ITSELF (slot_save_path in its config);
# SLOT_DIR is needed only for .stale quarantine and the chat-slot registry
CHATS_PATH = os.path.join(SLOT_DIR, "_chats.json") if SLOT_DIR else ""

# chat paths that go through the queue (donor CHAT_PATHS)
CHAT_PATHS = ("/v1/chat/completions", "/v1/completions", "/v1/responses",
              "/v1/messages", "/v1/embeddings", "/v1/rerank")
HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
       "te", "trailers", "transfer-encoding", "upgrade", "content-length", "date",
       "server"}

# v0.2.0: workflow registry + deterministic comfy crash detection
WF_DIR = str(CFG.get("workflows_dir") or "").strip() or os.path.join(HERE, "data", "workflows")
STUCK_TIMEOUT_S = num("stuck_timeout_s", 600)
HEALTH_GATE_N = max(1, cfg_int("health_gate_n", 2))
WF_JOBS_TTL = num("wf_jobs_ttl_s", 3600)

# ---------------------------------------------------------------------------
# Log: in-memory ring + file + stdout (like switch-linux: the supervisor tags
# component stdout lines and shows them in the dashboard)
# ---------------------------------------------------------------------------

class Log:
    def __init__(self, path, maxlen=4000):
        self.path = path
        self.maxlen = maxlen
        self.lines = deque(maxlen=maxlen)
        self.lock = threading.Lock()

    def add(self, msg, echo=True):
        line = f"{datetime.now():%F %T} {msg}"
        with self.lock:
            self.lines.append(line)
            try:
                with open(self.path, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
                if os.path.getsize(self.path) > 16 << 20:
                    os.replace(self.path, self.path + ".1")
            except OSError:
                pass
        if echo:
            try:
                print(line, flush=True)
            except Exception:
                pass

    def tail(self, n=120):
        with self.lock:
            return list(self.lines)[-n:]

LOGFILE = str(CFG.get("log_file") or "relay-sy.log")
if not os.path.isabs(LOGFILE):
    LOGFILE = os.path.join(HERE, LOGFILE)
LOG = Log(LOGFILE)

# scheduler decision ring — for /api/orchestrator
DEC = deque(maxlen=200)
DEC_LOCK = threading.Lock()

# One-shots (drop): ring for the dashboard + per-process-session counter.
DROPS = deque(maxlen=200)
DROPS_LOCK = threading.Lock()
DROPS_TOTAL = [0]
DEBUG = bool(CFG.get("log_debug", False))

def decision(what, detail=""):
    with DEC_LOCK:
        DEC.append({"t": round(time.time(), 1),
                    "ts": f"{datetime.now():%H:%M:%S}", "what": what, "detail": str(detail)[:240]})
    LOG.add(f"[sched] {what}: {detail}" if detail else f"[sched] {what}")

# events for notify_url (donor switchyard sched_notify — outward webhook)
def notify(event, **kw):
    url = str(CFG.get("notify_url") or "").strip()
    if not url:
        return
    try:
        payload = json.dumps({"event": event, "ts": round(time.time(), 1), **kw}).encode("utf-8")
        req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=5).read(100)
    except Exception:
        pass
# HTTP helpers (donor http_json/up; every call has a timeout, errors -> (0, msg))
# ---------------------------------------------------------------------------

def http_call(method, url, body=None, timeout=30, headers=None, ctype="application/json"):
    """(status, bytes). Network errors -> (0, str). body: dict|bytes|None."""
    data = None
    if isinstance(body, dict):
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    elif isinstance(body, (bytes, bytearray)):
        data = bytes(body)
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", ctype)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        try:
            return e.code, e.read()
        except Exception:
            return e.code, b""
    except Exception as e:
        return 0, repr(e)[:200].encode()


def http_json(method, url, body=None, timeout=30, headers=None):
    st, raw = http_call(method, url, body, timeout, headers)
    if st == 0:
        return 0, {"error": raw.decode("utf-8", "replace")[:300]}
    if not raw.strip():
        return st, {}
    try:
        return st, json.loads(raw.decode("utf-8", "replace"))
    except ValueError:
        return st, {"error": "non-json body", "raw": raw[:300].decode("utf-8", "replace")}


def tcp_up(host, port, t=0.6):
    """Donor switchyard.tcp: a connection to a dead local port is expensive — short timeout."""
    try:
        s = socket.create_connection((host, port), t)
        s.close()
        return True
    except OSError:
        return False


def comfy_up():
    return tcp_up("127.0.0.1", urllib.parse.urlparse(COMFY).port or 8188)


# ---------------------------------------------------------------------------
# VRAM / RAM pre-flight (donor switchyard vram_free_mib/wait_vram + Linux RAM)
# ---------------------------------------------------------------------------

_NVIDIA = None
_NVIDIA_CHECKED = False

def _nvidia_path():
    global _NVIDIA, _NVIDIA_CHECKED
    if not _NVIDIA_CHECKED:
        _NVIDIA = None
        for cand in ("/usr/bin/nvidia-smi", "/usr/local/bin/nvidia-smi"):
            if os.path.exists(cand):
                _NVIDIA = cand
                break
        if _NVIDIA is None:
            import shutil
            _NVIDIA = shutil.which("nvidia-smi")
        _NVIDIA_CHECKED = True
    return _NVIDIA


def vram_free_mib():
    """Donor: comfy /system_stats -> devices[0].vram_free (MiB). None = comfy not responding."""
    st, body = http_json("GET", f"{COMFY}/system_stats", timeout=15)
    if st != 200 or not isinstance(body.get("devices"), list) or not body["devices"]:
        return None
    try:
        return body["devices"][0]["vram_free"] / 1048576.0
    except (KeyError, TypeError, ZeroDivisionError):
        return None


def vram_total_mib():
    st, body = http_json("GET", f"{COMFY}/system_stats", timeout=15)
    if st == 200 and isinstance(body.get("devices"), list) and body["devices"]:
        try:
            return body["devices"][0]["vram_total"] / 1048576.0
        except (KeyError, TypeError):
            pass
    return float(cfg_int("vram_total_mib", 12288))


def vram_free_nvidia():
    """Fallback when comfy is down: nvidia-smi (free MiB, total over all GPUs)."""
    nv = _nvidia_path()
    if not nv:
        return None
    try:
        r = subprocess.run([nv, "--query-gpu=memory.free", "--format=csv,noheader,nounits"],
                           capture_output=True, text=True, timeout=15)
        vals = [int(x.strip()) for x in (r.stdout or "").split() if x.strip().isdigit()]
        return float(sum(vals)) if vals else None
    except Exception:
        return None


def vram_free_any():
    free = vram_free_mib()
    if free is not None:
        return free
    return vram_free_nvidia()


def wait_vram_free(need_mib, timeout_s, why):
    """Donor wait_vram: wait for VRAM to actually free up. None (no source) —
    fail-open, the prompt will fail loudly on its own; False = did not free up within the timeout."""
    t0 = time.time()
    last = None
    while time.time() - t0 < max(1.0, timeout_s):
        free = vram_free_any()
        if free is not None:
            last = free
            if free >= need_mib:
                return True
            LOG.add(f"vram: {free:.0f} MiB free, need {need_mib} ({why}) — waiting")
        time.sleep(2)
    LOG.add(f"WARN vram: within {timeout_s:.0f}s did not get {need_mib} MiB "
            f"(last: {last and f'{last:.0f}'}) — {why}", echo=False)
    return last is None   # no source = fail-open; source exists and too little = False


def mem_avail_gb():
    try:
        with open("/proc/meminfo", encoding="ascii", errors="replace") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) / (1024 * 1024)
    except Exception:
        pass
    return None


def engine_floor_learn(body):
    """Learn the real engine floor from its response: 'plus a floor of N MiB'.
    The engine is the only source of truth; this floor has no knob of its own."""
    global ENGINE_FLOOR_GB
    m = re.search(rb"plus a floor of (\d+) MiB", body or b"")
    if not m:
        return None
    learned = int(m.group(1)) / 1024
    if learned <= 0:
        return None
    if abs(learned - ENGINE_FLOOR_GB) > 0.01:
        LOG.add(f"KV: engine floor learned: {learned:.2f} GB (was {ENGINE_FLOOR_GB:.2f} GB)")
        ENGINE_FLOOR_GB = learned
    return learned


def wait_ram(need_gb, timeout_s, why):
    """Donor host_ram_need_gb (Windows commit) -> Linux: MemAvailable. 0 = off."""
    if need_gb <= 0:
        return True
    t0 = time.time()
    while True:
        avail = mem_avail_gb()
        if avail is None or avail >= need_gb:
            return True
        if time.time() - t0 >= timeout_s:
            LOG.add(f"RAM pre-flight fail: {avail:.1f} GB available < {need_gb} GB ({why})")
            return False
        LOG.add(f"RAM pre-flight: {avail:.1f} GB available < {need_gb} GB ({why}) — waiting")
        time.sleep(5)

# ---------------------------------------------------------------------------
# KV events: ring + file (dashboard telemetry). No more file slots:
# the warm prefix is held by the engine conversation-cache (RAM + SSD spill).
# ---------------------------------------------------------------------------

KV_STATS_PATH = os.path.join(HERE, "_kv_stats.json")
KV_EVENTS_PATH = os.path.join(HERE, "_kv_events.log")
_kvev_lock = threading.Lock()
_kvev = deque(maxlen=300)
KV_STATS = {"loads": 0, "cold_loads": 0, "last_load_s": None, "last_load_reason": "",
            "saves": 0, "saves_skipped_small": 0, "saves_skipped_clobber": 0,
            "restores": 0, "restore_misses": 0, "restore_deferred": 0,
            "warm_turns": 0, "cold_turns": 0}
try:
    with open(KV_STATS_PATH, encoding="utf-8") as _f:
        _j = json.load(_f)
    if isinstance(_j, dict):
        KV_STATS.update({k: _j[k] for k in KV_STATS if k in _j})
except (OSError, ValueError):
    pass

def stats_save():
    try:
        tmp = KV_STATS_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(KV_STATS, f, ensure_ascii=False, indent=1)
        os.replace(tmp, KV_STATS_PATH)
    except OSError:
        pass


def kv_ev(ev, agent=None, note="", **kw):
    """Donor kv_ev: KV-event ring + file (for /api/orchestrator and tracing "where did the cache go")."""
    e = {"t": round(time.time(), 1), "ts": f"{datetime.now():%H:%M:%S}",
         "ev": ev, "agent": agent or "", "note": str(note)[:160]}
    e.update(kw)
    with _kvev_lock:
        _kvev.append(e)
    try:
        with open(KV_EVENTS_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    except OSError:
        pass
    return e


# Chat-slot registry (donor v0.3.10: KV bound to a chat, chat-<hash>.kv)
# ---------------------------------------------------------------------------

_chats_lock = threading.Lock()
_chats = {}
if CHATS_PATH and os.path.exists(CHATS_PATH):
    try:
        with open(CHATS_PATH, encoding="utf-8") as _f:
            _chats = json.load(_f)
        if not isinstance(_chats, dict):
            _chats = {}
    except Exception:
        _chats = {}


def chats_save():
    if not CHATS_PATH:
        return
    try:
        tmp = CHATS_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_chats, f, ensure_ascii=False, indent=1)
        os.replace(tmp, CHATS_PATH)
    except OSError as exc:
        LOG.add(f"chats registry: registry not saved: {exc!r}", echo=False)


def chat_key_of(req):
    """Donor: chat identity = sha1(system-prefix + first-user-msg)[:10]."""
    if not isinstance(req, dict):
        return None
    msgs = req.get("messages") if isinstance(req.get("messages"), list) else None
    if not msgs:
        inp = req.get("input")
        if not inp:
            return None
        msgs = inp if isinstance(inp, list) else [{"role": "user", "content": str(inp)}]
    syspre, first_u = "", ""
    if isinstance(req.get("system"), str):
        syspre = req["system"][:2048]
    for m in msgs:
        if not isinstance(m, dict):
            continue
        role, cont = m.get("role"), m.get("content")
        t = cont if isinstance(cont, str) else json.dumps(cont, ensure_ascii=False)
        if role in ("system", "developer") and not syspre:
            syspre = t[:2048]
        elif role == "user" and not first_u:
            first_u = t[:2048]
        if syspre and first_u:
            break
    if not first_u:
        return None
    key = hashlib.sha1((syspre + "\x00" + first_u).encode("utf-8")).hexdigest()[:10]
    label = re.sub(r"\s+", " ", first_u).strip()[:40]
    return key, label


def _chat_rank(policy):
    """Eviction queue: the lower the rank, the easier the slot evicts from the registry."""
    return {"drop": 0, "compress": 0, "sub": 1, "keep": 2}.get(policy, 2)


def _chat_lru(new_key):
    """Registry ceiling: one-shot and sub-agent slots evict first.
    Slots of primary bots (keep) are NEVER evicted — better to exceed the ceiling
    than to zero out a primary bot's warm cache (deleting a chat in the harness must not
    knock out the other chats' cache)."""
    while len(_chats) > CHAT_MAX:
        cand = [k for k in _chats
                if k != new_key and (_chats[k].get("unmarked")
                                     or _chat_rank(_chats[k].get("policy", "keep")) < _chat_rank("keep"))]
        if not cand:
            LOG.add(f"chat LRU: ceiling {CHAT_MAX} exceeded ({len(_chats)}) — "
                    f"keep slots are not evicted")
            break
        victim = min(cand, key=lambda k: (0 if _chats[k].get("unmarked") else 1,
                                          _chat_rank(_chats[k].get("policy", "keep")),
                                          _chats[k].get("last", 0)))
        ve = _chats.pop(victim)
        LOG.add(f"chat LRU eviction: chat {victim} '{ve.get('label', '')}' "
                f"(policy {ve.get('policy', 'keep')}) — ceiling {CHAT_MAX}")
        kv_ev("chat_evict", ve["file"], note=f"LRU cap {CHAT_MAX}")


def chat_bind(agent, body, policy="keep", sid=None, owner=None, unmarked=False):
    """KV slot by request policy.

    sid (from the harness) — stable chat id: the slot is named after it, survives
    compression and a changed first message. Without sid — the old chat-<hash> path.
    drop — no slot at all (one-shot request).
    compress — an action on a slot, not its property: the slot policy does not change."""
    if policy == "drop":
        return "drop"
    if not CHAT_KV:
        return agent
    try:
        req = json.loads(body)
    except Exception:
        return agent
    pol = "keep" if policy == "compress" else policy
    if sid:
        return _chat_register(sid, sid, pol, owner, unmarked)
    ck = chat_key_of(req)
    if not ck:
        return agent
    key, label = ck
    stem = "chat-" + key
    with _chats_lock:
        e = _chats.get(key)
        if e:
            e["last"] = time.time()
            e["label"] = label
            e["policy"] = pol
            if owner:
                e["owner"] = owner
            if unmarked:
                e["unmarked"] = True
            chats_save()
            return e["file"]
        f = stem
        _chats[key] = {"file": f, "label": label, "policy": pol,
                       "owner": owner or "", "unmarked": bool(unmarked),
                       "created": time.time(), "last": time.time()}
        _chat_lru(key)
        chats_save()
        LOG.add(f"new chat {key} '{label}' — slot {f}.kv ({len(_chats)}/{CHAT_MAX})")
        kv_ev("chat_new", f, note=label)
        return f


def _chat_register(sid, f, policy, owner=None, unmarked=False):
    """Register a slot with a stable id from the harness."""
    with _chats_lock:
        e = _chats.get(sid)
        if e:
            e["last"] = time.time()
            e["policy"] = policy
            if owner:
                e["owner"] = owner
            if unmarked:
                e["unmarked"] = True
            chats_save()
            return e["file"]
        _chats[sid] = {"file": f, "label": owner or sid[:40], "policy": policy,
                       "owner": owner or "", "unmarked": bool(unmarked),
                       "created": time.time(), "last": time.time()}
        _chat_lru(sid)
        chats_save()
    LOG.add(f"new slot {sid} (policy {policy}{(", " + owner) if owner else ""})")
    kv_ev("chat_new", f, note=f"{sid}; {policy}")
    return f


# ---------------------------------------------------------------------------
# Priority gates to the engine (donor v0.3.11: compress > chat > agent)
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Engine: /v1/status, truth, load/unload (donor load_engine + external unload)
# ---------------------------------------------------------------------------

def serve_status():
    """GET /v1/status from serve: 'loaded' + 'activity' + 'last_timings'. None = serve not responding."""
    code, body = http_call("GET", f"{SERVE}/v1/status", timeout=4)
    if code != 200:
        return None
    try:
        return json.loads(body.decode("utf-8", "replace"))
    except Exception:
        return None


_CONV_CACHE_T = [0.0, None]


def serve_conversation_cache():
    """Engine conversation_cache (serve /metrics): parks, volume, budget, slots,
    share of reused requests. Cached for 5 s — the dashboard polls status often."""
    now = time.time()
    if _CONV_CACHE_T[1] is not None and now - _CONV_CACHE_T[0] < 5:
        return _CONV_CACHE_T[1]
    val = None
    try:
        code, body = http_call("GET", f"{SERVE}/metrics", timeout=4)
        if code == 200:
            m = json.loads(body.decode("utf-8", "replace")).get("conversation_cache") or {}
            val = {"parked": m.get("parked"),
                   "bytes_mib": round((m.get("bytes") or 0) / 2 ** 20, 1),
                   "budget_mib": m.get("budget_mib"),
                   "slots": m.get("slots"),
                   "enabled": m.get("enabled"),
                   "requests": m.get("requests"),
                   "reused": m.get("requests_reused")}
    except Exception:
        val = None
    _CONV_CACHE_T[0] = now
    _CONV_CACHE_T[1] = val
    return val


def serve_is_loading():
    """Serve responds but is not loaded yet while Strata RSS is already large (>=20 GiB) —
    weights are still downloading right now; free-RAM pre-flight is meaningless at this moment."""
    try:
        code, body = http_call("GET", "http://127.0.0.1:8081/api/status", timeout=6)
        if code == 200:
            d = json.loads(body.decode("utf-8", "replace"))
            comps = (d.get("memory", {}).get("last", {}) or {}).get("components", {})
            return comps.get("strata", {}).get("rss_mb", 0) >= 20000
    except Exception:
        pass
    return False


def miner_hold(seconds):
    """Donor v0.2.4b: load_hold TTL file — a request to the miner not to start for N seconds.
    File only (the Linux miner reads it itself); empty in config = no miner."""
    path_cfg = str(CFG.get("miner_hold_path") or "").strip()
    if not path_cfg:
        return
    try:
        os.makedirs(path_cfg, exist_ok=True)
        with open(os.path.join(path_cfg, "load_hold"), "w", encoding="utf-8") as f:
            f.write(str(int(time.time() + max(1.0, seconds))))
    except OSError:
        pass


def load_engine(why):
    """Donor load_engine: POST /v1/load with the load_wait_s budget; 409/503/0 — polite retry."""
    t0 = time.time()
    miner_hold(min(LOAD_WAIT_S, 600))
    while True:
        code, body = http_call("POST", f"{SERVE}/v1/load", {}, timeout=LOAD_WAIT_S)
        if code == 200:
            took = time.time() - t0
            cold = took > 120   # donor v0.2.2: 43s = experts in RAM, 240s+ = from disk
            KV_STATS["loads"] += 1
            if cold:
                KV_STATS["cold_loads"] += 1
            KV_STATS["last_load_s"] = round(took)
            KV_STATS["last_load_reason"] = "cold — experts from disk" if cold else "warm — experts in RAM"
            stats_save()
            kv_ev("load", None, s=round(took), cold=cold, note=f"{why}")
            decision("engine_load", f"{took:.0f}s ({'cold' if cold else 'warm'}), reason: {why}")
            miner_hold(60)   # tail for KV restore, then it expires on its own (donor)
            return took
        if code in (409, 503, 0):
            if time.time() - t0 > LOAD_WAIT_S:
                raise RuntimeError(f"engine did not load within {LOAD_WAIT_S:.0f}s "
                                   f"(last HTTP response {code}: {body[:150]!r})")
            time.sleep(2 if code in (409, 503) else 3)
            continue
        raise RuntimeError(f"/v1/load → HTTP {code} {body[:150]!r}")


def shrink_vram_for_comfy(why):
    """#533: give VRAM to comfy WITHOUT unloading the engine — conversation RAM cache intact.
    serve cuts the expert cache between requests (needs "vram_elastic": true in the run-config
    and --vram-elastic on the engine); reserve_mib = how much VRAM to leave to other programs.
    False -> the caller unloads the engine as before."""
    if ST.get("vram_shrunk"):
        return True
    # shrink the engine and leave comfy memory — only while RAM allows: otherwise the kernel starts
    # reclaiming engine maps (PLE from SSD) or kills the process, and the cache is lost anyway
    avail = mem_avail_gb()
    if avail is not None and avail < SHRINK_MIN_AVAIL_GB:
        LOG.add(f"RAM free {avail:.0f} GB < {SHRINK_MIN_AVAIL_GB:.0f} GB — "
                f"the render will unload the engine as before")
        return False
    code, body = http_call("POST", f"{SERVE}/v1/vram",
                           {"reserve_mib": SHRINK_RESERVE}, timeout=VRAM_RESIZE_S)
    if code != 200:
        LOG.add(f"POST /v1/vram reserve {SHRINK_RESERVE}: HTTP {code} — falling back to engine unload")
        kv_ev("vram_shrink_fail", ST.get("agent"), note=f"HTTP {code}")
        return False
    free = None
    try:
        free = float(json.loads(body).get("vram_free_mib"))
    except Exception:
        pass
    ST["vram_shrunk"] = True
    decision("vram_shrink", f"reserve {SHRINK_RESERVE} MiB: free "
             + ("n/a" if free is None else f"{free:.0f} MiB") + f" ({why})")
    LOG.add("VRAM given to comfy without unload: reserve " + f"{SHRINK_RESERVE} MiB, free "
            + ("n/a" if free is None else f"{free:.0f} MiB")
            + " — engine and its conversation cache intact")
    return True


def restore_vram_after_comfy(why):
    """#533: restore the expert cache after a render. Errors are not fatal — the engine works,
    just slower (experts from RAM); but otherwise the reserve sticks to the next load too."""
    if not ST.get("vram_shrunk"):
        return False
    ST["vram_shrunk"] = False
    # explicit reserve (not null): the engine refills expert cache only on reserve change,
    # null left resident experts shrunk evenly after a render
    # after a render comfy does a partial-unload and holds ~3 GiB of weights — free them
    # completely, otherwise the engine lacks free VRAM to refill experts to primary
    if comfy_up():
        try:
            comfy_free()
        except Exception:
            pass
        time.sleep(SETTLE_S)
    code, body = 0, None
    for attempt in range(6):   # right after a render the engine may briefly refuse the reserve — retry
        code, body = http_call("POST", f"{SERVE}/v1/vram", {"reserve_mib": int(RESTORE_RESERVE_MIB)}, timeout=VRAM_RESIZE_S)
        if code == 200:
            break
        time.sleep(2.0)
    if code != 200:
        LOG.add(f"WARN: POST /v1/vram reserve {RESTORE_RESERVE_MIB} -> HTTP {code} after 6 attempts — expert cache stayed shrunk")
        return False
    decision("vram_restore", f"expert cache restored ({why})")
    LOG.add("VRAM returned to the engine: expert cache restored")
    return True


def unload_engine(why, save_agent=None):
    """Unload with KV parking (requirement 4): save the scoped slot only if the engine
    still HOLDS the model (donor v0.2.2: a repeat save into an unloaded engine = pure noise)."""
    st = serve_status()
    if st is None:
        raise RuntimeError("serve does not respond on /v1/status — cannot unload")
    if not st.get("loaded"):
        return False   # already unloaded — KV file on disk intact, no save needed
    if ST.get("vram_shrunk"):
        restore_vram_after_comfy(why)   # otherwise the next load starts with a shrunk expert cache
    # right after a chat serve briefly responds 409 model_busy (finishing the KV-slot
    # save) — retry politely, otherwise the image job fails right after the chat
    t_unl = time.time()
    while True:
        code, body = http_call("POST", f"{SERVE}/v1/unload", {}, timeout=UNLOAD_WAIT_S)
        if code == 200 or code not in (409, 503) or time.time() - t_unl > num("unload_retry_budget_s", 60):
            break
        LOG.add(f"/v1/unload: HTTP {code} (serve busy) — retry in 5 s")
        time.sleep(5)
    if code != 200:
        raise RuntimeError(f"/v1/unload → HTTP {code} {body[:150]!r}")
    kv_ev("unload", save_agent, note=f"{why}")
    decision("engine_unload", f"reason: {why}")
    notify("engine_unload", reason=why, lane=save_agent or "")
    return True

# ---------------------------------------------------------------------------
# ComfyUI: prompt/history/free/interrupt (donor switchyard)
# ---------------------------------------------------------------------------

def comfy_busy():
    """Donor queue_state: True if the comfy queue has running/pending."""
    st, q = http_json("GET", f"{COMFY}/queue", timeout=15)
    if st != 200:
        return False   # comfy not responding — not busy (the up-check is separate)
    return bool(q.get("queue_running") or q.get("queue_pending"))


def comfy_prompt(graph):
    """Donor comfy_prompt: submit the graph, parse the error with node_id."""
    st, body = http_json("POST", f"{COMFY}/prompt", {"prompt": graph}, timeout=120)
    if st != 200:
        err = body.get("error") or body
        if isinstance(err, dict) and "node_id" in err:
            return None, (f"node {err['node_id']} ({err.get('node_type', '?')})."
                          f"{err.get('field', '?')}: {err.get('reason', '')}")
        return None, json.dumps(err, ensure_ascii=False)[:600]
    return body.get("prompt_id"), None


def comfy_interrupt():
    http_json("POST", f"{COMFY}/interrupt", {}, timeout=30)


def comfy_free():
    """Donor comfy_free: /free acts only with explicit flags (server.py)."""
    http_json("POST", f"{COMFY}/free", {"unload_models": True, "free_memory": True}, timeout=60)


def comfy_free_idle():
    """Donor comfy_free_idle: if the comfy queue is empty — drop the weights
    (RAM headroom for KV slot IO). Hands off during a render."""
    try:
        st, q = http_json("GET", f"{COMFY}/queue", timeout=3)
        if st == 200 and (q.get("queue_running") or q.get("queue_pending")):
            return False
        comfy_free()
        LOG.add("comfy idle: weights dropped (RAM headroom for KV slot IO)")
        return True
    except Exception:
        return False


# ---------------------------------------------------------------------------
# Supervisor: comfy lives in switch.json, the orchestrator only asks to bring it up/drop it
# ---------------------------------------------------------------------------

def comfy_start_via_supervisor(why):
    decision("comfy_start", f"reason: {why} — POST {SUPERV}/api/start?id={COMFY_COMP}")
    notify("comfy_start", reason=why)
    st, body = http_json("POST", f"{SUPERV}/api/start?id={COMFY_COMP}", {}, timeout=15)
    if st not in (200, 409):   # 409 = already running (race with the supervisor is safe)
        raise RuntimeError(f"supervisor did not bring comfy up: HTTP {st} {body}")
    deadline = time.time() + num("comfy_start_wait_s", 90)
    while time.time() < deadline:
        if comfy_up():
            st2, _b = http_json("GET", f"{COMFY}/system_stats", timeout=10)
            if st2 == 200:
                LOG.add(f"comfy brought up via the supervisor ({why}) — ready to render")
                return True
        time.sleep(2)
    raise RuntimeError(f"comfy does not respond on /system_stats within "
                       f"{num('comfy_start_wait_s', 90):.0f}s after /api/start")


def comfy_stop_via_supervisor(why):
    """Fallback when switching to text: comfy did not release VRAM after /free —
    drop the process via the supervisor (the driver frees VRAM)."""
    decision("comfy_stop", f"reason: {why} — weights did not free up, POST /api/stop?id={COMFY_COMP}")
    notify("comfy_stop", reason=why)
    st, body = http_json("POST", f"{SUPERV}/api/stop?id={COMFY_COMP}", {}, timeout=15)
    if st != 200:
        LOG.add(f"WARN: supervisor did not stop comfy: HTTP {st} {body}")
        return False
    deadline = time.time() + num("comfy_start_stop_timeout_s", 60)
    while time.time() < deadline:
        if not comfy_up():
            ST["comfy_holding"] = False
            LOG.add("comfy stopped via the supervisor — VRAM freed by the driver")
            return True
        time.sleep(1)
    return False


def comfy_free_verified(why, retries=3):
    """Donor comfy_free_verified: free the weights and PROVE the VRAM drop.
    If that fails — drop comfy via the supervisor."""
    for attempt in range(retries):
        comfy_free()
        time.sleep(2)
        free = vram_free_any()
        if free is None or free >= VRAM_NEED:
            LOG.add(f"comfy freed its weights ({why}): free "
                    f"{f'{free:.0f}' if free is not None else 'n/a'} MiB")
            ST["comfy_holding"] = False
            return True
        LOG.add(f"WARN: after /free only {free:.0f} MiB (need {VRAM_NEED}); attempt {attempt + 1}")
    if comfy_stop_via_supervisor(why):
        return True
    return False


# ---------------------------------------------------------------------------
# Scheduler: one text|image queue, "one heavy component".
# Priority: primary agent (its requests go first) -> sticky owner
# (the same bot as last time — no KV lane switching) -> FIFO.
# ---------------------------------------------------------------------------

class OrchError(Exception):
    def __init__(self, status, msg):
        super().__init__(msg)
        self.status = status
        self.msg = msg


class _Token:
    __slots__ = ("kind", "why", "meta", "done")

    def __init__(self, kind, why, meta):
        self.kind = kind
        self.why = why
        self.meta = meta or {}
        self.done = False


_sched_cv = threading.Condition(threading.Lock())
_engine_lock = threading.RLock()     # donor engine_lock: one engine slot, everything atomic
_serve_slots_cache = [0.0, 1]        # concurrency.serving cache (do not hammer serve status)


def serve_slots():
    """How many requests the engine actually serves at once (serve concurrency.serving).
    Cache 2 s: with --batch N it is N, otherwise 1."""
    now = time.time()
    if now - _serve_slots_cache[0] < 2.0:
        return _serve_slots_cache[1]
    n = 1
    try:
        st = serve_status() or {}
        n = int((st.get("concurrency") or {}).get("serving") or 1)
    except Exception:
        n = 1
    n = max(1, n)
    _serve_slots_cache[0], _serve_slots_cache[1] = now, n
    return n


class EngineGate:
    """How many requests to the engine at once: min(engine_slots, serve concurrency.serving).
    Lane handovers and VRAM transitions stay under _engine_lock (exclusivity)."""

    def __init__(self, cap):
        self.cap = max(1, int(cap))
        self.active = 0
        self.cv = threading.Condition(threading.Lock())

    def acquire(self):
        with self.cv:
            while self.active >= min(self.cap, serve_slots()):
                self.cv.wait(0.5)
            self.active += 1

    def release(self):
        with self.cv:
            self.active = max(0, self.active - 1)
            self.cv.notify_all()

    def used(self):
        with self.cv:
            return self.active


_engine_gate = EngineGate(ENGINE_SLOTS)
ST = {
    "owner": None,                   # None | "text" | "image" — whose "heavy" VRAM
    "active_text": 0,
    "active_image": 0,
    "engine_loaded": False,          # mirror of serve truth (the idle thread reconciles)
    "agent": None,                   # current lane in the engine
    "policy": "keep",                # KV policy of the current lane (keep/sub/drop/compress)
    "comfy_holding": False,          # comfy holds weights in VRAM (after a render)
    "vram_shrunk": False,            # #533: expert cache shrunk for comfy, engine not unloaded
    "image_parallel": False,        # current image ticket took the resize branch: chat runs in parallel
    "loading": False,
    "comfy_health_gate": 0,          # after a comfy restart: how many /system_stats-ok before a job
    "last_activity": time.time(),
    "draining": False,
    "serve_started": None,
    "started": time.time(),
}
IDLE_UNLOAD_S = num("idle_unload_s", 600)
COMFY_IDLE_FREE_S = num("comfy_idle_free_s", 600)
COMFY_IDLE_STOP_S = num("comfy_idle_stop_s", 900)




def _gate_wait_quiet(why):
    """Heavy (full-unload) renders wait for chat quiet first: no active text
    tickets, serve idle (in_flight=0), and CHAT_QUIET_S since the last chat
    activity. Runs in acquire BEFORE the image ticket/engine lock are taken:
    waiting inside transition_image under the lock would deadlock against a
    chat arriving during the wait (it increments active_text, then blocks on
    the lock the gate holds). The render job simply stays queued here."""
    logged = False
    while True:
        with _sched_cv:
            if ST["draining"]:
                raise OrchError(503, "drain: request rejected")
            active_text = ST["active_text"]
            active_image = ST["active_image"]
            quiet_left = CHAT_QUIET_S - (time.time() - ST["last_activity"])
        st = serve_status()
        in_flight = (st.get("activity") or {}).get("in_flight") if st is not None else None
        if active_text == 0 and active_image == 0 and quiet_left <= 0 and in_flight in (0, None):
            return
        if not logged:
            decision("to_image", f"waiting for chat quiet before heavy unload "
                                 f"(active_text={active_text}, in_flight={in_flight}, "
                                 f"quiet_in={max(0.0, quiet_left):.1f}s) ({why})")
            logged = True
        time.sleep(0.5)


def acquire(kind, why, meta=None, owner=None):
    with _sched_cv:
        if ST["draining"]:
            raise OrchError(503, "scheduler is shutting down (drain) — retry later")
    if kind == "text":
        _engine_gate.acquire()
        with _sched_cv:
            while ST["active_image"] > 0 and not ST.get("image_parallel") and not ST["draining"]:
                _sched_cv.wait(0.5)
            if ST["draining"]:
                _engine_gate.release()
                raise OrchError(503, "drain: request rejected")
            ST["active_text"] += 1
    else:
        _meta = meta or {}
        _heavy_ovr = _meta.get("heavy_task")
        _heavy_eff = _heavy_ovr if isinstance(_heavy_ovr, bool) else _wf_heavy(why)
        if _heavy_eff and _meta.get("wait_quiet", True):
            _gate_wait_quiet(why)
        # Resize-intended (not heavy): never drain active chats first — chat and
        # render run in parallel (one render at a time either way). ComfyUI offloads
        # its models when VRAM is scarce, so neither a RAM floor nor a loaded-engine
        # precondition gates the parallel path. If the shrink falls back to a full
        # unload, serve serializes the unload after the in-flight generation — the
        # active chat ticket holds no engine lock while generating, so nothing fights.
        _parallel_ok = not _heavy_eff
        with _sched_cv:
            while (ST["active_image"] > 0 or (ST["active_text"] > 0 and not _parallel_ok)) and not ST["draining"]:
                _sched_cv.wait(0.5)
            if ST["draining"]:
                raise OrchError(503, "drain: request rejected")
            ST["active_image"] += 1
    t = _Token(kind, why, meta or {})
    try:
        with _engine_lock:
            if kind == "text":
                transition_text(why)
            else:
                t.meta["transition"] = transition_image(why, heavy_override=(meta or {}).get("heavy_task"))
                if t.meta["transition"].get("vram_shrunk"):
                    # resize branch actually taken (engine+KV intact): chat may run in parallel
                    ST["image_parallel"] = True
                    t.meta["parallel"] = True
                    decision("to_image", f"image_parallel=1: chat runs in parallel with this resize render ({why})")
    except OrchError:
        release(t, ok=False)
        raise
    except Exception as e:
        release(t, ok=False)
        raise OrchError(503, f"scheduler transition failed ({kind}): {e}")
    return t


def release(t, ok=True, rendered=False):
    if t.done:
        return
    t.done = True
    with _sched_cv:
        if t.kind == "text":
            ST["active_text"] = max(0, ST["active_text"] - 1)
            if ST["active_text"] == 0:
                ST["owner"] = "text"
            _engine_gate.release()
        else:
            ST["active_image"] = max(0, ST["active_image"] - 1)
            if ST["active_image"] == 0:
                ST["image_parallel"] = False
            if ok and rendered:
                ST["comfy_holding"] = True
                ST["owner"] = "image"
        decision("release", f"{t.kind} «{t.why}» ok={ok}")
        ST["last_activity"] = time.time()
        _sched_cv.notify_all()


# --- VRAM ownership transitions (run under engine_lock by the granted ticket) ---

def transition_text(why):
    """Ownership -> text: comfy is not rendering and holds no VRAM, RAM pre-flight,
    engine lazily loaded (if not yet)."""
    st = serve_status()
    engine_loaded = bool(st and st.get("loaded"))
    ST["engine_loaded"] = engine_loaded
    if not engine_loaded and st is not None and serve_is_loading():
        # engine still downloading (RSS already >20 GiB) — wait for loaded,
        # do not demand the 45 GiB free that the load itself consumes
        LOG.add(f"engine is still downloading — waiting for completion ({why})", echo=False)
        t_l = time.time()
        while time.time() - t_l < num("engine_load_wait_s", 900):
            st2 = serve_status()
            if st2 and st2.get("loaded"):
                ST["owner"] = "text"
                ST["engine_loaded"] = True
                ST["last_activity"] = time.time()
                return
            if not serve_is_loading():
                # Not loading after all: the engine was UNLOADING (big RSS while
                # exiting, then the process died unloaded, so loaded never
                # becomes true). Stop waiting and fall through to the normal
                # load path below instead of hanging until the deadline.
                break
            time.sleep(5)
        else:
            raise RuntimeError("waiting for the in-progress engine load exceeded 900 s")
    if engine_loaded:
        if ST.get("image_parallel"):
            # resize render in flight (engine stays shrunk): do not restore VRAM,
            # do not free comfy, do not postpone — chat runs in parallel
            # (experts partly in RAM: slower decode, but no 503/retry)
            ST["owner"] = "text"
            ST["last_activity"] = time.time()
            return
        restore_vram_after_comfy(why)   # #533: expert cache back, if the render shrank it
        # engine already holds VRAM — the VRAM_NEED bar is unreachable, do not stop comfy;
        # but a parallel render is not allowed (the "one heavy" invariant)
        if comfy_busy():
            raise RuntimeError("comfy is still rendering — text transition postponed")
        if ST["comfy_holding"]:
            comfy_free()          # best-effort: remove foreign weights, do not touch the engine
            ST["comfy_holding"] = False
            time.sleep(SETTLE_S)
        ST["owner"] = "text"
        ST["last_activity"] = time.time()
        return
    # engine not loaded: VRAM from comfy first (donor comfy_free_verified, VRAM_NEED bar)
    if ST["comfy_holding"] or comfy_busy():
        comfy_free_verified(f"text transition ({why})")
    else:
        free = vram_free_any()
        if free is not None and free < VRAM_NEED and comfy_up():
            comfy_free_verified(f"text transition ({why}): VRAM busy {free:.0f} MiB")
    if ST["comfy_holding"]:
        free = vram_free_any()
        if free is not None and free < VRAM_NEED:
            raise RuntimeError(f"VRAM did not free up ({free:.0f} MiB < {VRAM_NEED}): "
                               f"comfy holds weights even after /free and stop")
    ST["comfy_holding"] = False
    # FIX (2026-11-30, RAM-storm incident): an idle/starting comfy (torch ~10G+weights)
    # under RAM shortage is stopped via the supervisor BEFORE engine load — otherwise the engine
    # (RSS ~53G) comes up in parallel with comfy -> overcommit -> thrash. A later render
    # brings comfy up itself (ensure_comfy), 60-120 s — the standard price of the invariant.
    if RAM_NEED_GB > 0 and comfy_up() and not comfy_busy() and \
            (mem_avail_gb() or 999) < RAM_NEED_GB:
        comfy_stop_via_supervisor(f"text transition ({why}): RAM shortage, comfy not needed")
    if not wait_ram(RAM_NEED_GB, num("ram_wait_s", 120), why):
        raise RuntimeError(f"RAM: available < {RAM_NEED_GB:.0f} GB — engine load postponed")
    # serve may still be coming up after a restart (boot:true) — wait, do not error out
    t_serve = time.time()
    while serve_status() is None and time.time() - t_serve < num("serve_ready_wait_s", 120):
        LOG.add(f"serve does not respond on /v1/status — waiting for it to come up ({why})")
        time.sleep(5)
    if serve_status() is None:
        raise RuntimeError("serve does not respond on /v1/status")
    t0 = time.time()
    ST["loading"] = True
    try:
        load_engine(f"chat ({why})")
        ST["engine_loaded"] = True
    finally:
        ST["loading"] = False
    ST["agent"] = None          # fresh load -> next request restores its lane
    decision("to_text", f"engine loaded in {time.time() - t0:.0f}s")
    ST["owner"] = "text"
    ST["last_activity"] = time.time()


def ensure_comfy_up(why, t_comfy0=None):
    """Tail of transition_image: comfy health-gate and start via the supervisor — shared
    for both paths (engine unload and #533-resize). Returns the bring-up seconds."""
    t_comfy0 = t_comfy0 if t_comfy0 else time.time()
    # health-gate (v0.2.0): after a comfy crash do not submit jobs until /system_stats
    # responds HEALTH_GATE_N times in a row. WAIT (do not fail the job): the supervisor
    # restart runs with backoff, a race here is normal.
    gate_deadline = t_comfy0 + num("comfy_start_wait_s", 90)
    last_poke = 0.0
    while ST["comfy_health_gate"] > 0:
        if comfy_fingerprint() is not None:
            ST["comfy_health_gate"] -= 1
            LOG.add(f"comfy health-gate: ok, {ST['comfy_health_gate']} left")
        else:
            # a restart race (our /api/restart + switch auto-restart) may leave the
            # component stopped — the gate does not wait silently, it nudges with an idempotent /api/start
            if time.time() - last_poke > 10:
                last_poke = time.time()
                try:
                    http_json("POST", f"{SUPERV}/api/start?id={COMFY_COMP}", {}, timeout=10)
                except Exception:
                    pass
            if time.time() > gate_deadline:
                raise RuntimeError(f"comfy not healthy within {num('comfy_start_wait_s', 90):.0f}s "
                                   f"after restart (health-gate {ST['comfy_health_gate']})")
            time.sleep(2)
    if not comfy_up():
        comfy_start_via_supervisor(why)
    ST["owner"] = "image"
    return round(time.time() - t_comfy0, 1)


def _wf_name_of(why):
    """Workflow name from a ticket string like "wf/<name> #<job>"; otherwise None."""
    w = why or ""
    if not w.startswith("wf/"):
        return None
    return w[3:].split(" #")[0].strip() or None


def _wf_heavy(why):
    """heavy_task from the wf registration: graph marked — full engine unload for the render;
    not marked — the old global fallback comfy_video_unload."""
    name = _wf_name_of(why)
    if not name:
        return False
    try:
        rec = WF.get(name) or {}
    except Exception:
        return False
    h = rec.get("heavy_task")
    return h if isinstance(h, bool) else COMFY_VIDEO_UNLOAD


def _wf_is_video(why):
    """A video graph needs more VRAM than the engine can give back via resize (video up to
    tens of GiB) — keeping the engine alive, comfy would go into offload and stall.
    So video unloads the engine entirely (the conversation cache is lost in the process)."""
    name = _wf_name_of(why)
    if not name:
        return False
    try:
        rec = WF.get(name) or {}
    except Exception:
        return False
    return any((o or {}).get("kind") == "video" for o in (rec.get("outputs") or []))


def transition_image(why, heavy_override=None):
    """Ownership -> render: park KV, unload the engine, WAIT for the VRAM drop,
    comfy brought up via the supervisor. Returns arbitration timings (v0.2.0):
    unload_llm_s — engine unload+VRAM, load_model_s — comfy bring-up/health-gate."""
    t_unload = 0.0
    st = serve_status()
    video = _wf_is_video(why)
    # video fits in RAM together with the engine — keep the engine alive (cache intact);
    # RAM cannot handle offload (or forced) — unload the engine entirely
    # deterministically: video either unloads the engine fully (cache lost),
    # or (comfy_video_unload=false) lives next to the engine on ~6 GiB of VRAM
    heavy = heavy_override if isinstance(heavy_override, bool) else _wf_heavy(why)
    video_drop = heavy  # heavy_task graph: full unload (video and heavy images)
    if st is not None and st.get("loaded"):
        if video_drop:
            decision("to_image", f"heavy_task graph '{_wf_name_of(why)}': full engine unload ({why})")
        if COMFY_VRAM_MODE != "unload" and not video_drop and shrink_vram_for_comfy(why):
            # #533: the engine stays alive — the conversation cache is not lost
            t0 = time.time()
            if ST["comfy_holding"] and comfy_up() and not comfy_busy():
                comfy_free()          # best-effort: the VRAM_NEED bar is not ours here
            time.sleep(SETTLE_S)
            free = vram_free_any()
            if free is not None and free < SHRINK_MIN_FREE:
                LOG.add(f"WARN: after resize only {free:.0f} MiB free < {SHRINK_MIN_FREE} — "
                        f"comfy will go with RAM offload")
            ST["owner"] = "image"
            kv_ev("vram_shrink", ST.get("agent"), note=why)
            decision("to_image", f"VRAM given via resize, engine and conversation cache intact ({why})")
            t_comfy0 = time.time()
            return {"unload_llm_s": 0.0,
                    "load_model_s": ensure_comfy_up(why, t_comfy0),
                    "vram_shrunk": True}
        t0 = time.time()
        unload_engine(f"render: {why}", save_agent=ST["agent"])
        ST["engine_loaded"] = False
        ST["agent"] = None
        ST["owner"] = None
        # free the previous render's comfy weights right away — do not wait for the timeout
        if ST["comfy_holding"] and comfy_up() and not comfy_busy():
            comfy_free_verified(f"render transition ({why}): previous render holds weights")
        time.sleep(SETTLE_S)      # donor settle_after_unload_s
        if not wait_vram_free(VRAM_NEED, FREE_TIMEOUT_S, f"after unload ({why})"):
            if comfy_up():
                comfy_free_verified(f"after unload ({why}): VRAM did not free up")
            if not wait_vram_free(VRAM_NEED, 15, f"after unload+free ({why})"):
                raise RuntimeError("VRAM did not drop after engine unload — render cancelled")
        t_unload = time.time() - t0
        decision("to_image", f"engine unloaded, VRAM free ({why})")
    else:
        ST["engine_loaded"] = False
        t0 = time.time()
        free = vram_free_any()
        if free is not None and free < VRAM_NEED and comfy_up():
            if not comfy_busy():
                comfy_free_verified(f"render transition ({why}): VRAM busy {free:.0f} MiB")
        t_unload = time.time() - t0
    t_comfy0 = time.time()
    return {"unload_llm_s": round(t_unload, 1),
            "load_model_s": ensure_comfy_up(why, t_comfy0)}


def ensure_agent(agent, why, policy="keep"):
    # No lanes: the warm prefix is held by the engine conversation-cache (RAM + SSD spill),
    # an owner switch is just switching the current session.
    if not ST["engine_loaded"]:
        ST["loading"] = True
        try:
            load_engine(why)
            ST["engine_loaded"] = True
        finally:
            ST["loading"] = False
        ST["agent"] = None
    if agent != ST["agent"]:
        t0 = time.time()
        prev = ST["agent"]
        ST["agent"] = agent
        ST["policy"] = policy
        kv_ev("handover", agent, frm=prev or "-", s=round(time.time() - t0, 1), warm=False)
        LOG.add(f"handover {prev} -> {agent} ({time.time() - t0:.1f}s): warm held by engine RAM-cache/spill")
    else:
        ST["policy"] = policy
    ST["last_activity"] = time.time()


def async_restore_engine(why):
    """Requirement 7: comfy did not respond -> job to error, bring the engine back (background, no client)."""
    def _run():
        try:
            t = acquire("text", why=f"returning the engine after a render error ({why})")
            release(t, ok=True)
            LOG.add(f"engine returned after render error ({why})")
        except Exception as e:
            LOG.add(f"engine return failed ({why}): {e!r}", echo=False)
    threading.Thread(target=_run, daemon=True, name="restore-engine").start()

# ---------------------------------------------------------------------------
# Background threads: idle engine unload, idle comfy free, external-activity reconcile
# ---------------------------------------------------------------------------

def engine_truth():
    """Donor v0.2.4: serve is the only source of truth about the engine. A serve restart
    (the started field changed) resets the lane — otherwise restore is silently skipped."""
    st = serve_status()
    if st is None:
        return None
    act = st.get("activity") or {}
    started = st.get("started")
    prev = ST.get("serve_started")
    if started and prev and started != prev:
        LOG.add("serve restarted — lane reset, the next request will restore KV")
        kv_ev("engine_restart", ST["agent"], note="serve slot memory is empty")
        with _sched_cv:
            ST["agent"] = None
            ST["engine_loaded"] = bool(st.get("loaded"))
        ST["last_activity"] = time.time()
    if started:
        ST["serve_started"] = started
    ST["engine_loaded"] = bool(st.get("loaded"))
    return ST["engine_loaded"], act.get("last_request_at")


def idle_thread():
    """Donor idle_thread: IDLE_UNLOAD_S of quiet -> park KV + unload the engine
    (VRAM free for a miner/render); comfy weights after a render — idle-free."""
    while True:
        time.sleep(10)
        try:
            truth = engine_truth()
            if truth is None or ST["draining"]:
                continue
            loaded, engine_last = truth
            now = time.time()
            with _sched_cv:
                busy = ST["active_text"] > 0 or ST["active_image"] > 0
            last = ST["last_activity"]
            if engine_last:
                last = max(last, float(engine_last))
            quiet = now - last
            # 1) engine idle unload (only in "text" or empty ownership)
            if (loaded and not busy and quiet >= IDLE_UNLOAD_S > 0
                    and ST["owner"] in (None, "text")):
                if _engine_lock.acquire(blocking=False):
                    try:
                        agent = ST["agent"]
                        unload_engine(f"idle {quiet:.0f}s >= idle_unload_s "
                                      f"{IDLE_UNLOAD_S:.0f}s", save_agent=agent)
                        ST["engine_loaded"] = False
                        ST["agent"] = None
                        ST["owner"] = None
                        ST["last_activity"] = time.time()
                        LOG.add(f"idle {IDLE_UNLOAD_S:.0f}s: engine unloaded, KV parked")
                    finally:
                        _engine_lock.release()
            # 2) comfy weights sit idle in VRAM after a render
            elif (not loaded and ST["comfy_holding"] and not busy
                  and COMFY_IDLE_FREE_S > 0 and quiet >= COMFY_IDLE_FREE_S
                  and not comfy_busy() and comfy_up()):
                if comfy_free_verified(f"comfy idle {quiet:.0f}s"):
                    ST["comfy_holding"] = False
                    ST["owner"] = None
            # 2b) comfy still sits after the weight drop: resident torch+interpreter
            # ~3.5 GiB never comes back (measured 01.12: avail 2.9->6.4 GiB only after
            # process death) — stop it entirely; the next render brings comfy up itself.
            elif (not loaded and not ST["comfy_holding"] and not busy
                  and COMFY_IDLE_STOP_S > 0 and quiet >= COMFY_IDLE_STOP_S
                  and comfy_up() and not comfy_busy()):
                if comfy_stop_via_supervisor(f"idle {quiet:.0f}s: resident comfy "
                                             "does not give RAM back"):
                    ST["owner"] = None
            # 3) TTL of finished wf jobs (v0.2.0)
            with _JOBS_LOCK:
                cutoff = time.time() - WF_JOBS_TTL
                for k in [k for k, v in _JOBS.items()
                          if v["state"] in ("done", "error") and v["created"] < cutoff]:
                    del _JOBS[k]
        except Exception as e:
            LOG.add(f"idle loop: {e!r}", echo=False)


def reconcile_thread():
    """Foreign comfy activity (orchestrator restart mid-render, external /prompt
    straight to :8188): count VRAM as comfy's until the queue empties."""
    while True:
        time.sleep(15)
        try:
            if ST["draining"]:
                continue
            with _sched_cv:
                if ST["active_image"] > 0:
                    continue
            if comfy_up() and comfy_busy():
                if ST["owner"] != "image":
                    decision("adopt", "comfy rendering without our ticket (orchestrator restart / "
                                     f"external /prompt) — counting VRAM as comfy's")
                    ST["owner"] = "image"
                    ST["comfy_holding"] = True
                    notify("adopt_external_render")
        except Exception as e:
            LOG.add(f"reconcile: {e!r}", echo=False)


# ---------------------------------------------------------------------------
# Shutdown: drain on SIGTERM (in-flight requests <= drain_s), processes untouched
# ---------------------------------------------------------------------------

def _drain_and_exit():
    ST["draining"] = True
    decision("drain", f"received SIGTERM: new requests rejected, "
                      f"in-flight wait <= {DRAIN_S:.0f}s")
    notify("drain", deadline=DRAIN_S)
    deadline = time.time() + DRAIN_S
    while time.time() < deadline:
        with _sched_cv:
            if ST["active_text"] == 0 and ST["active_image"] == 0:
                break
        time.sleep(0.5)
    with _sched_cv:
        _pump_locked()
        n_wait = 0
    LOG.add(f"drain complete ({n_wait} waiters rejected) — exiting; comfy/serve untouched")
    os._exit(0)


def install_signals():
    def _h(signum, _frame):
        LOG.add(f"received signal {signum} — drain")
        threading.Thread(target=_drain_and_exit, daemon=True, name="drain").start()
    signal.signal(signal.SIGTERM, _h)
    signal.signal(signal.SIGINT, _h)


# ---------------------------------------------------------------------------
# Workflow registry (v0.2.0): files <workflows_dir>/<name>.json, hot reload.
# Each file is a full registration record: {name, description, workflow,
# params, outputs, sha1_registered, registered}. Read from disk on every
# call = hot reload without a restart.
# ---------------------------------------------------------------------------

_NO_DEFAULT = object()
WF_TYPES = {"string", "int", "float", "bool", "path", "image_b64"}
WF_IMG_TYPES = {"path", "image_b64"}
WF_IMG_MAX_BYTES = 20 * 1024 * 1024
COMFY_DIR = os.path.expanduser(str(CFG.get("comfy_dir") or "~/ComfyUI"))
COMFY_INPUT_DIR = os.path.join(COMFY_DIR, "input")
COMFY_PYTHON = os.path.expanduser(str(CFG.get("comfy_python") or "~/ComfyUI/venv/bin/python"))
WF_KINDS = {"image", "video", "audio", "file"}
# comfy history output buckets (donor collect_files: images/gifs/audio/files)
WF_BUCKET_KIND = {"images": "image", "gifs": "video", "videos": "video",
                  "audio": "audio", "files": "file"}


def coerce_param(v, ptype, pname):
    """Coerce a parameter to its schema type. Error -> 400 with a clear text."""
    try:
        if ptype == "string":
            if isinstance(v, (dict, list, bool)):
                raise ValueError("expected a string")
            return str(v)
        if ptype == "bool":
            if isinstance(v, bool):
                return v
            if isinstance(v, str) and v.lower() in ("true", "false", "1", "0", "yes", "no"):
                return v.lower() in ("true", "1", "yes")
            if v in (0, 1):
                return bool(v)
            raise ValueError("expected bool")
        if ptype == "int":
            if isinstance(v, bool):
                raise ValueError("expected int")
            if isinstance(v, int):
                return v
            if isinstance(v, float) and v.is_integer():
                return int(v)
            return int(str(v).strip(), 10)
        if ptype == "float":
            if isinstance(v, bool):
                raise ValueError("expected float")
            return float(v)
        if ptype in WF_IMG_TYPES:
            if not isinstance(v, str) or not v.strip():
                raise ValueError("expected a non-empty string (path or base64)")
            return v
    except (ValueError, TypeError):
        raise OrchError(400, f"param '{pname}': expected {ptype}, got {v!r}")
    raise OrchError(400, f"param '{pname}': unknown type {ptype!r}")


def wf_canon_hash(workflow):
    """sha1 of the canonical graph JSON — "the wf was swapped, the schema diverged" is visible at once."""
    return hashlib.sha1(json.dumps(workflow, ensure_ascii=False, sort_keys=True,
                                   separators=(",", ":")).encode("utf-8")).hexdigest()


def wf_validate_payload(payload):
    """Validation of /wf/register: valid graph API format, all params/
    outputs node_ids exist, inputs for substitution exist. Raises OrchError(400)."""
    if not isinstance(payload, dict):
        raise OrchError(400, "body is not a JSON object")
    name = str(payload.get("name") or "").strip().lower()
    if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,63}", name):
        raise OrchError(400, "name: 1-64 chars from [a-z0-9_.-], starts with a letter/digit")
    wf = payload.get("workflow")
    if not isinstance(wf, dict) or not wf:
        raise OrchError(400, "workflow: empty — ComfyUI API-format JSON is required ({node_id: {...}})")
    for nid, node in wf.items():
        if not isinstance(node, dict) or not isinstance(node.get("class_type"), str) \
                or not node["class_type"].strip():
            raise OrchError(400, f"workflow[{nid}]: no class_type (not a graph API format)")
        if "inputs" in node and not isinstance(node["inputs"], dict):
            raise OrchError(400, f"workflow[{nid}].inputs: must be an object")
    params = payload.get("params") or []
    if not isinstance(params, list):
        raise OrchError(400, "params: array [{name, node_id, input_name, type, ...}]")
    seen = set()
    norm_params = []
    for p in params:
        if not isinstance(p, dict):
            raise OrchError(400, "params[]: element is not an object")
        pn = str(p.get("name") or "").strip().lower()
        if not re.fullmatch(r"[a-z0-9_]{1,48}", pn):
            raise OrchError(400, f"params.name '{p.get('name')}': [a-z0-9_] up to 48 chars")
        if pn in seen:
            raise OrchError(400, f"params: duplicate name '{pn}'")
        seen.add(pn)
        node_id = str(p.get("node_id") or "")
        node = wf.get(node_id)
        if node is None:
            raise OrchError(400, f"param '{pn}': node_id {node_id} missing in workflow")
        input_name = str(p.get("input_name") or "")
        inputs = node.get("inputs") or {}
        if input_name not in inputs:
            raise OrchError(400, f"param '{pn}': input '{input_name}' does not exist on node {node_id} "
                                 f"({node.get('class_type')}); available: {sorted(inputs)}")
        ptype = str(p.get("type") or "").strip().lower()
        if ptype not in WF_TYPES:
            raise OrchError(400, f"param '{pn}': type {ptype!r} — expected one of {sorted(WF_TYPES)}")
        dflt = p.get("default", _NO_DEFAULT)
        if dflt is not _NO_DEFAULT:
            try:
                coerce_param(dflt, ptype, pn)
            except OrchError as e:
                raise OrchError(400, f"param '{pn}': default does not match the type: {e.msg}")
        unlink = p.get("unlink") or {}
        if unlink and not isinstance(unlink, dict):
            raise OrchError(400, f"param '{pn}': unlink must be an object {node_id, input_name}")
        if unlink and (not unlink.get("node_id") or not unlink.get("input_name")):
            raise OrchError(400, f"param '{pn}': unlink requires node_id and input_name")
        norm_params.append({"name": pn, "node_id": node_id, "input_name": input_name,
                            "type": ptype, "required": bool(p.get("required")),
                            "default": dflt if dflt is not _NO_DEFAULT else None,
                            "skip_if_default": bool(p.get("skip_if_default")),
                            "unlink": unlink if unlink else None,
                            "description": str(p.get("description") or "")[:300]})
    outs = payload.get("outputs") or []
    if not isinstance(outs, list) or not outs:
        raise OrchError(400, "outputs: non-empty array [{kind, node_id}]")
    norm_outs = []
    for o in outs:
        if not isinstance(o, dict):
            raise OrchError(400, "outputs[]: element is not an object")
        kind = str(o.get("kind") or "").strip().lower()
        if kind not in WF_KINDS:
            raise OrchError(400, f"outputs.kind {kind!r} — expected one of {sorted(WF_KINDS)}")
        nid = str(o.get("node_id") or "")
        if nid not in wf:
            raise OrchError(400, f"outputs: node_id {nid} missing in workflow")
        norm_outs.append({"kind": kind, "node_id": nid})
    heavy = payload.get("heavy_task", False)
    if not isinstance(heavy, bool):
        raise OrchError(400, "heavy_task: bool required (true — full engine unload for this graph)")
    return {"name": name, "description": str(payload.get("description") or "")[:500],
            "docs": str(payload.get("docs") or "")[:4000], "workflow": wf, "params": norm_params, "outputs": norm_outs, "heavy_task": heavy}


# --- image params (path / image_b64): files in ComfyUI/input ---

def _img_ext(data):
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return ".png"
    if data[:3] == b"\xff\xd8\xff":
        return ".jpg"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return ".webp"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return ".gif"
    return None


def _input_dest(filename):
    """Free destination path in ComfyUI/input for filename (numeric suffix on collision)."""
    dest = os.path.join(COMFY_INPUT_DIR, filename)
    if not os.path.exists(dest):
        return dest, filename
    stem, ext = os.path.splitext(filename)
    n = 1
    while True:
        cand = f"{stem}_{n}{ext}"
        dest = os.path.join(COMFY_INPUT_DIR, cand)
        if not os.path.exists(dest):
            return dest, cand
        n += 1


def cleanup_image_files(files):
    for f in files or []:
        try:
            os.remove(f)
        except OSError:
            pass


def materialize_image_params(schema, given, tag):
    """Resolve path/image_b64 params into files in ComfyUI/input.
    Returns (given2, temp_files): given2 maps image params to input filenames.
    A 'path' already inside ComfyUI/input is referenced as-is (never deleted);
    copies and decoded b64 files are temp and must be cleaned by the caller
    after the job (or check) finishes. On error partial copies are removed
    here and OrchError is raised."""
    given2 = dict(given or {})
    temps = []
    try:
        os.makedirs(COMFY_INPUT_DIR, exist_ok=True)
        for p in schema:
            if p["type"] not in WF_IMG_TYPES:
                continue
            name = p["name"]
            if name in given2:
                raw = given2[name]
            elif p.get("default") is not None:
                raw = p["default"]
            else:
                continue
            if p["type"] == "path":
                if not isinstance(raw, str) or not raw.strip():
                    raise OrchError(400, f"param '{name}': path must be a non-empty string")
                src = raw.strip()
                if not os.path.isabs(src):
                    src = os.path.join(COMFY_DIR, src)
                src = os.path.normpath(src)
                if not os.path.isfile(src):
                    raise OrchError(400, f"param '{name}': file not found: {raw}")
                if os.path.getsize(src) > WF_IMG_MAX_BYTES:
                    raise OrchError(400, f"param '{name}': file larger than 20 MB: {raw}")
                if os.path.realpath(os.path.dirname(src)) == os.path.realpath(COMFY_INPUT_DIR):
                    given2[name] = os.path.basename(src)   # already in input: reference only, never cleaned
                    continue
                dest, fname = _input_dest(os.path.basename(src))
                shutil.copyfile(src, dest)
                temps.append(dest)
                given2[name] = fname
            else:  # image_b64
                if not isinstance(raw, str) or not raw.strip():
                    raise OrchError(400, f"param '{name}': image_b64 must be a non-empty base64 string")
                s = raw.strip()
                if s.startswith("data:") and "," in s:
                    s = s.split(",", 1)[1]
                try:
                    data = base64.b64decode("".join(s.split()), validate=True)
                except Exception:
                    raise OrchError(400, f"param '{name}': invalid base64 data")
                if len(data) > WF_IMG_MAX_BYTES:
                    raise OrchError(400, f"param '{name}': decoded image larger than 20 MB")
                ext = _img_ext(data)
                if not ext:
                    raise OrchError(400, f"param '{name}': not a recognized image (png/jpeg/webp/gif)")
                dest, fname = _input_dest(f"relay_{tag}_{name}{ext}")
                with open(dest, "wb") as f:
                    f.write(data)
                temps.append(dest)
                given2[name] = fname
    except BaseException:
        cleanup_image_files(temps)
        raise
    return given2, temps


def _params_echo(given, schema):
    """params_echo for the job record: base64 payloads are never stored whole."""
    echo = dict(given or {})
    for p in schema:
        if p["type"] == "image_b64" and isinstance(echo.get(p["name"]), str):
            echo[p["name"]] = f"<image_b64 {len(echo[p['name']])} chars>"
    return echo


# --- /wf/check: comfy-side validation in a CPU helper subprocess ---
# Runs the ComfyUI venv python with --cpu (no VRAM touched), initializes the
# custom-node registry like the real server (with a minimal PromptServer stub
# for import-time route decorators), then calls execution.validate_prompt
# in-process. The graph is never queued or rendered.
_WFCHECK_HELPER = r'''
import sys, os, json, asyncio
sys.argv = ["wfcheck", "--cpu", "--disable-assets"]
sys.path.insert(0, os.getcwd())
import server
from aiohttp import web
from types import SimpleNamespace
class _Stub:
    routes = web.RouteTableDef()
    def __getattr__(self, name):
        return lambda *a, **k: None
_Stub.app = SimpleNamespace(router=SimpleNamespace(frozen=True), add_routes=lambda *a, **k: None)
server.PromptServer.instance = _Stub()
import nodes, execution
async def _main():
    await nodes.init_extra_nodes(init_custom_nodes=True, init_api_nodes=True)
    data = json.load(sys.stdin)
    valid, error, good, node_errors = await execution.validate_prompt(
        str(data.get("prompt_id") or "wfcheck"), data.get("graph") or {}, None)
    print("WFCHECK_RESULT:" + json.dumps(
        {"ok": bool(valid), "error": error, "node_errors": node_errors,
         "good_outputs": good}, default=str), flush=True)
asyncio.run(_main())
'''


def validate_graph_comfy(graph):
    """Validate a substituted graph with the own validate_prompt of ComfyUI in
    a throwaway CPU subprocess (ComfyUI venv). Never queues a prompt."""
    payload = json.dumps({"prompt_id": "wfcheck", "graph": graph}).encode("utf-8")
    try:
        r = subprocess.run([COMFY_PYTHON, "-c", _WFCHECK_HELPER], input=payload,
                           capture_output=True, timeout=300, cwd=COMFY_DIR)
    except subprocess.TimeoutExpired:
        raise OrchError(502, "wf/check: comfy validation helper timed out (300 s)")
    except OSError as e:
        raise OrchError(502, f"wf/check: cannot start comfy python {COMFY_PYTHON}: {e}")
    out = (r.stdout or b"").decode("utf-8", "replace")
    hits = [l for l in out.splitlines() if l.startswith("WFCHECK_RESULT:")]
    if not hits:
        tail = (r.stderr or b"").decode("utf-8", "replace").strip().splitlines()[-3:]
        raise OrchError(502, f"wf/check helper failed (rc={r.returncode}): {' | '.join(tail)[:400]}")
    return json.loads(hits[-1][len("WFCHECK_RESULT:"):])


WF_ROOT_DOCS = {
    "service": "relay-sy :8080 - chat (OpenAI-compatible) + ComfyUI workflow registry",
    "chat": "POST /v1/chat/completions (also /v1/responses, /v1/messages); GET /v1/status; GET /v1/models",
    "workflows": {
        "list": "GET /wf - all registered workflows (params schema, outputs, sha1, docs)",
        "one": "GET /wf/<name> - full registry record of one workflow",
        "run": "POST /wf/run {name, params, async, heavy_task} - without async it waits for the render and returns outputs; with async:true it returns {job_id} at once; optional heavy_task (bool) overrides the registry heavy_task flag for this run only (true = full engine unload, false = resize path); optional wait_quiet (bool, default true): heavy renders wait for chat quiet before unloading (chat_quiet_s), false unloads immediately; heavy_task:false (resize) renders run in parallel with chat",
        "status": "GET /wf/status/<job_id> - job state, outputs, error, timings",
        "batch": "POST /wf/run/batch {name, items:[{params},...], heavy_task?, wait_quiet?, stop_after?} -> {batch_id}; GET /wf/batch/status/<batch_id> -> {state,total,done,current_index,results[]}; items run sequentially under ONE scheduler transition, an item error does not fail the batch; resize (heavy_task:false) batches also run in parallel with chat",
        "check": "POST /wf/check {name, params} -> {ok, node_errors, error, sha1} - validation only, nothing is queued or rendered",
        "register": "POST /wf/register (registry record JSON); POST /wf/unregister {name}",
        "tools": "GET /v1/tools - workflows as OpenAI function-calling tools",
    },
    "images": {
        "upload": "POST /comfy/upload/image (multipart, field 'image') -> {name: <file>}; pass that filename as a plain string param whose input is a LoadImage",
        "path_param": "param type 'path': value = server path (absolute, or relative to ComfyUI/) - relay copies the file into ComfyUI/input (max 20 MB) and substitutes the filename; the copy is deleted when the job ends",
        "b64_param": "param type 'image_b64': value = base64 image (png/jpeg/webp/gif, max 20 MB decoded) - relay writes it into ComfyUI/input and substitutes the generated filename; deleted when the job ends",
    },
    "comfy": "POST /comfy/* - passthrough to ComfyUI :8188 (/comfy/prompt, /comfy/upload/image, /comfy/view, ...)",
    "state": "GET /api/queue, GET /api/orchestrator, GET /api/logs",
}


def apply_params(graph, schema, given):
    """Substitute params into the graph by node_id/input_name. Unknown param -> 400
    with the expected list; required without default and without value -> 400.
    Optional without value and without default — graph value untouched (e.g. seed)."""
    if given is None:
        given = {}
    if not isinstance(given, dict):
        raise OrchError(400, "params: must be an object {name: value}")
    known = {p["name"] for p in schema}
    unknown = sorted(k for k in given if k not in known)
    if unknown:
        expected = "; ".join(f"{p['name']} ({p['type']}"
                             + (", required" if p["required"] else "") + ")"
                             for p in schema) or "— schema has no params"
        raise OrchError(400, f"unknown params: {unknown}. Expected: {expected}")
    missing = [p["name"] for p in schema
               if p["required"] and p["name"] not in given and p["default"] is None]
    if missing:
        raise OrchError(400, f"required params not set: {missing}")
    g = {}
    for nid, node in graph.items():
        nn = dict(node)                       # keep all node fields (aux_id etc.)
        nn["inputs"] = dict(node.get("inputs") or {})
        g[nid] = nn
    for p in schema:
        name = p["name"]
        unlink = p.get("unlink")
        if name in given:
            # param passed — apply the value to its own input, do not touch the link
            v = given[name]
            g[p["node_id"]]["inputs"][p["input_name"]] = coerce_param(v, p["type"], name)
            continue
        if p["default"] is not None:
            v = p["default"]
        else:
            # not passed and no default — with unlink cut the linked input;
            # without unlink — graph value untouched
            if unlink:
                uid = unlink["node_id"]; uinput = unlink["input_name"]
                if uid in g and uinput in (g[uid].get("inputs") or {}):
                    g[uid]["inputs"].pop(uinput, None)
            continue
        # not passed but there is a default and it does not match skip-if-default logic:
        # with unlink — cut the link when value==default; without unlink — set the default
        if unlink and v == p["default"]:
            uid = unlink["node_id"]; uinput = unlink["input_name"]
            if uid in g and uinput in (g[uid].get("inputs") or {}):
                g[uid]["inputs"].pop(uinput, None)
        elif p.get("skip_if_default") and p["default"] is not None and v == p["default"]:
            g[p["node_id"]]["inputs"].pop(p["input_name"], None)
        else:
            g[p["node_id"]]["inputs"][p["input_name"]] = coerce_param(v, p["type"], name)
    return g


class WorkflowReg:
    """Files <name>.json in workflows_dir; read from disk on every call —
    editing/adding a file is picked up without an orchestrator restart."""

    def __init__(self, d):
        self.dir = d
        self.lock = threading.RLock()
        try:
            os.makedirs(d, exist_ok=True)
        except OSError as e:
            LOG.add(f"WARN: failed to create workflow directory {d}: {e!r}", echo=False)

    def _path(self, name):
        if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,63}", str(name)):
            raise OrchError(400, f"workflow name '{name}' is invalid")
        return os.path.join(self.dir, name + ".json")

    def _load_file(self, path):
        try:
            with open(path, encoding="utf-8") as f:
                rec = json.load(f)
        except (OSError, ValueError):
            return None
        if not isinstance(rec, dict) or not isinstance(rec.get("workflow"), dict):
            return None
        rec["sha1"] = wf_canon_hash(rec["workflow"])   # live hash (the file may have been edited)
        return rec

    def list(self):
        with self.lock:
            out = []
            try:
                names = sorted(os.listdir(self.dir))
            except OSError:
                return out
            for fn in names:
                if not fn.endswith(".json"):
                    continue
                rec = self._load_file(os.path.join(self.dir, fn))
                if rec:
                    out.append({"name": rec.get("name"),
                                "description": rec.get("description", ""),
                                "docs": rec.get("docs") or "",
                                "params": rec.get("params", []),
                                "outputs": rec.get("outputs", []),
                                "heavy_task": bool(rec.get("heavy_task")),
                                "nodes": len(rec["workflow"]),
                                "sha1": rec["sha1"],
                                "sha1_registered": rec.get("sha1_registered"),
                                "rehashed": rec.get("sha1_registered") not in (None, rec["sha1"]),
                                "registered": rec.get("registered")})
            return out

    def get(self, name):
        with self.lock:
            return self._load_file(self._path(name))

    def register(self, payload):
        rec = wf_validate_payload(payload)
        with self.lock:
            rec["sha1_registered"] = wf_canon_hash(rec["workflow"])
            rec["registered"] = round(time.time(), 1)
            path = self._path(rec["name"])
            existed = os.path.exists(path)
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(rec, f, ensure_ascii=False, indent=1)
            os.replace(tmp, path)
        decision("wf_register", f"{rec['name']} sha1={rec['sha1_registered'][:10]} "
                 f"params={len(rec['params'])} outputs={len(rec['outputs'])}"
                 + (" (overwrite)" if existed else ""))
        notify("wf_register", name=rec["name"], sha1=rec["sha1_registered"])
        return {"name": rec["name"], "sha1": rec["sha1_registered"], "replaced": existed,
                "params": len(rec["params"]), "outputs": len(rec["outputs"]),
                "nodes": len(rec["workflow"])}

    def unregister(self, name):
        with self.lock:
            path = self._path(name)
            if not os.path.exists(path):
                raise OrchError(404, f"workflow '{name}' is not registered")
            os.remove(path)
        decision("wf_unregister", name)
        return {"removed": name, "ok": True}


WF = WorkflowReg(WF_DIR)

# --- async jobs: /wf/run {"async": true} -> {"job_id"}, /wf/status/<job_id> ---

_JOBS_LOCK = threading.RLock()
_JOBS = {}
_JOBS_SEQ = [0]


def job_new(name, params_echo, declared_outputs):
    with _JOBS_LOCK:
        _JOBS_SEQ[0] += 1
        jid = f"wf-{_JOBS_SEQ[0]:06d}-{random.randint(0, 9999):04d}"
        _JOBS[jid] = {"job_id": jid, "name": name, "state": "queued",
                      "created": round(time.time(), 1),
                      "params_echo": params_echo or {},
                      "outputs": [], "error": None, "timings": {}, "prompt_id": None,
                      "declared_outputs": declared_outputs or []}
        while len(_JOBS) > 500:   # ring: newest matters most
            del _JOBS[min(_JOBS, key=lambda k: _JOBS[k]["created"])]
        return _JOBS[jid]


def job_update(jid, **kw):
    with _JOBS_LOCK:
        rec = _JOBS.get(jid)
        if rec:
            rec.update(kw)
        return rec


def job_get(jid):
    with _JOBS_LOCK:
        return _JOBS.get(jid)


# --- batch jobs: /wf/run/batch — n items of one wf under ONE scheduler transition ---

_BATCHES_LOCK = threading.RLock()
_BATCHES = {}
_BATCH_SEQ = [0]


def batch_new(name, total):
    with _BATCHES_LOCK:
        _BATCH_SEQ[0] += 1
        bid = f"wf-batch-{_BATCH_SEQ[0]:06d}-{random.randint(0, 9999):04d}"
        _BATCHES[bid] = {"batch_id": bid, "name": name, "state": "queued", "total": total,
                         "done": 0, "current_index": 0, "created": round(time.time(), 1),
                         "error": None, "timings": {},
                         "results": [{"job_id": None, "state": "queued", "outputs": [], "error": None}
                                     for _ in range(total)]}
        while len(_BATCHES) > 200:
            old = min(_BATCHES, key=lambda k: _BATCHES[k]["created"])
            if _BATCHES[old]["state"] in ("queued", "running"):
                break
            del _BATCHES[old]
        return bid


def batch_update(bid, **kw):
    with _BATCHES_LOCK:
        rec = _BATCHES.get(bid)
        if rec:
            rec.update(kw)
        return rec


def batch_get(bid):
    with _BATCHES_LOCK:
        return _BATCHES.get(bid)


def batch_current():
    """The queued/running batch for the dashboard snapshot (or None)."""
    with _BATCHES_LOCK:
        for rec in sorted(_BATCHES.values(), key=lambda r: r["created"], reverse=True):
            if rec["state"] in ("queued", "running"):
                return {"batch_id": rec["batch_id"], "name": rec["name"], "state": rec["state"],
                        "total": rec["total"], "done": rec["done"], "current_index": rec["current_index"]}
    return None


def _batch_result(bid, idx, **kw):
    with _BATCHES_LOCK:
        rec = _BATCHES.get(bid)
        if rec and 0 <= idx < len(rec["results"]):
            rec["results"][idx].update(kw)


def run_wf_batch(bid, name, wf, items, want_b64, heavy_override, stop_after, wait_quiet=None):
    """Batch executor: ONE acquire (one unload/resize transition) for all items,
    executed strictly in order; an item error never fails the batch.
    stop_after (0-based index): finish that item, mark the rest skipped, stop."""
    why_batch = f"wf/{name} #batch {bid}"
    schema = wf["params"]
    declared = wf["outputs"]
    batch_update(bid, state="running")
    decision("wf_batch_start", f"{why_batch}: {len(items)} items, heavy_override={heavy_override}")
    notify("wf_batch_start", batch_id=bid, wf=name, total=len(items))
    tk = None
    ok_any = False
    t_enq = time.time()
    trans = {}
    t_grant = t_enq
    stopped = False
    try:
        _bmeta = {}
        if isinstance(heavy_override, bool):
            _bmeta["heavy_task"] = heavy_override
        if isinstance(wait_quiet, bool):
            _bmeta["wait_quiet"] = wait_quiet
        tk = acquire("image", why=why_batch, meta=_bmeta or None)
        t_grant = time.time()
        trans = tk.meta.get("transition") or {}
        batch_update(bid, timings={"queue_s": round(t_grant - t_enq, 1),
                                   "unload_llm_s": trans.get("unload_llm_s") or 0.0,
                                   "load_model_s": trans.get("load_model_s") or 0.0})
        for idx, item_params in enumerate(items):
            job = job_new(name, _params_echo(item_params, schema), declared)
            why_i = f"wf/{name} #{job['job_id']}"
            batch_update(bid, current_index=idx)
            _batch_result(bid, idx, job_id=job["job_id"], state="running")
            t_i0 = time.time()
            timings_i = {"queue_s": round(t_grant - t_enq, 1) if idx == 0 else 0.0,
                         "unload_llm_s": (trans.get("unload_llm_s") or 0.0) if idx == 0 else 0.0,
                         "load_model_s": (trans.get("load_model_s") or 0.0) if idx == 0 else 0.0}
            temps = []
            try:
                tag = f"{int(time.time()) % 100000:05d}{random.randint(0, 9999):04d}"
                given, temps = materialize_image_params(schema, item_params, tag)
                graph = apply_params(wf["workflow"], schema, given)
                fp0 = comfy_fingerprint()
                if fp0 is None:
                    raise OrchError(502, "comfy not responding before the prompt (/system_stats)")
                pid, err = comfy_prompt(graph)
                if err:
                    raise OrchError(502, f"comfy did not accept the graph: {err}")
                job_update(job["job_id"], prompt_id=pid, state="running")
                decision("render_start", f"{why_i} → prompt {pid} (batch {idx + 1}/{len(items)})")
                notify("render_start", job_id=job["job_id"], wf=name, prompt_id=pid, batch_id=bid)
                verdict, payload = comfy_outputs_v2(pid, RENDER_TIMEOUT_S, fp0)
                timings_i["render_s"] = round(time.time() - t_i0, 1)
                timings_i["total_s"] = round(time.time() - t_i0, 1)
                if verdict == "ok":
                    files = wf_output_urls(collect_outputs(payload, declared), want_b64)
                    job_update(job["job_id"], state="done", outputs=files, timings=timings_i)
                    _batch_result(bid, idx, state="done", outputs=files, error=None)
                    ok_any = True
                else:
                    if verdict == "timeout":
                        comfy_interrupt()
                    elif verdict == "crash":
                        comfy_recover_after_crash(payload)
                    elif verdict == "unresponsive":
                        comfy_recover_after_unresponsive(payload)
                    msg = f"{verdict}: {payload}"
                    job_update(job["job_id"], state="error", error=msg, timings=timings_i)
                    _batch_result(bid, idx, state="error", error=msg)
            except OrchError as e:
                timings_i["total_s"] = round(time.time() - t_i0, 1)
                job_update(job["job_id"], state="error", error=e.msg, timings=timings_i)
                _batch_result(bid, idx, state="error", error=e.msg)
            except Exception as e:
                msg = f"{e.__class__.__name__}: {e}"
                timings_i["total_s"] = round(time.time() - t_i0, 1)
                job_update(job["job_id"], state="error", error=msg, timings=timings_i)
                _batch_result(bid, idx, state="error", error=msg)
            finally:
                cleanup_image_files(temps)
            with _BATCHES_LOCK:
                rec = _BATCHES.get(bid)
                done_n = sum(1 for r in (rec["results"] if rec else []) if r["state"] in ("done", "error"))
            batch_update(bid, done=done_n)
            if stop_after is not None and idx >= stop_after and idx < len(items) - 1:
                with _BATCHES_LOCK:
                    rec = _BATCHES.get(bid)
                    if rec:
                        for r in rec["results"][idx + 1:]:
                            if r["state"] == "queued":
                                r["state"] = "skipped"
                stopped = True
                break
        with _BATCHES_LOCK:
            done_n = ( _BATCHES.get(bid) or {}).get("done", 0)
        batch_update(bid, state="stopped" if stopped else "done", current_index=len(items),
                     timings={"queue_s": round(t_grant - t_enq, 1),
                              "unload_llm_s": trans.get("unload_llm_s") or 0.0,
                              "load_model_s": trans.get("load_model_s") or 0.0,
                              "total_s": round(time.time() - t_enq, 1)})
        decision("wf_batch_stopped" if stopped else "wf_batch_done",
                 f"{why_batch}: done={done_n}/{len(items)}")
        notify("wf_batch_done", batch_id=bid, wf=name, stopped=stopped, done=done_n)
    except OrchError as e:
        batch_update(bid, state="error", error=e.msg, current_index=len(items))
        decision("wf_batch_error", f"{why_batch}: {e.msg}")
        notify("wf_batch_error", batch_id=bid, wf=name, error=e.msg[:300])
    except Exception as e:
        msg = f"{e.__class__.__name__}: {e}"
        batch_update(bid, state="error", error=msg, current_index=len(items))
        LOG.add(f"wf batch {bid} failed: {e!r}")
        notify("wf_batch_error", batch_id=bid, wf=name, error=msg[:300])
    finally:
        if tk is not None:
            release(tk, ok=True, rendered=True)
            if not ok_any:
                async_restore_engine(f"{why_batch}: batch produced no output")


def collect_outputs(entry, declared):
    """Outputs from comfy history across ALL buckets (donor collect_files: images/gifs/
    audio/files); kind comes from the declared outputs by node_id, otherwise from the bucket.
    temp files are skipped (easy-use previews are deleted after the final save)."""
    want = {d["node_id"]: d["kind"] for d in (declared or [])}
    files = []
    for node_id, val in (entry.get("outputs") or {}).items():
        if not isinstance(val, dict):
            continue
        for bucket, kind0 in WF_BUCKET_KIND.items():
            for item in val.get(bucket) or []:
                if not (isinstance(item, dict) and item.get("filename")):
                    continue
                if item.get("type") == "temp":
                    continue
                files.append({"kind": want.get(node_id, kind0), "node_id": node_id,
                              "filename": item["filename"],
                              "subfolder": item.get("subfolder", ""),
                              "type": item.get("type", "output")})
    return files


def wf_output_urls(files, want_b64):
    """For each output — a /view URL (via our /comfy/view proxy); with want_b64 —
    additionally b64 (images/small files; video in b64 — on request)."""
    for f in files:
        q = urllib.parse.urlencode({"filename": f["filename"], "subfolder": f["subfolder"],
                                    "type": f["type"]})
        f["url"] = f"{PUBLIC}/comfy/view?{q}"
        if want_b64:
            st, raw = http_call("GET", f"{COMFY}/view?{q}", timeout=300)
            if st == 200 and raw:
                f["b64"] = base64.b64encode(raw).decode("ascii")
            else:
                f["b64_error"] = f"/view → HTTP {st}"
    return files


def wf_tools():
    """GET /v1/tools: registered wf in OpenAI tools format — agents call
    them via function calling, without reading the documentation."""
    tmap = {"string": "string", "int": "integer", "float": "number", "bool": "boolean",
            "path": "string", "image_b64": "string"}
    tools = []
    for w in WF.list():
        props, required = {}, []
        for p in w["params"]:
            prop = {"type": tmap.get(p["type"], "string"),
                    "description": p.get("description", "")}
            if p.get("default") is not None:
                prop["default"] = p["default"]
            props[p["name"]] = prop
            if p.get("required"):
                required.append(p["name"])
        tools.append({"type": "function", "function": {
            "name": w["name"], "description": w.get("description", ""),
            "parameters": {"type": "object", "properties": props, "required": required}}})
    return tools


# ---------------------------------------------------------------------------
# Deterministic comfy crash detection (v0.2.0): /system_stats fingerprint,
# /history, /queue — no guessing by time. Watchdog is only against hangs.
# ---------------------------------------------------------------------------

def comfy_fingerprint():
    """system_stats -> comfy process fingerprint (startup_time if comfy provides it,
    otherwise version+os). None = /system_stats not responding."""
    st, body = http_json("GET", f"{COMFY}/system_stats", timeout=10)
    if st != 200:
        return None
    sysd = body.get("system") or {}
    return {"startup_time": sysd.get("startup_time"),
            "version": sysd.get("comfyui_version"), "os": sysd.get("os")}


def _exec_error_text(msgs):
    """Extract execution_error from status.messages: node/type/exception text."""
    for m in msgs:
        if isinstance(m, (list, tuple)) and m and m[0] == "execution_error":
            d = m[1] if len(m) > 1 and isinstance(m[1], dict) else {}
            return (f"node {d.get('node_id')} ({d.get('node_type')}): "
                    f"{d.get('exception_message') or d.get('exception_type') or 'execution_error'}")
    return "execution_error (no details in history — see the comfy log)"


def comfy_outputs_v2(pid, timeout_s, fp0):
    """Deterministic job waiting (v0.2.0, replaces comfy_outputs):
      (1) /history/<id> exists, success -> ("ok", entry)
      (2) /history/<id> exists, status error -> ("error", reason); CUDA OOM -> POST /free
      (3) /history/<id> absent AND (system_stats not responding OR fingerprint changed)
          AND the job is not visible in the queue -> ("crash", reason) — the process died mid-job
      (4) watchdog: > stuck_timeout_s without progress AND /system_stats not responding
          -> ("unresponsive", reason)
    Timeout is only a cap against an eternal hang -> ("timeout", ...)."""
    start = time.time()
    deadline = start + timeout_s
    last_progress = time.time()
    last_msgs = -1
    silent_since = None
    SILENT_GRACE_S = 300      # donor: silent /history with a live queue is normal

    def queue_busy():
        st, q = http_json("GET", f"{COMFY}/queue", timeout=15)
        if st != 200:
            return None
        return bool(q.get("queue_running") or q.get("queue_pending"))

    while time.time() < deadline:
        now = time.time()
        st, hist = http_json("GET", f"{COMFY}/history/{pid}", timeout=15)
        if st == 200 and pid in hist:
            entry = hist[pid]
            status = entry.get("status") or {}
            msgs = status.get("messages") or []
            outs = entry.get("outputs") or {}
            if len(msgs) != last_msgs or outs:
                last_progress, last_msgs, silent_since = now, len(msgs), None
            if status.get("status_str") == "error" or status.get("completed") and not outs:
                reason = _exec_error_text(msgs)
                if "out of memory" in reason.lower():
                    comfy_free()   # (2): free the weights after a CUDA OOM
                    reason += " — CUDA OOM: POST /free sent"
                return ("error", reason)
            if outs:
                return ("ok", entry)
        elif st == 200:
            # id not in history yet (pending in the queue). Queue presence is NOT
            # progress (v0.2.0: progress = history.messages/outputs events),
            # otherwise the watchdog would not see a hung job.
            q = queue_busy()
            if not q:
                # neither in history nor in the queue: crashed or vanished
                fp = comfy_fingerprint()
                if fp is None:
                    return ("crash", "history and queue are empty, /system_stats not responding — "
                                     "comfy died mid-job")
                if fp != fp0:
                    return ("crash", f"fingerprint changed ({fp0} -> {fp}) — "
                                     "comfy restarted mid-job")
                return ("error", "prompt vanished (history+queue empty, server alive)")
        else:
            # /history not responding: is the server alive at all?
            if comfy_fingerprint() is None:
                if silent_since is None:
                    silent_since = now          # short grace for a network glitch
                if now - silent_since > 5:
                    return ("crash", f"/history and /system_stats not responding for "
                                     f"{int(now - silent_since)}s — comfy died mid-job")
            else:
                fp = comfy_fingerprint()
                if fp != fp0:
                    return ("crash", "fingerprint changed while /history was unavailable — "
                                     "comfy restarted mid-job")
                if silent_since is None:
                    silent_since = now
                if now - silent_since > SILENT_GRACE_S:
                    LOG.add(f"comfy /history silent {int(now - silent_since)}s, server alive — "
                            f"waiting (the HTTP loop is busy with the render)")
                    silent_since = now
        # (4) watchdog: no progress longer than stuck AND the server is not responding
        if now - last_progress > STUCK_TIMEOUT_S and comfy_fingerprint() is None:
            return ("unresponsive", f"no progress {int(now - last_progress)}s "
                                    f"(> stuck_timeout_s {STUCK_TIMEOUT_S:.0f}s) and "
                                    "/system_stats not responding")
        time.sleep(3)
    return ("timeout", f"render did not finish within {timeout_s:.0f}s "
                       f"(cap against an eternal hang)")


def comfy_recover_after_crash(reason):
    """(3): crash is deterministic -> job to failed, POST to the supervisor
    /api/restart?id=comfy; do not submit the next job until /system_stats
    responds HEALTH_GATE_N times (health-gate in transition_image)."""
    decision("comfy_crash", f"deterministic comfy crash: {reason}")
    notify("comfy_crash", reason=reason)
    st, body = http_json("POST", f"{SUPERV}/api/restart?id={COMFY_COMP}", {}, timeout=30)
    if st == 200:
        LOG.add(f"comfy crashed mid-job -> supervisor restarting it ({reason[:140]})")
    else:
        LOG.add(f"WARN: /api/restart failed (HTTP {st} {body}) — trying stop+start")
        http_json("POST", f"{SUPERV}/api/stop?id={COMFY_COMP}", {}, timeout=15)
        http_json("POST", f"{SUPERV}/api/start?id={COMFY_COMP}", {}, timeout=15)
    ST["comfy_health_gate"] = HEALTH_GATE_N


def comfy_recover_after_unresponsive(reason):
    """(4): like (3), but restart only after HEALTH_GATE_N failed health checks
    with a 5s pause. If the server answered on its own before that — no restart needed."""
    decision("comfy_unresponsive", reason)
    notify("comfy_unresponsive", reason=reason)
    fails = 0
    for _ in range(HEALTH_GATE_N):
        time.sleep(5)
        if comfy_fingerprint() is None:
            fails += 1
        else:
            break
    if fails >= HEALTH_GATE_N:
        LOG.add(f"comfy unresponsive: {fails} failed health checks -> restart via the supervisor")
        comfy_recover_after_crash(reason)   # same path as (3)
    else:
        LOG.add("comfy unresponsive: the server answered before the restart — no restart needed")


# ---------------------------------------------------------------------------
# Wf-job executor: common road for sync/async (queue -> arbitration -> /prompt ->
# deterministic waiting -> outputs). Timings are in every response.
# ---------------------------------------------------------------------------

def run_wf_job(job, graph, want_b64, why, owner=None, temp_files=None, heavy_override=None, wait_quiet=None):
    """Update the job record; returns (outputs|None, err|None, timings)."""
    ok = False
    tk = None
    t_enq = time.time()
    timings = {}
    verdict = "error"
    try:
        _acq_meta = {}
        if isinstance(heavy_override, bool):
            _acq_meta["heavy_task"] = heavy_override
        if isinstance(wait_quiet, bool):
            _acq_meta["wait_quiet"] = wait_quiet
        tk = acquire("image", why=why, owner=owner, meta=_acq_meta or None)
        t_grant = time.time()
        trans = tk.meta.get("transition") or {}
        timings.update({"queue_s": round(t_grant - t_enq, 1),
                        "unload_llm_s": trans.get("unload_llm_s") or 0.0,
                        "load_model_s": trans.get("load_model_s") or 0.0})
        fp0 = comfy_fingerprint()
        if fp0 is None:
            raise OrchError(502, "comfy not responding before the prompt (/system_stats)")
        pid, err = comfy_prompt(graph)
        if err:
            raise OrchError(502, f"comfy did not accept the graph: {err}")
        job_update(job["job_id"], prompt_id=pid, state="running")
        decision("render_start", f"{why} → prompt {pid}")
        notify("render_start", job_id=job["job_id"], wf=job["name"], prompt_id=pid)
        t_render = time.time()
        verdict, payload = comfy_outputs_v2(pid, RENDER_TIMEOUT_S, fp0)
        timings["render_s"] = round(time.time() - t_render, 1)
        timings["total_s"] = round(time.time() - t_enq, 1)
        if verdict == "ok":
            files = wf_output_urls(collect_outputs(payload, job["declared_outputs"]), want_b64)
            job_update(job["job_id"], state="done", outputs=files, timings=timings)
            decision("render_done", f"{why} prompt {pid}: {len(files)} outputs "
                     f"in {timings['render_s']}s (queue {timings['queue_s']}, "
                     f"unload {timings['unload_llm_s']})")
            notify("render_done", job_id=job["job_id"], prompt_id=pid, n=len(files),
                   timings=timings)
            ok = True
            return files, None, timings
        if verdict == "timeout":
            comfy_interrupt()          # cap fired — do not leave comfy rendering
        if verdict == "crash":
            comfy_recover_after_crash(payload)
        elif verdict == "unresponsive":
            comfy_recover_after_unresponsive(payload)
        msg = f"{verdict}: {payload}"
        job_update(job["job_id"], state="error", error=msg, timings=timings)
        notify("render_error", job_id=job["job_id"], prompt_id=pid, error=msg[:300])
        return None, msg, timings
    except OrchError as e:
        verdict = "error"
        timings["total_s"] = round(time.time() - t_enq, 1)
        job_update(job["job_id"], state="error", error=e.msg, timings=timings)
        return None, e.msg, timings
    finally:
        cleanup_image_files(temp_files)
        if tk is not None:
            release(tk, ok=True, rendered=True)
        if not ok:
            # comfy produced no output -> lazily return the engine (fault-tolerance requirement)
            async_restore_engine(f"{why}: {verdict}")


# ---------------------------------------------------------------------------
# Transparent /comfy/prompt: image ticket + watcher, the client gets the response right away
# ---------------------------------------------------------------------------

def watch_external_prompt(pid, ticket, why):
    """In the background wait for the foreign prompt to finish (the same deterministic crash detection
    as /wf/run) and only then release VRAM ownership."""
    try:
        fp0 = comfy_fingerprint()
        if fp0 is None:
            verdict, payload = "error", "comfy not responding (/system_stats)"
        else:
            verdict, payload = comfy_outputs_v2(pid, RENDER_TIMEOUT_S, fp0)
        if verdict == "ok":
            decision("external_render_done", f"prompt {pid}: outputs received ({why})")
            release(ticket, ok=True, rendered=True)
            return
        if verdict == "timeout":
            comfy_interrupt()
        if verdict == "crash":
            comfy_recover_after_crash(payload)
        elif verdict == "unresponsive":
            comfy_recover_after_unresponsive(payload)
        LOG.add(f"WARN: external comfy prompt {pid}: {verdict}: {payload}")
        notify("external_render_error", prompt_id=pid, error=f"{verdict}: {payload}"[:300])
        release(ticket, ok=False, rendered=True)
        async_restore_engine(f"external comfy prompt {pid} failed ({verdict})")
    except Exception as e:
        LOG.add(f"external prompt watcher {pid}: {e!r}")
        release(ticket, ok=False, rendered=True)
        async_restore_engine(f"external comfy prompt {pid} failed (watcher)")


# ---------------------------------------------------------------------------
# HTTP handler
# ---------------------------------------------------------------------------



_REAL_MODEL = [""]
_REAL_MODEL_T = [0.0]

def real_model():
    now = time.time()
    if _REAL_MODEL[0] and now - _REAL_MODEL_T[0] < 60:
        return _REAL_MODEL[0]
    try:
        with urllib.request.urlopen(SERVE + "/v1/models", timeout=5) as r:
            j = json.loads(r.read().decode("utf-8", "replace"))
        data = j.get("data") or []
        if data and isinstance(data[0], dict) and data[0].get("id"):
            _REAL_MODEL[0] = str(data[0]["id"])
            _REAL_MODEL_T[0] = now
    except Exception:
        pass
    return _REAL_MODEL[0]

_REAL_REFRESHING = [False]

def _kick_real_model():
    """Non-blocking model-name cache refresh — for the dashboard live pill."""
    if time.time() - _REAL_MODEL_T[0] < 60 or _REAL_REFRESHING[0]:
        return
    _REAL_REFRESHING[0] = True
    def _r():
        try:
            real_model()
        finally:
            _REAL_REFRESHING[0] = False
    threading.Thread(target=_r, daemon=True).start()


# ---------------------------------------------------------------------------
# Video input on the relay side (strata files are not edited — updates pass
# without merges): video_url / input_video / video block -> ffmpeg frames -> ordinary
# image parts with "<t seconds>" labels. serve already handles images (mmproj).
# ---------------------------------------------------------------------------

VIDEO_PART_TYPES = ("video_url", "input_video", "video")
VIDEO_OPTS = ("fps", "max_frames", "max_side")
_VIDEO_CACHE = {}                   # src+opts -> (frames, ts); non-data sources only
_VIDEO_CACHE_LOCK = threading.Lock()


def _video_cfg():
    c = CFG.get("video") or {}
    return {"enabled": bool(c.get("enabled", True)),
            "crop": bool(c.get("crop", True)),
            "crop_limit": int(c.get("crop_limit", 24)),
            "ffmpeg": os.path.expanduser(str(c.get("ffmpeg") or "~/.local/bin/ffmpeg")),
            "ffprobe": os.path.expanduser(str(c.get("ffprobe") or "~/.local/bin/ffprobe")),
            "fps": float(c.get("fps", 1.0)),
            "max_frames": int(c.get("max_frames", 24)),
            "max_side": int(c.get("max_side", 512)),
            "quality": int(c.get("quality", 3)),
            "max_mb": int(c.get("max_mb", 200)),
            "encode_s": float(c.get("encode_s", 300)),
            "cache": int(c.get("cache", 16))}


def _video_source(part):
    """Source of a video part (data: / http(s) / local path) and its options."""
    src = part.get("video_url")
    if part.get("type") == "video":
        src = part.get("source") or part.get("video") or {}
        if isinstance(src, dict) and src.get("type") == "base64":
            src = "data:%s;base64,%s" % (src.get("media_type") or "video/mp4", src.get("data") or "")
    opts = {}
    if isinstance(src, dict):
        for k in VIDEO_OPTS:
            if src.get(k) is not None:
                opts[k] = src[k]
        src = src.get("url") or src.get("path") or ""
    for k in VIDEO_OPTS:
        if part.get(k) is not None:
            opts[k] = part[k]
    return str(src or ""), opts


def _video_materialize(src, cfg):
    """ffmpeg path + a temp file to clean up afterwards."""
    import tempfile
    if src.startswith("data:"):
        payload = src.partition(",")[2]
        if len(payload) * 3 // 4 > cfg["max_mb"] << 20:
            raise OrchError(413, "video larger than %d MB" % cfg["max_mb"])
        tmp = tempfile.NamedTemporaryFile(prefix="relay-video-", suffix=".bin", delete=False)
        try:
            tmp.write(base64.b64decode(payload + "=" * (-len(payload) % 4)))
        finally:
            tmp.close()
        return tmp.name, tmp
    if src.startswith("http://") or src.startswith("https://"):
        return src, None
    if os.path.isfile(src):
        if os.path.getsize(src) > cfg["max_mb"] << 20:
            raise OrchError(413, "video larger than %d MB" % cfg["max_mb"])
        return src, None
    raise OrchError(400, "video not found: %s" % src[:120])


def _video_frames(src, opts, cfg):
    """Video frames [(ts, jpeg)]: ffmpeg, max_side on the long side, <= max_frames."""
    import subprocess, tempfile, time as _t
    fps = float(opts.get("fps", cfg["fps"]) or cfg["fps"])
    cap = int(opts.get("max_frames", cfg["max_frames"]) or cfg["max_frames"])
    side = int(opts.get("max_side", cfg["max_side"]) or cfg["max_side"])
    if fps <= 0:
        fps = cfg["fps"]
    path, tmp = _video_materialize(src, cfg)
    ckey = None
    if not src.startswith("data:"):
        ckey = hashlib.sha256(("%s|%g|%d|%d" % (src, fps, cap, side)).encode("utf-8", "replace")).hexdigest()
        with _VIDEO_CACHE_LOCK:
            hit = _VIDEO_CACHE.get(ckey)
        if hit and _t.time() - hit[1] < 3600:
            return hit[0], hit[2]
    dur = 0.0
    try:
        pr = subprocess.run([cfg["ffprobe"], "-v", "error", "-show_entries", "format=duration",
                             "-of", "default=nw=1:nk=1", path], capture_output=True, timeout=60)
        try:
            dur = float((pr.stdout or b"").decode("utf-8", "replace").strip())
        except ValueError:
            dur = 0.0
    except Exception:
        dur = 0.0
    want = cap if dur <= 0 else max(1, min(cap, int(dur * fps + 0.999)))
    # Auto-crop of black bars: cropdetect over the first 60 s, apply if found
    # the area noticeably smaller than the frame (otherwise the frame drowns in black and wastes tokens).
    crop = ""
    if cfg.get("crop", True):
        try:
            cd = subprocess.run([cfg["ffmpeg"], "-v", "info", "-ss", "0", "-t", "60",
                                 "-i", path, "-vf",
                                 "cropdetect=limit=%d:round=2:reset=0" % cfg["crop_limit"],
                                 "-f", "null", "-"], capture_output=True, timeout=cfg["encode_s"])
            m = re.findall(rb"crop=(\d+):(\d+):(\d+):(\d+)", cd.stderr or b"")
            if m:
                cw, ch, cx, cy = (int(v) for v in m[-1])
                if cw > 0 and ch > 0:
                    crop = "crop=%d:%d:%d:%d," % (cw, ch, cx, cy)
        except Exception:
            crop = ""
    outdir = tempfile.mkdtemp(prefix="relay-frames-")
    frames = []
    try:
        vf = crop + "fps=%g,scale=w=%d:h=%d:force_original_aspect_ratio=decrease" % (fps, side, side)
        r = subprocess.run([cfg["ffmpeg"], "-v", "error", "-y", "-i", path, "-vf", vf,
                            "-frames:v", str(want), "-q:v", str(cfg["quality"]),
                            os.path.join(outdir, "f_%04d.jpg")],
                           capture_output=True, timeout=cfg["encode_s"])
        if r.returncode != 0:
            raise OrchError(400, "ffmpeg could not read the video: " +
                            (r.stderr or b"").decode("utf-8", "replace")[:200])
        for k, n in enumerate(sorted(os.listdir(outdir))):
            with open(os.path.join(outdir, n), "rb") as f:
                frames.append((round((k + 0.5) / fps, 1), f.read()))
    finally:
        shutil.rmtree(outdir, ignore_errors=True)
        if tmp is not None:
            try:
                os.unlink(tmp.name)
            except OSError:
                pass
    if not frames:
        raise OrchError(400, "the video has no frames")
    if ckey:
        with _VIDEO_CACHE_LOCK:
            if len(_VIDEO_CACHE) >= max(1, cfg["cache"]):
                _VIDEO_CACHE.pop(next(iter(_VIDEO_CACHE)))
            _VIDEO_CACHE[ckey] = (frames, _t.time(), crop)
    return frames, crop


def _video_rewrite(body, pth):
    """Replace video parts with frames + time labels. -> (body, info|None)."""
    cfg = _video_cfg()
    if not cfg["enabled"]:
        return body, None
    try:
        req = json.loads(body)
    except Exception:
        return body, None
    msgs = req.get("messages") if isinstance(req, dict) else None
    if not isinstance(msgs, list):
        return body, None
    style = ("anthropic" if pth == "/v1/messages" else
             "responses" if pth == "/v1/responses" else "openai")
    t0 = time.time()
    info = {"videos": 0, "frames": 0, "names": []}
    changed = False
    for m in msgs:
        if not isinstance(m, dict) or not isinstance(m.get("content"), list):
            continue
        out, mchanged = [], False
        for part in m["content"]:
            if not isinstance(part, dict) or part.get("type") not in VIDEO_PART_TYPES:
                out.append(part)
                continue
            src, opts = _video_source(part)
            if not src:
                raise OrchError(400, "video part without a source (url / path / data)")
            frames, crop = _video_frames(src, opts, cfg)
            name = os.path.basename(src.split("?")[0].rstrip("/"))[:60] or "video"
            info["videos"] += 1
            info["frames"] += len(frames)
            info["names"].append(name)
            out.append({"type": "input_text" if style == "responses" else "text",
                        "text": "Video '%s': %d frames at %.0g fps; a <t seconds> label is the frame moment."
                                % (name, len(frames), float(opts.get("fps", cfg["fps"])))})
            for ts, jpg in frames:
                b64 = base64.b64encode(jpg).decode("ascii")
                if style == "anthropic":
                    out.append({"type": "image", "source": {"type": "base64",
                                                            "media_type": "image/jpeg", "data": b64}})
                elif style == "responses":
                    out.append({"type": "input_image", "image_url": "data:image/jpeg;base64," + b64})
                else:
                    out.append({"type": "text", "text": "<%.1f seconds>" % ts})
                    out.append({"type": "image_url", "image_url": {"url": "data:image/jpeg;base64," + b64}})
            mchanged = True
        if mchanged:
            m["content"] = out
            changed = True
    if not changed:
        return body, None
    info["secs"] = round(time.time() - t0, 1)
    info["crop"] = crop
    return json.dumps(req, ensure_ascii=False).encode("utf-8"), info


def _clean_body(body_bytes, pair):
    """Donor: strip @lane from model before proxying to serve."""
    try:
        req = json.loads(body_bytes)
        if pair:
            req["model"] = pair[0]
        elif str(req.get("model") or "").strip().lower() in ("", "auto", "default"):
            real = real_model()
            if real:
                req["model"] = real
        return json.dumps(req, ensure_ascii=False).encode("utf-8")
    except Exception:
        return body_bytes


def _first_user_label(body_bytes):
    try:
        ck = chat_key_of(json.loads(body_bytes))
        return (ck[1] if ck else "")[:40]
    except Exception:
        return ""


def chat_peek(body, sid=None):
    """Preview of the lane id for logs/scheduler (no registry side effects):
    an already-registered chat — its file, a new one — chat-<key>. Otherwise in why
    acquire always wrote "chat main", although chat_bind below gave chat-<hash>.
    sid — the harness stable chat id (takes priority over the hash)."""
    if sid:
        return sid
    if not CHAT_KV:
        return DEFAULT
    try:
        ck = chat_key_of(json.loads(body))
    except Exception:
        return DEFAULT
    if not ck:
        return DEFAULT
    key = ck[0]
    with _chats_lock:
        e = _chats.get(key)
    return e["file"] if e else "chat-" + key


def queue_snapshot():
    with _sched_cv:
        return {"engine_slots": ENGINE_SLOTS, "engine_slots_now": _engine_gate.used(),
                "active_text": ST["active_text"], "active_image": ST["active_image"]}


def orchestrator_snapshot():
    """GET /api/orchestrator: queue, who is in VRAM, decisions, KV, VRAM/RAM now."""
    now = time.time()
    free_comfy = vram_free_mib()
    free = free_comfy if free_comfy is not None else vram_free_nvidia()
    src = "comfy" if free_comfy is not None else ("nvidia" if free is not None else "n/a")
    with _sched_cv:
        q_items = []
        _at = None
        _os = None
        with DROPS_LOCK:
            _dl = list(DROPS)
        for e in reversed(_dl):
            if _at and e.get("id") == _at.why and e.get("ts", 0) >= _at.arrived - 1:
                _os = dict(e)
                _os["active"] = True
                break
        if _os is None and _dl:
            _os = dict(_dl[-1])
            _os["active"] = False
        st = {"owner": ST["owner"], "active_text": ST["active_text"],
              "active_image": ST["active_image"], "engine_loaded": ST["engine_loaded"],
              "agent": ST["agent"], "comfy_holding": ST["comfy_holding"],
              "loading": ST["loading"], "draining": ST["draining"],
              "hold_left": round(max(0.0, ST.get("hold_until", 0.0) - now), 1),
              "quiet_for": round(now - ST["last_activity"], 1),
              "uptime_s": round(now - ST["started"]),
              "oneshot": _os, "model": (_REAL_MODEL[0] or ""), "batch": batch_current(), "image_parallel": bool(ST.get("image_parallel"))}
    with _kvev_lock:
        evs = list(_kvev)[-40:]
    with DEC_LOCK:
        decs = list(DEC)[-60:]
    with _chats_lock:
        chats_n = len(_chats)
    _ag = st.get("agent") or ""
    with _chats_lock:
        _ce = _chats.get(_ag) or {}
    st["agent_owner"] = str(_ce.get("owner") or "") or str(_ce.get("label") or "")
    return {"version": VERSION, "state": st,
            "queue": q_items, 
            "queue_primary": {"engine_slots": ENGINE_SLOTS, "engine_slots_now": _engine_gate.used()},
            "vram": {"free_mib": round(free) if free is not None else None,
                     "need_mib": VRAM_NEED, "source": src},
            "ram_avail_gb": mem_avail_gb(),
            "comfy_up": comfy_up(), "serve_base": SERVE, "comfy_base": COMFY,
            "supervisor": SUPERV, "comfy_component": COMFY_COMP,
            "kv_stats": KV_STATS, "kv_events": evs, "decisions": decs,
            "kv_chats_registered": chats_n,                       "oneshot": list(DROPS)[-50:], "oneshot_total": DROPS_TOTAL[0],
                        "wf": {"registered": len(WF.list()), "jobs": len(_JOBS),
                   "dir": WF_DIR, "health_gate": ST["comfy_health_gate"],
                   "stuck_timeout_s": STUCK_TIMEOUT_S}}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "relay-sy"
    # Donor: SSE stalled because of Nagle — small SSE chunks arrived in jerks (~40 ms).
    disable_nagle_algorithm = True

    def log_message(self, fmt, *args):
        pass                       # own log: switch tags stdout in the dashboard

    # --- low level ---

    def _send(self, status, obj, ctype="application/json"):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8") if not isinstance(obj, bytes) else obj
        self.send_response(status)
        self.send_header("Content-Type", ctype if isinstance(obj, bytes) else "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self):
        n = self.headers.get("Content-Length")
        if n is not None:
            try:
                return self.rfile.read(int(n))
            except ValueError:
                return b""
        if (self.headers.get("Transfer-Encoding") or "").lower() == "chunked":
            chunks = []
            while True:
                size = int(self.rfile.readline().split(b";")[0], 16)
                if not size:
                    self.rfile.readline()
                    break
                chunks.append(self.rfile.read(size))
                self.rfile.readline()
            return b"".join(chunks)
        return b""

    def _auth_ok(self):
        if not AUTH:
            return True
        h = self.headers.get("X-Relay-Key") or ""
        b = self.headers.get("Authorization") or ""
        if b.startswith("Bearer "):
            b = b[7:].strip()
        return h == AUTH or b == AUTH

    def _error(self, status, msg, etype="orchestrator_error"):
        try:
            self._send(status, {"error": {"message": str(msg), "type": etype}})
        except Exception:
            pass

    def _forward_to(self, base, body, timeout=86400, ctype=None):
        """Donor _forward: streaming proxy (SSE lives: chunked + flush + no Nagle)."""
        req = urllib.request.Request(base + self.path, data=body or None, method=self.command)
        for k, v in self.headers.items():
            if k.lower() not in ("host", "content-length", "connection",
                                 "transfer-encoding", "accept-encoding"):
                req.add_header(k, v)
        if ctype:
            req.add_header("Content-Type", ctype)
        req.add_header("Accept-Encoding", "identity")
        try:
            r = urllib.request.urlopen(req, timeout=timeout)
        except urllib.error.HTTPError as e:
            r = e                       # transparent passthrough of upstream HTTP errors
        except Exception as e:
            raise OrchError(503, f"upstream {base} unavailable: {e.__class__.__name__}: {e}")
        try:
            self.send_response(r.status)
            for k, v in r.headers.items():
                if k.lower() not in HOP:
                    self.send_header(k, v)
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            # read1, not read: read(64K) accumulates the buffer until the end of the stream and SSE went
            # in jerks; read1 gives everything already arrived over the network (donor: flush+no Nagle)
            read = getattr(r, "read1", None) or r.read
            while True:
                b = read(64 << 10)
                if not b:
                    break
                self.wfile.write(b"%X\r\n" % len(b) + b + b"\r\n")
                self.wfile.flush()
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
        finally:
            try:
                r.close()
            except Exception:
                pass

    # --- paths ---

    def do_GET(self):
        try:
            pth = urllib.parse.urlsplit(self.path).path
            if pth == "/health":
                with _sched_cv:
                    dr = ST["draining"]
                self._send(200, {"ok": not dr, "draining": dr, "version": VERSION})
            elif pth == "/v1/models":
                try:
                    with urllib.request.urlopen(SERVE + "/v1/models", timeout=5) as r:
                        j = json.loads(r.read().decode("utf-8", "replace"))
                    data = j.get("data") or []
                    base = dict(data[0]) if data and isinstance(data[0], dict) else {}
                    base["id"] = "auto"
                    base["object"] = "model"
                    self._send(200, {"object": "list", "data": [base]})
                except Exception as e:
                    self._error(502, f"serve unavailable: {e.__class__.__name__}")
            elif pth == "/api/orchestrator":
                self._send(200, orchestrator_snapshot())
            elif pth == "/api/queue":
                self._send(200, queue_snapshot())
            elif pth == "/api/logs":
                try:
                    q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                    n = min(max(int(q.get("n", ["120"])[0]), 1), 2000)
                except ValueError:
                    n = 120
                self._send(200, {"lines": LOG.tail(n)})
            elif pth == "/wf":
                self._send(200, {"workflows": WF.list()})
            elif pth.startswith("/wf/status/"):
                self._wf_status(urllib.parse.urlsplit(self.path).path.rsplit("/", 1)[-1])
            elif pth.startswith("/wf/batch/status/"):
                self._wf_batch_status(pth.rsplit("/", 1)[-1])
            elif pth == "/":
                self._send(200, WF_ROOT_DOCS)
            elif pth.startswith("/wf/"):
                self._wf_one(pth[len("/wf/"):])
            elif pth in ("/v1/status", "/relay/stats"):
                self._send(200, self._status_local())
            elif pth == "/v1/models":
                self._forward_to(SERVE, None, timeout=30)
            elif pth == "/v1/tools":
                self._send(200, wf_tools())
            elif pth.startswith("/comfy/"):
                self.path = self.path[len("/comfy"):] or "/"
                self._forward_to(COMFY, None, timeout=120)
            else:
                self._forward_to(SERVE, None, timeout=120)
        except OrchError as e:
            self._error(e.status, e.msg)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            LOG.add(f"GET {self.path}: {e!r}", echo=False)
            self._error(502, f"relay-sy: {e!r}", "relay_sy_error")

    def _status_local(self):
        """Donor /v1/status: local state + engine truth (serve is polled
        with a short timeout; the panel/miner judge idleness by one number)."""
        st = serve_status()
        now = time.time()
        with _sched_cv:
            out = {"loaded": ST["engine_loaded"], "agent": ST["agent"],
                   "loading": ST["loading"], "owner": ST["owner"],
                   "comfy_holding": ST["comfy_holding"],
                   "idle": round(now - ST["last_activity"], 1),
                   "hold_left": round(max(0.0, ST.get("hold_until", 0.0) - now), 1),
                   "hold_reason": ST.get("hold_reason", ""),
                   "draining": ST["draining"], "version": VERSION,
                   "kv_stats": KV_STATS,                                     "conversation_cache": serve_conversation_cache(),
                                                        "text_concurrency": TEXT_CONC, "engine_slots": ENGINE_SLOTS, "engine_slots_now": serve_slots(),
                   }
        if st:
            act = st.get("activity") or {}
            out["activity"] = {"requests": act.get("requests"),
                               "in_flight": act.get("in_flight", 0),
                               "last_request_at": act.get("last_request_at")}
            out["last_timings"] = st.get("last_timings")
            out["loaded"] = bool(st.get("loaded"))   # engine truth always wins
            last = ST["last_activity"]
            lra = act.get("last_request_at") or st.get("started")
            if lra:
                last = max(last, float(lra))
            out["quiet_for"] = round(now - last, 1)
        return out

    def do_POST(self):
        try:
            if AUTH and not self._auth_ok():
                self._error(401, "missing X-Relay-Key / Bearer token")
                return
            pth = urllib.parse.urlsplit(self.path).path
            body = self._read_body() if self.command == "POST" else None
            if pth in ("/hold", "/hold/release"):
                self._hold(pth, body)
            elif pth in CHAT_PATHS:
                self._chat(pth, body)
            elif pth == "/v1/images/generations":
                self._error(410, "/v1/images/generations was removed in v0.2.0 — use "
                                 "POST /wf/run via the workflow registry: GET /wf (schemas + sha1), "
                                 "GET /v1/tools (OpenAI tools)")
            elif pth == "/wf/register":
                self._wf_register(body)
            elif pth == "/wf/unregister":
                self._wf_unregister(body)
            elif pth == "/wf/run":
                self._wf_run(body)
            elif pth == "/wf/check":
                self._wf_check(body)
            elif pth == "/wf/run/batch":
                self._wf_run_batch(body)
            elif pth == "/v1/load":
                self._ext_load()
            elif pth == "/v1/unload":
                self._ext_unload()
            elif pth == "/comfy/prompt":
                self._comfy_prompt(body)
            elif pth.startswith("/comfy/"):
                self._comfy_other(pth, body)
            elif pth == "/api/orchestrator":
                self._orch_action(body)
            else:
                self._forward_to(SERVE, body, timeout=120)
        except OrchError as e:
            self._error(e.status, e.msg)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            LOG.add(f"POST {self.path}: {e!r}")
            self._error(502, f"relay-sy: {e!r}", "relay_sy_error")

    do_PUT = do_POST
    do_DELETE = do_GET
    do_HEAD = do_GET

    # --- render-hold (donor compatibility: old agents/scripts) ---

    def _hold(self, pth, body):
        if pth == "/hold":
            try:
                req = json.loads(body or b"{}")
            except ValueError:
                req = {}
            ttl = float(req.get("ttl", 300))
            ST["hold_until"] = time.time() + max(0.0, ttl)
            ST["hold_reason"] = str(req.get("reason", ""))[:80]
        else:
            ST["hold_until"] = 0.0
            ST["hold_reason"] = ""
        self._send(200, {"hold_left": round(max(0.0, ST["hold_until"] - time.time()), 1),
                         "reason": ST["hold_reason"]})

    # --- chat (donor _proxy chat branch) ---

    def _chat(self, pth, body):
        policy, sid, pair = "keep", None, None
        unmarked = True
        lane = chat_peek(body, sid)          # lane by the original text: video does not change it
        body, vinfo = _video_rewrite(body, pth)
        if vinfo:
            LOG.add("video: %s — %d frames, %.1f s%s" %
                    (", ".join(vinfo["names"])[:60], vinfo["frames"], vinfo["secs"],
                     (" | " + vinfo["crop"][:-1] if vinfo.get("crop") else "")),
                    echo=False)
            decision("video", "%d frames (%s)" % (vinfo["frames"], ", ".join(vinfo["names"])[:60]))
        body = _clean_body(body, pair)
        t0 = time.time()
        # donor: chat waits for render-hold <= hold_starve_s (compatibility with old leases)
        t_hold = time.time()
        while ST.get("hold_until", 0.0) > time.time() and (time.time() - t_hold) < num("hold_starve_s", 600):
            time.sleep(2)
            ST["last_activity"] = time.time()
        _kick_real_model()
        owner = None
        tk = acquire("text", why=lane, owner=owner)
        agent = lane
        try:
            with _engine_lock:
                agent = chat_bind(DEFAULT, body, policy, sid, owner, unmarked)
                if unmarked:
                    LOG.add(f"request without policy: {lane or '-'} — keep without a slot", echo=False)
                ensure_agent(agent, f"chat {agent}", policy=policy)
            self._forward_to(SERVE, body)
        finally:
            release(tk, ok=True)
            decision("chat_done", f"{agent}: {time.time() - t0:.1f}s")

    # --- workflow registry (v0.2.0) ---

    def _wf_register(self, body):
        try:
            payload = json.loads(body or b"{}")
        except ValueError:
            raise OrchError(400, "body is not JSON")
        self._send(200, WF.register(payload))

    def _wf_unregister(self, body):
        try:
            req = json.loads(body or b"{}")
        except ValueError:
            raise OrchError(400, "body is not JSON")
        name = str(req.get("name") or "").strip().lower()
        if not name:
            raise OrchError(400, "name field required")
        self._send(200, WF.unregister(name))

    def _wf_run(self, body):
        try:
            req = json.loads(body or b"{}")
        except ValueError:
            raise OrchError(400, "body is not JSON")
        if not isinstance(req, dict) or not str(req.get("name") or "").strip():
            raise OrchError(400, "name field required (workflow name — see GET /wf)")
        name = str(req["name"]).strip().lower()
        wf = WF.get(name)
        if not wf:
            names = [w["name"] for w in WF.list()]
            raise OrchError(404, f"workflow '{name}' is not registered. Available: {names}")
        heavy_override = req.get("heavy_task")
        if heavy_override is not None and not isinstance(heavy_override, bool):
            raise OrchError(400, "heavy_task: bool expected (true — full engine unload, false — resize path)")
        wait_quiet = req.get("wait_quiet")
        if wait_quiet is not None and not isinstance(wait_quiet, bool):
            raise OrchError(400, "wait_quiet: bool expected (true — wait for chat quiet before a heavy unload)")
        tag = f"{int(time.time()) % 100000:05d}{random.randint(0, 9999):04d}"
        given, img_temps = materialize_image_params(wf["params"], req.get("params"), tag)
        try:
            graph = apply_params(wf["workflow"], wf["params"], given)
        except BaseException:
            cleanup_image_files(img_temps)
            raise
        want_b64 = bool(req.get("b64"))
        job = job_new(name, _params_echo(req.get("params"), wf["params"]), wf["outputs"])
        why = f"wf/{name} #{job['job_id']}"
        wf_owner = None

        if req.get("async"):
            # long renders (video): job_id right away, status — GET /wf/status/<job_id>
            threading.Thread(target=run_wf_job, args=(job, graph, want_b64, why, wf_owner, img_temps),
                             kwargs={"heavy_override": heavy_override, "wait_quiet": wait_quiet},
                             daemon=True, name=f"wf-{job['job_id']}").start()
            self._send(202, {"job_id": job["job_id"], "state": "queued",
                             "status_url": f"/wf/status/{job['job_id']}"})
            return
        files, err, timings = run_wf_job(job, graph, want_b64, why, wf_owner, img_temps, heavy_override=heavy_override, wait_quiet=wait_quiet)
        if err:
            self._error(502, err)
            return
        self._send(200, {"job_id": job["job_id"], "name": name, "state": "done",
                         "outputs": files, "timings": timings})

    def _wf_status(self, jid):
        rec = job_get(jid)
        if not rec:
            raise OrchError(404, f"job {jid} not found (TTL {WF_JOBS_TTL:.0f}s, ring 500)")
        out = dict(rec)
        out.pop("declared_outputs", None)   # schema declared in GET /wf
        self._send(200, out)

    def _wf_one(self, name):
        name = urllib.parse.unquote(name).strip().lower()
        rec = WF.get(name)
        if not rec:
            names = [w["name"] for w in WF.list()]
            raise OrchError(404, f"workflow '{name}' is not registered. Available: {names}")
        self._send(200, rec)

    def _wf_check(self, body):
        try:
            req = json.loads(body or b"{}")
        except ValueError:
            raise OrchError(400, "body is not JSON")
        if not isinstance(req, dict) or not str(req.get("name") or "").strip():
            raise OrchError(400, "name field required (workflow name — see GET /wf)")
        name = str(req["name"]).strip().lower()
        wf = WF.get(name)
        if not wf:
            names = [w["name"] for w in WF.list()]
            raise OrchError(404, f"workflow '{name}' is not registered. Available: {names}")
        tag = f"check{int(time.time()) % 100000:05d}{random.randint(0, 9999):04d}"
        given, img_temps = materialize_image_params(wf["params"], req.get("params"), tag)
        try:
            graph = apply_params(wf["workflow"], wf["params"], given)
            result = validate_graph_comfy(graph)
        finally:
            cleanup_image_files(img_temps)
        self._send(200, {"ok": bool(result.get("ok")), "node_errors": result.get("node_errors") or {},
                         "error": result.get("error"), "sha1": wf["sha1"],
                         "graph_sha1": wf_canon_hash(graph), "name": name})

    def _wf_run_batch(self, body):
        try:
            req = json.loads(body or b"{}")
        except ValueError:
            raise OrchError(400, "body is not JSON")
        if not isinstance(req, dict) or not str(req.get("name") or "").strip():
            raise OrchError(400, "name field required (workflow name — see GET /wf)")
        name = str(req["name"]).strip().lower()
        wf = WF.get(name)
        if not wf:
            names = [w["name"] for w in WF.list()]
            raise OrchError(404, f"workflow '{name}' is not registered. Available: {names}")
        items = req.get("items")
        if not isinstance(items, list) or not items or len(items) > 100:
            raise OrchError(400, "items: non-empty array of {params: {...}} (max 100)")
        params_list = []
        for it in items:
            if not isinstance(it, dict):
                raise OrchError(400, "items[]: element must be an object {params: {...}}")
            prm = it.get("params") or {}
            if not isinstance(prm, dict):
                raise OrchError(400, "items[].params: must be an object")
            params_list.append(prm)
        heavy_override = req.get("heavy_task")
        if heavy_override is not None and not isinstance(heavy_override, bool):
            raise OrchError(400, "heavy_task: bool expected")
        stop_after = req.get("stop_after")
        if stop_after is not None:
            if isinstance(stop_after, bool) or not isinstance(stop_after, int) \
                    or not (0 <= stop_after < len(params_list)):
                raise OrchError(400, "stop_after: int index within items (0-based, that item still runs)")
        wait_quiet = req.get("wait_quiet")
        if wait_quiet is not None and not isinstance(wait_quiet, bool):
            raise OrchError(400, "wait_quiet: bool expected")
        want_b64 = bool(req.get("b64"))
        bid = batch_new(name, len(params_list))
        threading.Thread(target=run_wf_batch,
                         args=(bid, name, wf, params_list, want_b64, heavy_override, stop_after, wait_quiet),
                         daemon=True, name=f"wf-batch-{bid}").start()
        self._send(202, {"batch_id": bid, "state": "queued", "total": len(params_list),
                         "status_url": f"/wf/batch/status/{bid}"})

    def _wf_batch_status(self, bid):
        rec = batch_get(bid)
        if not rec:
            raise OrchError(404, f"batch {bid} not found")
        self._send(200, dict(rec))

    # --- external /v1/load|/v1/unload (donor: state is mirrored) ---

    def _ext_load(self):
        tk = acquire("text", why="external POST /v1/load")
        try:
            decision("external_load", "engine loaded by an external request")
            self._send(200, {"loaded": True})
        finally:
            release(tk, ok=True)

    def _ext_unload(self):
        """Donor: external unload saves the active lane KV — only if the engine holds the model."""
        if not _engine_lock.acquire(blocking=False):
            self._error(409, "chat/render in flight — unload rejected")
            return
        try:
            st = serve_status()
            if st is not None and not st.get("loaded"):
                LOG.add("unload: engine already unloaded — KV save skipped (file on disk intact)")
                self._send(200, {"loaded": False})
                return
            agent = ST["agent"]
            code, rbody = http_call("POST", f"{SERVE}/v1/unload", {}, timeout=UNLOAD_WAIT_S)
            if code == 200:
                ST["engine_loaded"] = False
                ST["agent"] = None
                ST["owner"] = None
                kv_ev("unload", agent, note="external POST /v1/unload")
                decision("external_unload", f"engine unloaded (lane {agent})")
                self._send(200, {"loaded": False})
            else:
                self._error(502, f"serve /v1/unload → HTTP {code} {rbody[:120]!r}")
        finally:
            _engine_lock.release()

    # --- transparent comfy (requirement 2: the rest of the comfy API under /comfy/...) ---

    def _comfy_prompt(self, body):
        """Transparent passthrough of /comfy/prompt, but under the scheduler: the image ticket
        is held while the render runs (watcher), the client gets the response right away, like comfy."""
        tk = acquire("image", why="external /comfy/prompt")
        try:
            st, raw = http_call("POST", f"{COMFY}/prompt", body,
                                timeout=120, ctype=self.headers.get("Content-Type",
                                                                    "application/json"))
            self._send(st if st else 502, raw if raw else b"{}")
            pid = None
            try:
                pid = json.loads(raw.decode("utf-8", "replace")).get("prompt_id")
            except Exception:
                pass
            if st == 200 and pid:
                decision("external_render", f"prompt {pid} accepted (transparent /comfy/prompt)")
                notify("external_render", prompt_id=pid)
                threading.Thread(target=watch_external_prompt, args=(pid, tk, "external /comfy/prompt"),
                                 daemon=True, name=f"watch-{pid[:8]}").start()
                tk = None          # release is done by the watcher
            else:
                release(tk, ok=False)
                async_restore_engine("external /comfy/prompt was not accepted by comfy")
                tk = None
        finally:
            if tk is not None:
                release(tk, ok=False)

    def _comfy_other(self, pth, body):
        """Transparent passthrough of other comfy methods (/free, /interrupt, /upload...)."""
        self.path = self.path[len("/comfy"):] or "/"
        ctype = self.headers.get("Content-Type")
        self._forward_to(COMFY, body, timeout=120, ctype=ctype)
        if pth == "/comfy/free":
            ST["comfy_holding"] = False
            LOG.add("comfy /free: comfy_holding cleared (external weight reset)")

    # --- queue control: primary agent (priority) ---

    def _orch_action(self, body):
        try:
            req = json.loads(body or b"{}")
        except ValueError:
            req = {}
        action = str(req.get("action") or "")
        if action == "primary":
            out = set_primary_agent(req.get("agent"), req.get("mode"))
            self._send(200, out)
        elif action == "comfy_start":
            comfy_start_via_supervisor("manual /api/orchestrator comfy_start")
            self._send(200, {"ok": True, "action": action})
        elif action == "comfy_stop":
            ok = comfy_stop_via_supervisor("manual /api/orchestrator comfy_stop")
            self._send(200 if ok else 409, {"ok": ok, "action": action})
        else:
            self._error(400, "action: comfy_start | comfy_stop | primary")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)):
            LOG.add(f"client {client_address[0]}:{client_address[1]} aborted the connection", echo=False)
            return
        LOG.add(f"handler error: {exc!r}", echo=False)


def main():
    # death tracebacks — to file and stdout (donor v0.3.12: switch sees the cause)
    try:
        import faulthandler
        _err = open(os.path.join(HERE, "relay-sy.err"), "a", encoding="utf-8",
                    errors="replace", buffering=1)
        sys.stderr = _err
        faulthandler.enable(file=_err)
    except Exception:
        pass

    try:
        with open(PID_PATH, "w", encoding="utf-8") as f:
            f.write(str(os.getpid()))
    except OSError:
        pass

    threading.Thread(target=idle_thread, daemon=True, name="idle").start()
    threading.Thread(target=reconcile_thread, daemon=True, name="reconcile").start()
    install_signals()

    addr = (CFG.get("listen_host", "127.0.0.1"), int(CFG.get("listen_port", 8080)))
    t0 = time.time()
    while True:                     # donor: the old process socket may not die right away
        try:
            srv = Server(addr, Handler)
            break
        except OSError as e:
            if time.time() - t0 > 120:
                raise
            LOG.add(f"bind {addr} did not come up ({e!r}) — retry in 3s")
            time.sleep(3)

    LOG.add(f"relay-sy listening on {addr[0]}:{addr[1]} -> serve {SERVE}, comfy {COMFY}, "
            f"supervisor {SUPERV} (comfy={COMFY_COMP}); KV slots: {SLOT_DIR or 'n/a'}; "
            f"VRAM need {VRAM_NEED} MiB; text_concurrency {TEXT_CONC}")
    decision("boot", f"v{VERSION.split('/')[-1]}")
    try:
        srv.serve_forever()
    except BaseException as e:
        LOG.add(f"serve_forever died: {e!r}")
        raise


if __name__ == "__main__":
    main()




