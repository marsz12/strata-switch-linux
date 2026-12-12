#!/usr/bin/env python3
# switch-linux v0.3.0 — stack supervisor (strata / relay-sy / comfy) on Linux.
# Manages components as child processes, restarts crashed ones
# (auto_restart within max_restarts/restart_window_s), serves state,
# logs and memory metrics over HTTP :8081. Standard library only.
#
# Areas of responsibility:
#   - GPU arbitration and engine admission: relay-sy (slot semaphore + heavy_task/shrink).
#   - KV is held by the Strata engine (conversation-cache RAM + SSD spill + exit-flush on QUIT);
#     no file slots/lanes.
#   - Presets: ready run-configs from the Strata launcher (no tuning, no args edits).
#     Switch passes its launch options via cfg user_args (rules in switch.json:
#     strata_launch_args / strata_launch_args_by_preset, cache and spill from rules);
#     engine binary — rules.strata_engine_binary (q4 family only).
#     Preset registry is the single source: ~/.config/strata/launch-presets/*.json.
#   - Memory: passive dashboard monitor (RAM/VRAM sampling, no actions);
#     children get oom_score_adj, the supervisor a negative one (if permitted).
#
# Component keys in switch.json: cmd, cwd, env, boot, auto_restart,
#   max_restarts, restart_window_s, backoff_s, oom_score_adj, kill_priority.
# Endpoints: GET /api/status, /api/mem, /api/logs?comp=, /api/strata/presets;
#   POST /api/start|stop|restart?id=, /api/strata/model (apply preset),
#   /api/reload, /api/orch (proxy to relay), /api/boot.


import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.request
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

# dash-patch 30.11: parsing external log lines for /api/logs
# ("2026-11-30 23:22:13 [sched] ..." or "23:22:13 ...")
_JRN_RE = re.compile(r"^(?:\d{4}-\d{2}-\d{2} )?(\d{2}:\d{2}:\d{2})\s+(.*)$")

def _log_comp(line):
    """Component group for a log line: relay | strata | comfy | mem | switch."""
    rest = line[1:] if line.startswith("[") else line
    p = rest.find("]")
    rest = rest[p + 1:].strip() if p >= 0 else rest
    tag = ""
    if rest.startswith("["):
        q = rest.find("]")
        tag = rest[1:q] if q > 0 else ""
    if tag == "mem":
        return "mem"
    if tag.startswith("relay"):
        return "relay"
    if tag in ("strata", "comfy"):
        return tag
    return "switch"

# ---------------------------------------------------------------------------
# Constants and paths
# ---------------------------------------------------------------------------

V = "0.3.0"                                   # supervisor version
HERE = os.path.dirname(os.path.abspath(__file__))  # directory containing this file
CFG_PATH = os.path.join(HERE, "switch.json")        # main config
LOG_PATH = os.path.join(HERE, "switch.log")         # log file

PIDFILE_PATH = os.path.join(HERE, "switch.pid")     # supervisor's own PID

def _expand_path(v):
    """Expand ~ in a config path (switch.json stores ~/..., not /home/<user>/...)."""
    return os.path.expanduser(str(v)) if isinstance(v, str) else v

def _expand_cmdline(items):
    return [_expand_path(x) for x in (items or [])]

def _expand_envval(v):
    """PATH list via ':' (LD_LIBRARY_PATH): expand ~ in each segment."""
    if not isinstance(v, str):
        return v
    return ":".join(os.path.expanduser(seg) for seg in v.split(":"))

def _home_rel(p):
    """Absolute path under the home directory -> ~/... for writing to switch.json."""
    if not isinstance(p, str):
        return p
    home = os.path.expanduser("~")
    if p == home:
        return "~"
    if p.startswith(home + "/"):
        return "~" + p[len(home):]
    return p

DEFAULTS = {
    "web": {"host": "0.0.0.0", "port": 8081},       # built-in web server settings
    "components": [],                                 # component list (filled from config)
    "rules": {                                        # global behaviour rules
        "auto_restart": True,                         # restart crashed components
        "max_restarts": 3,                            # max restarts within restart_window_s
        "restart_window_s": 300,                      # restart window (seconds)
        "backoff_s": 10,                              # pause before a restart attempt (seconds)
        "stack_up_boot": True,                        # bring the stack up at supervisor start
    },
    "mem": {                                          # passive memory monitor (dashboard)
        "enabled": True,                              # whether the monitor is enabled
        "interval_s": 5,                              # memory poll interval (seconds)
        "ram_soft_avail_mb": 12288,                   # highlight: free RAM below, MiB
        "ram_hard_avail_mb": 4096,                    # hard highlight: free RAM below, MiB
        "vram_soft_pct": 85,                          # highlight: VRAM used above, %
        "vram_hard_pct": 95,                          # hard highlight: VRAM used above, %
        "oom_score_adj": 300,                         # oom_score_adj for component children
        "supervisor_oom_score_adj": -500,             # try to protect the supervisor itself
        "hold_vram_mb": 2500,                         # threshold "component holds models in VRAM"
        "hold_rss_mb": 6000,                          # threshold "component holds models in RAM"
    },
}

# ---------------------------------------------------------------------------
# Log (in-memory ring buffer + file with size rotation)
# ---------------------------------------------------------------------------

class Log:
    """Simple log: keeps the last N lines in memory and writes them to a file."""

    def __init__(self, path, maxlen=6000, max_bytes=64 * 1024 * 1024):
        self.path = path                            # log file path
        self.maxlen = maxlen                        # max lines in memory
        self.max_bytes = max_bytes                  # file size for rotation (64 MiB)
        self.lines = []                             # in-memory log lines
        self.lock = threading.Lock()                # guard against concurrent writes from threads
        self._writes = 0                            # write counter (for periodic rotation)

    def add(self, tag, msg, to_file=True):
        """Add a line to the log: tag, message, time. Also prints to stdout.

        to_file=False — the line stays in memory (visible in the dashboard) and in
        stdout, but does not reach the shared log file: this avoids duplicating serve output
        in switch.log, because serve writes it to its own <preset>.engine.log.
        """
        line = f"[{time.strftime('%H:%M:%S')}] [{tag}] {msg}"
        with self.lock:
            self.lines.append(line)
            if len(self.lines) > self.maxlen:
                self.lines = self.lines[-self.maxlen:]
            self._writes += 1
            if self._writes % 1000 == 0:
                # Periodic file-size check: 1000 lines ~= 50-100 KiB
                try:
                    if os.path.getsize(self.path) > self.max_bytes:
                        os.replace(self.path, self.path + ".1")
                        self._writes = 0
                except OSError:
                    pass
        try:
            print(line, flush=True)
        except Exception:
            pass
        if not to_file:
            return
        try:
            with open(self.path, "a", encoding="utf-8") as f:
                f.write(line + "\n")
        except OSError:
            pass

    def get(self, n=500):
        """Return the last n log lines."""
        with self.lock:
            return list(self.lines[-n:])


LOG = Log(LOG_PATH)                               # singleton log instance (created at import)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def load_cfg():
    """Load switch.json. If missing, create it from DEFAULTS."""
    if not os.path.isfile(CFG_PATH):
        save_cfg(DEFAULTS)
        LOG.add("switch", f"created default config: {CFG_PATH}")
    try:
        with open(CFG_PATH, encoding="utf-8") as f:
            return json.load(f)
    except ValueError as e:
        LOG.add("switch", f"config is corrupted ({e}); using default values")
        return dict(DEFAULTS)


def save_cfg(cfg):
    """Atomically save the config to switch.json (via .tmp + replace)."""
    tmp = CFG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
        f.write("\n")
    os.replace(tmp, CFG_PATH)


def _mem_cfg(key, default):
    """Get a key from the mem config section (live read — can change on the fly)."""
    try:
        return CFG.get("mem", {}).get(key, default)
    except Exception:
        return default


CFG = load_cfg()                                  # current config (global)

# ---------------------------------------------------------------------------
# System memory metrics
# ---------------------------------------------------------------------------

def read_meminfo():
    """(total_mb, available_mb) from /proc/meminfo. MemAvailable accounts for caches."""
    vals = {}
    try:
        with open("/proc/meminfo", encoding="ascii", errors="replace") as f:
            for line in f:
                k, _, rest = line.partition(":")
                try:
                    vals[k.strip()] = int(rest.strip().split()[0])  # values in KiB
                except (ValueError, IndexError):
                    pass
    except OSError:
        pass
    total = vals.get("MemTotal", 0) // 1024
    avail = vals.get("MemAvailable", vals.get("MemFree", 0)) // 1024
    return total, avail


def _rss_mb(pid):
    """Process memory in MiB: PSS from /proc/<pid>/smaps_rollup (shared pages
    are split proportionally — per-process sums match total RAM).
    Fallback — resident from statm (field [1], not [0]!). 0 if unavailable."""
    try:
        with open(f"/proc/{pid}/smaps_rollup") as f:
            for line in f:
                if line.startswith("Pss:"):
                    return int(line.split()[1]) // 1024
    except Exception:
        pass
    try:
        with open(f"/proc/{pid}/statm") as f:
            pages = int(f.read().split()[1])
        return pages * os.sysconf("SC_PAGE_SIZE") // (1024 * 1024)
    except Exception:
        return 0

# ---------------------------------------------------------------------------
# Component (one managed process)
# ---------------------------------------------------------------------------

class Comp:
    """One stack component: launch command, state, process, statistics."""

    def __init__(self, spec):
        # runtime fields (config-independent)
        self.proc = None                           # subprocess.Popen object (if started)
        self.pid = None                            # process PID
        self.state = "stopped"                     # stopped/running/cooldown/crash/oom_paused
        self.started = 0.0                         # start time (monotonic)
        self.exit_code = None                      # process exit code
        self.restarts = []                         # recent restart times (monotonic)
        self.next_try = 0.0                        # next attempt time (for cooldown)
        self.lock = threading.RLock()              # guard against HTTP/loop/monitor races
        self.configure(spec)                       # parse the spec from config

    def configure(self, spec):
        """(Re)read the spec from config without touching runtime fields.
        Used both at creation and at /api/reload — in v0.1.0 reload updated
        __dict__ with raw keys and broke env (os.environ lost) and field types."""
        self.id = spec.get("id")
        self.name = spec.get("name", self.id)
        self.cmd = _expand_cmdline(spec.get("cmd") or [])  # argument list (~ expanded)
        _cwd = _expand_path(spec.get("cwd") or HERE)
        self.cwd = _cwd if os.path.isabs(_cwd) else os.path.join(HERE, _cwd)
        self.env = dict(os.environ, **{k: _expand_envval(v) for k, v in (spec.get("env") or {}).items()})
        rules = CFG.get("rules", {})
        self.auto_restart = bool(spec.get("auto_restart", rules.get("auto_restart", True)))
        self.max_restarts = int(spec.get("max_restarts", rules.get("max_restarts", 3)))
        self.restart_window_s = int(spec.get("restart_window_s", rules.get("restart_window_s", 300)))
        self.backoff_s = int(spec.get("backoff_s", rules.get("backoff_s", 10)))
        self.boot = bool(spec.get("boot", False))  # start at supervisor launch
        self.order = int(spec.get("order", 0))     # start/stop order (smaller = earlier)
        # --- OOM protection keys ---
        self.free_url = (spec.get("free_url") or "").strip()   # model-unload endpoint
        self.free_method = (spec.get("free_method") or "POST").upper()
        self.free_payload = spec.get("free_payload")           # JSON request body
        try:
            self.free_timeout_s = float(spec.get("free_timeout_s", 10))
        except (TypeError, ValueError):
            self.free_timeout_s = 10.0
        self.kill_priority = int(spec.get("kill_priority", 100))  # smaller = first OOM victim
        # Whether to mirror component output to the shared switch.log. serve has its own
        # per-preset log (<preset>.engine.log) — duplicating its output there
        # is pointless (double logs). Leave as is for other components.
        self.mirror_to_file = bool(spec.get("mirror_to_file", self.id != "strata"))
        try:
            self.oom_score_adj = int(spec.get("oom_score_adj", _mem_cfg("oom_score_adj", 300)))
        except (TypeError, ValueError):
            self.oom_score_adj = 300

    def start(self, why="manual"):
        """Start the component process. Return True if started, False if not."""
        with self.lock:
            if not self.cmd:
                LOG.add(self.id, "empty command (cmd) — cannot start")
                self.state = "crash"
                return False
            if self.proc and self.proc.poll() is None:
                LOG.add(self.id, f"already running (pid {self.pid}) — {why}")
                return False
            try:
                self.proc = subprocess.Popen(
                    self.cmd,
                    cwd=self.cwd,
                    env=self.env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    errors="replace",          # do not lose output on broken UTF-8
                    bufsize=1,
                    start_new_session=True,    # own session/group: killpg the whole tree later
                )
            except OSError as e:
                LOG.add(self.id, f"start error: {e}")
                self.state = "crash"
                return False

            self.pid = self.proc.pid
            self.state = "running"
            self.started = time.monotonic()
            self.exit_code = None
            LOG.add(self.id, f"started pid {self.pid} ({why})")

            # Tell the kernel whom to kill first in a real OOM: the component,
            # not the supervisor. Raising oom_score_adj is allowed without root.
            try:
                with open(f"/proc/{self.pid}/oom_score_adj", "w") as f:
                    f.write(str(self.oom_score_adj))
            except Exception:
                pass  # non-Linux or file unavailable — not critical

            # Reader thread for stdout, so the process does not block on a full buffer
            threading.Thread(target=self._reader, daemon=True, name=f"{self.id}-reader").start()
            return True

    def _reader(self):
        """Read process stdout and write to the log until the process exits."""
        try:
            for line in self.proc.stdout:
                LOG.add(self.id, line.rstrip("\n"), to_file=self.mirror_to_file)
        except Exception:
            pass

    def stop(self, why="manual", timeout=8):
        """Stop the WHOLE process tree: SIGTERM to the group, then SIGKILL."""
        with self.lock:
            proc = self.proc
            if proc and proc.poll() is None:
                pid = self.pid
                LOG.add(self.id, f"stopping pid {pid} ({why})")
                # start_new_session=True -> pgid == pid, killpg hits the whole tree
                try:
                    os.killpg(os.getpgid(pid), signal.SIGTERM)
                except (ProcessLookupError, PermissionError, OSError):
                    try:
                        proc.terminate()
                    except Exception:
                        pass
                try:
                    proc.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(os.getpgid(pid), signal.SIGKILL)
                    except Exception:
                        try:
                            proc.kill()
                        except Exception:
                            pass
                    try:
                        proc.wait(timeout=5)   # reap the zombie (missing in v0.1.0)
                    except Exception:
                        pass
                LOG.add(self.id, f"stopped ({why})")
            self.proc = None
            self.pid = None
            self.state = "stopped"
            self.next_try = 0.0
            return True

    def restart(self):
        """Restart: stop, pause, start."""
        self.stop("restart")
        time.sleep(1.0)
        return self.start("restart")

    def set_auto_restart(self, enable: bool):
        """Enable or disable component auto-restart at runtime."""
        with self.lock:
            self.auto_restart = bool(enable)
        LOG.add(self.id, f"auto-restart {'on' if self.auto_restart else 'off'}")
        return self.auto_restart

    def poll(self):
        """Check whether the process is alive. Called from the supervisor loop."""
        with self.lock:
            if self.proc:
                code = self.proc.poll()
                if code is not None:
                    self.exit_code = code
                    self.proc = None
                    self.pid = None
                    was_running = self.state == "running"
                    self.state = "stopped"
                    if was_running:
                        if code == -9:
                            LOG.add(self.id, "process killed by SIGKILL — likely kernel OOM-killer")
                        LOG.add(self.id, f"process exited with code {code}")
                        if self.auto_restart:
                            now = time.monotonic()
                            self.restarts.append(now)
                            # Drop restarts older than the window
                            self.restarts = [t for t in self.restarts if now - t < self.restart_window_s]
                            if len(self.restarts) > self.max_restarts:
                                self.state = "crash"
                                LOG.add(self.id, f"crash-loop (>{self.max_restarts} restarts), stopped")
                            else:
                                self.state = "cooldown"
                                self.next_try = now + self.backoff_s
                return

            # Auto-restart after cooldown (only if auto-restart is still enabled)
            if self.state == "cooldown" and self.auto_restart and time.monotonic() >= self.next_try:
                self.start("auto-restart")

    def status(self):
        """Return a state dict for the HTTP API (including memory usage)."""
        with self.lock:
            d = {
                "id": self.id,
                "name": self.name,
                "state": self.state,
                "pid": self.pid if self.state == "running" else None,
                "exit_code": self.exit_code,
                "uptime": int(time.monotonic() - self.started) if self.state == "running" and self.pid else 0,
                "boot": self.boot,
                "order": self.order,
                "auto_restart": self.auto_restart,
                "free_configured": bool(self.free_url),
                "kill_priority": self.kill_priority,
            }
        if GUARD is not None and GUARD.last:
            st = GUARD.last.get("components", {}).get(self.id)
            if st:
                d["mem"] = {"rss_mb": st["rss_mb"], "vram_mb": st["vram_mb"],
                            "procs": st["procs"], "holds": st["holds"]}
        return d

# ---------------------------------------------------------------------------
# Supervisor (manages all components)
# ---------------------------------------------------------------------------

class Supervisor:
    """Central manager: loads components from config, poll loop, stack up/down."""

    def __init__(self):
        self.comps = {}                 # id -> Comp
        self.reload_comps()

    def reload_comps(self):
        """Re-read components from CFG (live processes untouched).
        In v0.1.0 components removed from config kept running as orphans."""
        seen = set()
        new_comps = {}
        for spec in CFG.get("components", []):
            cid = spec.get("id")
            if not cid or not spec.get("cmd"):
                LOG.add("switch", f"skipping invalid component in config: {spec!r}")
                continue
            seen.add(cid)
            if cid in self.comps:
                # Update the spec, keeping the Comp object (and its process) alive
                self.comps[cid].configure(spec)
                new_comps[cid] = self.comps[cid]
            else:
                new_comps[cid] = Comp(spec)
        for cid, c in self.comps.items():
            if cid not in seen and c.proc and c.proc.poll() is None:
                c.stop("component removed from config")
        self.comps = new_comps

    def order(self, desc=False):
        """Return components sorted by the order field."""
        return sorted(self.comps.values(), key=lambda c: c.order, reverse=desc)

    def stack_up(self):
        """Start all boot=True components in order (smaller order first)."""
        LOG.add("switch", "bringing the stack up: " + " -> ".join(c.id for c in self.order()))
        for c in self.order():
            if c.boot and c.state in ("stopped", "crash", "cooldown", "oom_paused"):
                c.start("stack")
                time.sleep(1)

    def stack_down(self):
        """Stop all components in reverse order."""
        LOG.add("switch", "stopping the stack")
        for c in self.order(desc=True):
            c.stop("stack down")
            time.sleep(0.5)

    def loop(self):
        """Main loop: poll components, restarts, 2-second pause."""
        LOG.add("switch", "supervisor loop started")
        while True:
            try:
                for c in self.order():
                    c.poll()
            except Exception as e:
                LOG.add("switch", f"loop error: {e!r}")
            time.sleep(2)

    def status(self):
        """General status for the HTTP API."""
        return {
            "version": V,
            "memory": GUARD.snapshot() if GUARD else None,
            "components": [c.status() for c in self.order()],
        }


S = Supervisor()                                # singleton supervisor instance

# ---------------------------------------------------------------------------
# MemGuard — RAM/VRAM monitor
# ---------------------------------------------------------------------------

class MemGuard:
    """Passive memory monitor for the dashboard: samples RAM/VRAM/GPU and component
    RSS/VRAM. No actions: GPU arbitration is done by relay (heavy_task/shrink
    handover), memory shortage is handled by the engine and the kernel (oom_score_adj)."""

    def __init__(self):
        self.last = None                            # last _poll_once() snapshot
        self._nvidia = shutil.which("nvidia-smi")   # None = no GPU
        self._nvidia_fail_until = 0.0               # temporary VRAM poll failure
        self._nvidia_logged = False                 # log "nvidia-smi not found" only once
        self._cpu_prev = None                       # previous /proc/stat snapshot (for CPU %)

    def _cfg(self, key, default):
        return _mem_cfg(key, default)

    def _num(self, key, default):
        """Numeric value from the mem config section, guarded against a broken config."""
        try:
            return float(self._cfg(key, default))
        except (TypeError, ValueError):
            return float(default)

    # --- measurements ---

    def _gpu(self):
        """(vram_dict | None, [(pid, mb), ...], gpu_dict | None) via nvidia-smi.
        No GPU -> (None, [], None). gpu_dict: util_pct, temp_c (dash-patch 30.11)."""
        if not self._nvidia:
            if not self._nvidia_logged:
                LOG.add("mem", "nvidia-smi not found — VRAM is not tracked (RAM only)")
                self._nvidia_logged = True
            return None, [], None
        now = time.monotonic()
        if now < self._nvidia_fail_until:
            return None, [], None
        try:
            r = subprocess.run(
                [self._nvidia, "--query-gpu=memory.total,memory.used,utilization.gpu,temperature.gpu",
                 "--format=csv,noheader,nounits"],
                capture_output=True, text=True, timeout=15)
            a = subprocess.run(
                [self._nvidia, "--query-compute-apps=pid,used_memory",
                 "--format=csv,noheader,nounits"],
                capture_output=True, text=True, timeout=15)
        except Exception as e:
            # Transient failure (driver busy etc.): skip VRAM for a minute
            self._nvidia_fail_until = now + 60
            LOG.add("mem", f"nvidia-smi unavailable ({e.__class__.__name__}) — 60s pause")
            return None, [], None
        total = used = 0
        util = temp = None
        ok = False
        for line in (r.stdout or "").strip().splitlines():
            parts = [p.strip() for p in line.split(",")]
            if len(parts) >= 2:
                try:
                    t, u = int(parts[0]), int(parts[1])
                except ValueError:
                    continue  # "[N/A]" and such
                total += t
                used += u
                ok = True
                try:
                    pu = float(parts[2])
                    util = pu if util is None else max(util, pu)
                except (IndexError, ValueError):
                    pass
                try:
                    pt = float(parts[3])  # driver 620 returns fractional degrees C
                    temp = pt if temp is None else max(temp, pt)
                except (IndexError, ValueError):
                    pass
        apps = []
        for line in (a.stdout or "").strip().splitlines():
            parts = [p.strip() for p in line.split(",")]
            if len(parts) >= 2:
                try:
                    apps.append((int(parts[0]), int(parts[1])))
                except ValueError:
                    continue
        if not ok:
            return None, [], None
        pct = round(used / total * 100, 1) if total else None
        gpu = {"util_pct": util, "temp_c": temp}
        return {"total_mb": total, "used_mb": used, "used_pct": pct}, apps, gpu

    def _cpu(self):
        """Total CPU usage % (delta of /proc/stat; dash-patch 30.11 for the dashboard)."""
        try:
            with open("/proc/stat") as f:
                cols = [int(x) for x in f.readline().split()[1:]]
        except (OSError, ValueError):
            return None
        prev, self._cpu_prev = self._cpu_prev, cols
        if not prev or len(prev) != len(cols) or len(cols) < 4:
            return None
        dtotal = sum(cols) - sum(prev)
        if dtotal <= 0:
            return None
        idle = cols[3] - prev[3] + ((cols[4] - prev[4]) if len(cols) > 4 else 0)
        return round(100.0 * (1 - idle / dtotal), 1)

    def _trees(self):
        """{comp_id: set(pids of the tree)} — component + all descendants via /proc."""
        ppid = {}
        try:
            names = os.listdir("/proc")
        except OSError:
            names = []
        for name in names:
            if not name.isdigit():
                continue
            try:
                with open(f"/proc/{name}/stat", "rb") as f:
                    data = f.read().decode("utf-8", "replace")
                rp = data.rfind(")")          # comm may contain parentheses and spaces
                fields = data[rp + 1:].split()
                ppid[int(name)] = int(fields[1])
            except Exception:
                pass
        children = defaultdict(list)
        for p, pp in ppid.items():
            children[pp].append(p)
        out = {}
        for c in S.comps.values():
            if c.pid:
                res = set()
                stack = [c.pid]
                while stack:
                    p = stack.pop()
                    if p in res:
                        continue
                    res.add(p)
                    stack.extend(children.get(p, []))
                out[c.id] = res
        return out

    def _poll_once(self):
        """One sample: RAM, VRAM, per-component, alarm level. Pure function."""
        total_mb, avail_mb = read_meminfo()
        ram_used_pct = round((total_mb - avail_mb) / total_mb * 100, 1) if total_mb else None
        vram, apps, gpu = self._gpu()
        trees = self._trees()
        hold_rss = self._num("hold_rss_mb", 6000)
        hold_vram = self._num("hold_vram_mb", 2500)

        comps = {}
        for cid, pids in trees.items():
            rss_mb = sum(_rss_mb(p) for p in pids)
            vram_mb = 0
            if vram:
                vram_mb = sum(mb for pid, mb in apps if pid in pids)
            holds = rss_mb >= hold_rss or (vram is not None and vram_mb >= hold_vram)
            comps[cid] = {"rss_mb": rss_mb, "vram_mb": vram_mb,
                          "procs": len(pids), "holds": bool(holds)}

        hard_causes = []
        soft_causes = []
        if avail_mb < self._num("ram_hard_avail_mb", 4096):
            hard_causes.append("ram")
        elif avail_mb < self._num("ram_soft_avail_mb", 12288):
            soft_causes.append("ram")
        if vram and vram.get("used_pct") is not None:
            if vram["used_pct"] >= self._num("vram_hard_pct", 95):
                hard_causes.append("vram")
            elif vram["used_pct"] >= self._num("vram_soft_pct", 85):
                soft_causes.append("vram")
        level = "hard" if hard_causes else ("soft" if soft_causes else "ok")

        holders = [
            f"{cid}: rss {st['rss_mb']}MB" + (f", vram {st['vram_mb']}MB" if vram else "")
            for cid, st in comps.items() if st["holds"]
        ]
        return {
            "ts": time.strftime("%H:%M:%S"),
            "level": level,
            "hard_causes": hard_causes,
            "soft_causes": soft_causes,
            "summary": f"RAM free {avail_mb}/{total_mb}MB"
                       + (f", VRAM {vram['used_pct']}%" if vram and vram.get("used_pct") is not None else ""),
            "ram": {"total_mb": total_mb, "available_mb": avail_mb, "used_pct": ram_used_pct},
            "vram": vram,
            "gpu": gpu,
            "cpu_pct": self._cpu(),
            "components": comps,
            "holder_ids": [cid for cid, st in comps.items() if st["holds"]],
            "holders": holders,
            "dual_hold": len(holders) >= 2,
            "dual_detail": "; ".join(holders),
        }

    def loop(self):
        LOG.add("mem", "passive memory monitor started (interval %ss)" % self._num("interval_s", 5))
        while True:
            try:
                if bool(self._cfg("enabled", True)):
                    self.last = self._poll_once()
                else:
                    self.last = None
            except Exception as e:
                LOG.add("mem", f"monitor error: {e!r}")
            time.sleep(max(2.0, self._num("interval_s", 5)))

    def snapshot(self):
        """Snapshot of the passive monitor for the HTTP API (dashboard)."""
        return {
            "enabled": bool(self._cfg("enabled", True)),
            "interval_s": self._num("interval_s", 5),
            "passive": True,
            "dual_hold": bool((self.last or {}).get("dual_hold")),
            "last": self.last,
        }


GUARD = MemGuard()                              # singleton memory-monitor instance

# ---------------------------------------------------------------------------
# HTTP API
# ---------------------------------------------------------------------------

# --- strata: native lifecycle (strata launch --preset) --------------------
# Presets come ready-made from the Strata registry (launch-presets, no tuning). Switch manages the lifecycle:
# stops the engine, applies the native preset and brings serve up as its own
# process (child of the supervisor — no orphan possible).
STRATA_BIN = os.path.expanduser("~/.local/bin/strata")
STRATA_CONTROL_DIR = os.path.expanduser("~/.local/share/strata/components/control")
STRATA_PROFILES_DIR = os.path.expanduser("~/.local/state/strata/launch")
STRATA_OP = {"phase": "", "status": "", "error": "", "at": "", "preset": ""}

def _strata_spec():
    for spec in CFG.get("components", []):
        if spec.get("id") == "strata":
            return spec
    return None

def _strata_cfg_path():
    cmd = (_strata_spec() or {}).get("cmd") or []
    if "--config" in cmd:
        i = cmd.index("--config")
        if i + 1 < len(cmd):
            return os.path.expanduser(str(cmd[i + 1]))
    return ""

def _strata_control_dir():
    """Active version folder of the Strata control component (serve/server.py lives there)."""
    try:
        with open(os.path.join(STRATA_CONTROL_DIR, "active.json"), encoding="utf-8") as f:
            d = json.load(f)
        folder = str(d.get("folder") or d.get("version") or "")
        if folder and os.path.isdir(os.path.join(STRATA_CONTROL_DIR, folder)):
            return folder
    except Exception:
        pass
    try:
        folders = sorted(x for x in os.listdir(STRATA_CONTROL_DIR)
                         if os.path.isdir(os.path.join(STRATA_CONTROL_DIR, x)))
        if folders:
            return folders[-1]
    except Exception:
        pass
    return ""


def _strata_set_profile(profile_path):
    """Switch the switch component to a native Strata run-config.

    The engine is brought up by switch (a supervisor child); all engine args come
    from the native Strata run-config.
    """
    spec = _strata_spec()
    if not spec:
        return False
    base = os.path.join(STRATA_CONTROL_DIR, _strata_control_dir())
    py = os.path.join(base, "python", "bin", "python3.12")
    srv = os.path.join(base, "serve", "server.py")
    if not (os.path.isfile(py) and os.path.isfile(srv)):
        LOG.add("strata", "Strata control component not found: %s" % base)
        return False
    spec["cmd"] = [_home_rel(py), "-u", _home_rel(srv), "--engine", "strata", "--host", "0.0.0.0", "--port", "8082",
                   "--config", _home_rel(profile_path)]
    save_cfg(CFG)
    S.reload_comps()
    return True

def _strata_cli(args, timeout=60):
    """Native Strata command: (return code, stdout, stderr)."""
    try:
        r = subprocess.run([STRATA_BIN] + list(args), capture_output=True, text=True, timeout=timeout)
        return r.returncode, (r.stdout or "").strip(), (r.stderr or "").strip()
    except subprocess.TimeoutExpired:
        return 124, "", "timeout %ss" % timeout
    except Exception as e:
        return 1, "", "%s: %s" % (e.__class__.__name__, e)


def _strata_json(args, timeout=60):
    """Native Strata command with JSON parsing: (data, error)."""
    rc, out, err = _strata_cli(args, timeout)
    if rc != 0:
        return None, err or ("return code %s" % rc)
    try:
        return json.loads(out or "{}"), None
    except Exception as e:
        return None, "%s: %s" % (e.__class__.__name__, e)


def _strata_native_presets():
    # Strata presets: single source — the launch-presets registry (written by GUI/CLI).
    out = []
    try:
        names = sorted(os.listdir(STRATA_PRESETS_DIR))
    except OSError:
        return [], "no such Strata presets directory"
    for fn in names:
        if not fn.endswith(".json"):
            continue
        try:
            with open(os.path.join(STRATA_PRESETS_DIR, fn), encoding="utf-8") as f:
                d = json.load(f)
        except Exception:
            continue
        if isinstance(d, dict) and d.get("name"):
            out.append(d)
    out.sort(key=lambda p: str(p.get("name") or "").lower())
    return out, None


def _strata_profile_id(name):
    """Name of the native Strata profile for a preset: launch-<slug>."""
    return "launch-" + _strata_slug(name)


def _strata_profile_config(name):
    # Preset run-config: native launch location — state/launch/<slug>.json.
    cand = os.path.join(STRATA_PROFILES_DIR, _strata_slug(name) + ".json")
    return cand if os.path.isfile(cand) else ""


def _strata_presets():
    """Dashboard preset-card data (everything from native Strata)."""
    out = {"presets": [], "current": _strata_current_preset(), "config": _strata_cfg_path(),
           "profile": "", "op": dict(STRATA_OP), "runtime": {}}
    presets, err = _strata_native_presets()
    if err:
        out["error"] = err
    cur = out["current"]
    for p in presets:
        name = str(p.get("name") or "")
        out["presets"].append({"name": name, "model": p.get("model"), "family": p.get("family"),
                               "context": p.get("context"), "custom_id": p.get("custom_id"),
                               "tuned_preset": p.get("tuned_preset"), "tuned_at": p.get("tuned_at"),
                               "active": name == cur})
    if cur:
        out["profile"] = _strata_profile_id(cur)
    st, _e = _strata_json(["launch", "--status", "--output", "json"], timeout=20)
    if st:
        out["runtime"] = {"running": st.get("running") or []}
    return out

def _strata_slug(name):
    import re as _re
    # keep underscores: the profile is named launch-iq3_s-256k.json
    return _re.sub(r"[^a-z0-9_]+", "-", (name or "").lower()).strip("-")


def _strata_state():
    st = CFG.get("strata_state")
    return st if isinstance(st, dict) else {}


def _strata_state_set(**kw):
    if "profile" in kw:
        kw["profile"] = _home_rel(kw["profile"])
    st = dict(_strata_state())
    st.update(kw)
    CFG["strata_state"] = st
    save_cfg(CFG)


def _strata_current_preset():
    """Name of the active preset: from switch state, otherwise by run-config."""
    name = str(_strata_state().get("preset") or "")
    if name:
        return name
    cfgp = _strata_cfg_path()
    if cfgp:
        presets, _err = _strata_native_presets()
        for p in presets:
            if _strata_profile_config(str(p.get("name") or "")) == cfgp:
                return str(p.get("name") or "")
    return ""


def _strata_port_busy(port=8082):
    """Whether the engine port is busy (someone else is listening)."""
    import socket
    s = socket.socket()
    s.settimeout(1.0)
    try:
        s.connect(("127.0.0.1", int(port)))
        return True
    except OSError:
        return False
    finally:
        s.close()


def _strata_kill_port_owner(port=8082):
    """Kill the process listening on the engine port (our serve never started — an orphan)."""
    try:
        r = subprocess.run(["ss", "-ltnpH", "sport = :%d" % int(port)],
                           capture_output=True, text=True, timeout=10)
        m = re.search(r"pid=(\d+)", r.stdout or "")
        if not m:
            return 0
        pid = int(m.group(1))
        LOG.add("strata", "port %s occupied by a foreign process pid %s — stopping"
                % (port, pid))
        try:
            os.killpg(os.getpgid(pid), signal.SIGTERM)
        except Exception:
            try:
                os.kill(pid, signal.SIGTERM)
            except Exception:
                return 0
        for _ in range(15):
            time.sleep(1)
            if not _strata_port_busy(port):
                return pid
        try:
            os.killpg(os.getpgid(pid), signal.SIGKILL)
        except Exception:
            try:
                os.kill(pid, signal.SIGKILL)
            except Exception:
                pass
        return pid
    except Exception:
        return 0


def _strata_official_stop(name):
    """Native Strata engine stop: strata launch --stop --preset."""
    rc, out, err = _strata_cli(["launch", "--stop", "--preset", name, "--output", "json"], timeout=180)
    return rc == 0, (out or err)


def _strata_queue_busy():
    """Whether relay is busy: never restart the engine under load."""
    try:
        with urllib.request.urlopen("http://127.0.0.1:8080/api/queue", timeout=2) as r:
            j = json.loads(r.read().decode("utf-8", "replace"))
        return bool(j.get("queue")) or bool(j.get("active_text"))
    except Exception:
        return False


def _strata_stop_engine(why=""):
    """Stop the engine completely: our serve + the native Strata runtime."""
    comp = S.comps.get("strata")
    if comp and comp.proc and comp.proc.poll() is None:
        comp.stop(why or "engine stop")
    name = _strata_current_preset()
    if name:
        ok, msg = _strata_official_stop(name)
        LOG.add("strata", "native stop of '%s': %s" % (name, (msg or "ok")[:160]))
    for _ in range(30):
        if not _strata_port_busy():
            return True
        time.sleep(1)
    return not _strata_port_busy()


STRATA_PRESETS_DIR = os.path.expanduser("~/.config/strata/launch-presets")


def _cache_mib_from_pct(pct):
    """Percent cache budget (e.g. token "70%"): pct of MemAvailable now, capped at
    25% of total RAM (the serve autosize safety cap) and 128 GiB. The engine park
    gate (--conversation-cache-min-free-mib) still refuses parks below its floor."""
    try:
        info = {}
        with open("/proc/meminfo", encoding="ascii") as f:
            for line in f:
                k, _, rest = line.partition(":")
                info[k.strip()] = int(rest.split()[0])  # KiB
        total_mib = info["MemTotal"] / 1024.0
        free_mib = info["MemAvailable"] / 1024.0
    except Exception:
        return 8192
    mib = int(min(free_mib * pct / 100.0, total_mib * 0.25, 131072))
    return max(256, mib - mib % 256)


def _strata_apply_overlays(profile, preset_name=None):
    # Switch launch options -> cfg user_args (native serve overlay); preset args untouched.
    # Per preset: rules.strata_launch_args_by_preset[name] — the full option list for that preset.
    # Without a per-preset entry: cache/spill from rules + rules.strata_launch_args as is.
    if not profile or not os.path.isfile(profile):
        return
    rules = CFG.get("rules") or {}

    def _num(key):
        v = rules.get(key)
        if v is None or v == "":
            return None
        try:
            return max(0, int(v))
        except (TypeError, ValueError):
            return None

    by_preset = rules.get("strata_launch_args_by_preset") or {}
    entry = by_preset.get(preset_name) if preset_name else None
    if isinstance(entry, list):
        overlay = [os.path.expanduser(str(x)) for x in entry]
    else:
        overlay = []
        mib, slots = _num("strata_cache_mib"), _num("strata_cache_slots")
        if mib:
            overlay += ["--conversation-cache-mib", str(mib)]
        if slots:
            overlay += ["--conversation-cache-slots", str(slots)]
        sdir = rules.get("strata_spill_dir")
        smib = _num("strata_spill_mib")
        if sdir:
            overlay += ["--conversation-spill-dir", os.path.expanduser(str(sdir))]
        if smib:
            overlay += ["--conversation-spill-mib", str(smib)]
        if rules.get("strata_spill_persist") is True:
            overlay.append("--conversation-spill-persist")
        extra = rules.get("strata_launch_args") or []
        if isinstance(extra, list):
            overlay += [os.path.expanduser(str(x)) for x in extra]
    try:
        with open(profile, encoding="utf-8") as f:
            cfg = json.load(f)
        exe_bin = os.path.expanduser(str(rules.get("strata_engine_binary") or "")) or None
        cur_exe = str(cfg.get("exe") or "")
        if exe_bin and os.path.isfile(exe_bin) and ("q4" in cur_exe or cur_exe == exe_bin):
            cfg["exe"] = exe_bin
        # Percent token for --conversation-cache-mib (e.g. "70%") -> MiB at launch time.
        for _i, _tok in enumerate(overlay[:-1]):
            if _tok == "--conversation-cache-mib" and overlay[_i + 1].endswith("%"):
                try:
                    _pct = float(overlay[_i + 1][:-1])
                except ValueError:
                    continue
                overlay[_i + 1] = str(_cache_mib_from_pct(_pct))
        if overlay:
            cfg["user_args"] = overlay
        else:
            cfg.pop("user_args", None)
        with open(profile, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=1, ensure_ascii=False)
        LOG.add("strata", "launch options (user_args): %s" % " ".join(overlay))
    except Exception as e:
        LOG.add("strata", f"launch options: failed to write user_args: {e!r}")


def _strata_inject_vram(profile):
    """Elastic VRAM (#533): run-config "vram_elastic": true -> serve adds
    --vram-elastic to the engine, and POST /v1/vram hands VRAM to other programs between
    requests without unloading the engine. Needed by the no-KV-lanes mode: unloading kills
    the engine conversation RAM cache, resize does not.

    rules.strata_vram_elastic (true/false), rules.strata_vram_segment_mib (MiB,
    (engine default 512). If unset -> run-config untouched."""
    if not profile or not os.path.isfile(profile):
        return
    rules = CFG.get("rules") or {}
    want = rules.get("strata_vram_elastic")
    if want is None:
        return
    seg = rules.get("strata_vram_segment_mib")
    try:
        with open(profile, encoding="utf-8") as f:
            cfg = json.load(f)
        changed = False
        if want is True:
            if cfg.get("vram_elastic") is not True:
                cfg["vram_elastic"] = True
                changed = True
            if isinstance(seg, int) and not isinstance(seg, bool) and seg > 0                     and cfg.get("vram_segment_mib") != seg:
                cfg["vram_segment_mib"] = seg
                changed = True
        elif cfg.get("vram_elastic") is True:
            cfg["vram_elastic"] = False
            changed = True
        if not changed:
            return
        with open(profile, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=1, ensure_ascii=False)
        LOG.add("strata", "vram_elastic: %s%s" % (
            "on" if want is True else "off",
            (" segment %d MiB" % seg) if isinstance(seg, int) and not isinstance(seg, bool) and seg > 0 else ""))
    except Exception as e:
        LOG.add("strata", f"vram_elastic: failed to write: {e!r}")



def _strata_apply_preset(name, tune="auto", force=False):
    """Switch the engine to a ready Strata preset — just launch, no tuning.

    We do not edit the preset run-config: switch passes its launch options via
    user_args and --parallel on the serve CLI. Native launch is called only if
    the run-config does not exist yet (--tune skip, to materialize it).
    """
    try:
        name = str(name or "").strip()
        if not name:
            return {"ok": False, "error": "no preset specified"}
        presets, _err = _strata_native_presets()
        known = {str(p.get("name") or "") for p in presets}
        if known and name not in known:
            return {"ok": False, "error": "preset '%s' not found in Strata" % name}
        # Cannot restart the engine under load; if the engine is already down,
        # queued requests simply wait for it to come up — then restarting is fine.
        comp0 = S.comps.get("strata")
        engine_up = bool((comp0 and comp0.proc and comp0.proc.poll() is None) or _strata_port_busy())
        if force and engine_up and _strata_queue_busy():
            LOG.add("strata", f"forced preset switch to '{name}' despite busy relay")
        if engine_up and _strata_queue_busy() and not force:
            # Wait for a quiet moment instead of refusing (the dashboard used to
            # swallow this refusal and look like nothing happened). Bounded:
            # long turns finish within a few minutes; renders do not block text.
            _t_wait = time.time()
            while _strata_queue_busy() and time.time() - _t_wait < 240:
                STRATA_OP.update({"phase": "wait", "status": "relay busy — waiting for a pause to switch preset", "error": "",
                                   "at": time.strftime("%Y-%m-%d %H:%M:%S"), "preset": name})
                time.sleep(5)
            if _strata_queue_busy():
                STRATA_OP.update({"phase": "wait", "status": "relay busy — preset switch postponed",
                                  "error": "relay is busy — preset switch postponed",
                                  "at": time.strftime("%Y-%m-%d %H:%M:%S"), "preset": name})
                return {"ok": False, "error": "relay is busy — preset switch postponed"}

        STRATA_OP.update({"phase": "stop", "status": "stopping the engine", "error": "",
                           "at": time.strftime("%Y-%m-%d %H:%M:%S"), "preset": name})
        if not _strata_stop_engine("preset switch"):
            STRATA_OP.update({"phase": "stop", "status": "port 8082 busy",
                              "error": "port did not become free"})
            return {"ok": False, "error": "port 8082 busy — engine not stopped"}

        profile = _strata_profile_config(name)
        if not profile or not os.path.isfile(profile):
            # Preset not yet materialized as a run-config: one native launch without tuning,
            # to materialize the run-config; stop the runtime right away.
            args = ["launch", "--preset", name, "--tune", "skip", "--no-tui", "--yes", "--output", "json"]
            STRATA_OP.update({"phase": "launch", "status": "materializing preset run-config (no tune)"})
            rc, out, err = _strata_cli(args, timeout=3600)
            if rc != 0:
                msg = (err or out or "code %s" % rc)[:300]
                STRATA_OP.update({"phase": "launch", "status": "native launch failed", "error": msg})
                LOG.add("strata", "native launch failed: %s" % msg)
                return {"ok": False, "error": msg}
            STRATA_OP.update({"phase": "stop-official", "status": "stopping the Strata runtime"})
            _strata_official_stop(name)
            profile = _strata_profile_config(name)

        profile = _strata_profile_config(name)

        profile = _strata_profile_config(name)
        if not profile or not os.path.isfile(profile):
            STRATA_OP.update({"phase": "profile", "status": "no run-config",
                              "error": profile or "not found"})
            return {"ok": False, "error": "preset run-config '%s' not found" % name}
        if not _strata_set_profile(profile):
            STRATA_OP.update({"phase": "profile", "status": "failed to switch the component"})
            return {"ok": False, "error": "failed to switch the switch component to preset '%s'" % name}
        _strata_state_set(preset=name, profile=profile)
        _strata_apply_overlays(profile, name)
        _strata_inject_vram(profile)

        STRATA_OP.update({"phase": "start", "status": "bringing serve up via switch"})
        comp = S.comps.get("strata")
        ok = bool(comp and comp.start("preset switch"))
        STRATA_OP.update({"phase": "done" if ok else "start",
                          "status": ("preset '%s' is up" % name) if ok else "serve did not come up",
                          "error": "" if ok else "serve did not come up"})
        LOG.add("strata", "preset '%s': run-config %s, serve %s"
                % (name, profile, "up" if ok else "down"))
        return {"ok": ok, "preset": name, "config": profile}
    except Exception as e:
        STRATA_OP.update({"phase": "error", "status": "error",
                          "error": "%s: %s" % (e.__class__.__name__, e)})
        LOG.add("strata", "preset switch failed: %s: %s" % (e.__class__.__name__, e))
        return {"ok": False, "error": "%s: %s" % (e.__class__.__name__, e)}


def _strata_startup():
    """Supervisor start: kill foreign runtimes, align the component with the native preset."""
    name = _strata_current_preset()
    if not name:
        return
    profile = _strata_profile_config(name)
    if profile and os.path.isfile(profile) and profile != _strata_cfg_path():
        _strata_set_profile(profile)
    # engine slots and the MTP sidecar key must be in the run-config after supervisor start too,
    # not only after a preset switch
    if profile and os.path.isfile(profile):
        _strata_apply_overlays(profile, name)
        _strata_inject_vram(profile)
    # after a Strata control-component update the slot patch disappears — reinstall it;
    # env is needed even when the profile did not change (otherwise the patch stays silent and 501 remains)
    save_cfg(CFG)
    comp = S.comps.get("strata")
    if _strata_port_busy() and not (comp and comp.proc and comp.proc.poll() is None):
        _strata_kill_port_owner()
    # the engine must always be a switch child — bring our serve up
    if comp and not (comp.proc and comp.proc.poll() is None) and not _strata_port_busy():
        comp.start("supervisor start")


class Handler(BaseHTTPRequestHandler):
    """HTTP handler. Endpoints for supervisor and memory control."""

    def log_message(self, *args):
        """Suppress the standard http.server log (we write our own)."""
        pass

    def _send(self, code, obj, ctype="application/json; charset=utf-8"):
        """Send a JSON response."""
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _query(self):
        """Parse URL query parameters."""
        return parse_qs(urlparse(self.path).query)

    def _body(self):
        """Read and parse the JSON request body ({} on error)."""
        try:
            length = int(self.headers.get("Content-Length", 0))
        except ValueError:
            length = 0
        raw = self.rfile.read(length).decode("utf-8", "replace") if length else ""
        try:
            return json.loads(raw or "{}")
        except ValueError:
            return {}

    def do_GET(self):
        q = self._query()
        route = urlparse(self.path).path   # compare the path without query (?n=5 etc.)
        if route in ("/", "/index.html"):  # dash-patch: dashboard from disk (dashboard.html alongside)
            try:
                with open(os.path.join(HERE, "dashboard.html"), "rb") as f:
                    body = f.read()
            except OSError:
                body = b"<h1>switch</h1><p>no dashboard.html</p>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif route == "/api/status":
            self._send(200, S.status())
        elif route == "/api/mem":
            self._send(200, GUARD.snapshot())
        elif route == "/api/logs":
            try:
                n = min(int(q.get("n", ["200"])[0]), 5000)
            except ValueError:
                n = 200
            lines = list(LOG.get(6000))  # whole buffer: filter by component before the n cut, otherwise switch drowns
            # dash-patch 30.11: merge logs of external processes (relay-sy writes its own log)
            for spec in (CFG.get("journal_extra") or []):
                if isinstance(spec, dict):
                    pth, tag = str(spec.get("path") or ""), str(spec.get("tag") or "")
                else:
                    pth, tag = str(spec), ""
                if not pth:
                    continue
                tag = tag or os.path.splitext(os.path.basename(pth))[0]
                try:
                    with open(pth, "r", errors="replace") as f:
                        f.seek(0, os.SEEK_END)
                        f.seek(max(0, f.tell() - 80000))
                        chunk = f.read().splitlines()[-n:]
                    for ln in chunk:
                        m = _JRN_RE.match(ln)
                        if m:
                            lines.append("[%s] [%s] %s" % (m.group(1), tag, m.group(2)))
                except OSError:
                    pass
            comp = (q.get("comp") or [""])[0].strip().lower()
            if comp:
                # filter BEFORE the limit: otherwise the component drowns in the common tail (400 lines)
                lines = [l for l in lines if _log_comp(l) == comp]
            lines.sort(key=lambda l: l[1:9] if len(l) > 9 and l.startswith("[") and l[9] == ":" else "00:00:00")
            self._send(200, {"lines": lines[-n:], "comp": comp})
        elif route == "/api/orch":              # dash-patch: orchestrator proxy (relay-sy has no CORS)
            import urllib.request
            url = q.get("url", ["http://127.0.0.1:8080/api/orchestrator"])[0]
            try:
                with urllib.request.urlopen(url, timeout=3) as r:
                    self._send(200, json.loads(r.read().decode("utf-8", "replace")))
            except Exception as e:
                self._send(503, {"error": f"relay-sy unavailable: {e.__class__.__name__}"})
        elif route == "/api/strata/presets":
            self._send(200, _strata_presets())
        elif route == "/api/config":
            self._send(200, CFG)
        else:
            self._send(404, {"error": "no such route"})

    def do_POST(self):
        global CFG                             # dash-patch: needed by /api/boot and /api/reload
        q = self._query()
        route = urlparse(self.path).path   # in v0.1.0 comparing by self.path broke routing
        cid = (q.get("id") or [None])[0]   # all POST endpoints use ?id=... (404 otherwise)
        comp = S.comps.get(cid) if cid else None
        data = self._body()

        if route == "/api/start" and comp:
            ok = comp.start("API button")
            self._send(200 if ok else 409, {"ok": ok, "state": comp.state})
        elif route == "/api/stop" and comp:
            comp.stop("API button")
            self._send(200, {"ok": True, "state": comp.state})
        elif route == "/api/restart" and comp:
            threading.Thread(target=comp.restart, daemon=True).start()
            self._send(200, {"ok": True})
        elif route == "/api/autorestart" and comp:
            enable = q.get("enable", ["1"])[0] in ("1", "true", "yes", "on")
            comp.set_auto_restart(enable)
            self._send(200, {"ok": True, "id": comp.id, "auto_restart": comp.auto_restart})
        elif route == "/api/boot" and comp:      # dash-patch: boot toggle from the dashboard
            enable = q.get("enable", ["1"])[0] in ("1", "true", "yes", "on")
            for spec in CFG.get("components", []):
                if spec.get("id") == cid:
                    spec["boot"] = enable
            save_cfg(CFG)
            comp.boot = enable
            LOG.add("switch", f"boot={enable} for {cid}")
            self._send(200, {"ok": True, "id": cid, "boot": enable})
        elif route == "/api/strata/model":
            preset = str(data.get("preset") or "").strip()
            if not preset:
                self._send(400, {"ok": False, "error": "preset required"})
                return
            threading.Thread(target=_strata_apply_preset, args=(preset, "auto", bool(data.get("force"))), daemon=True).start()
            self._send(200, {"ok": True, "async": True, "preset": preset})
        elif route == "/api/reload":
            try:
                CFG = load_cfg()
            except Exception as e:
                self._send(500, {"error": str(e)})
                return
            S.reload_comps()
            LOG.add("switch", f"config reloaded, components: {len(S.comps)}")
            self._send(200, {"ok": True, "components": list(S.comps)})
        elif route == "/api/stack":
            action = data.get("action")
            if action == "up":
                threading.Thread(target=S.stack_up, daemon=True).start()
            elif action == "down":
                threading.Thread(target=S.stack_down, daemon=True).start()
            self._send(200, {"ok": True, "action": action})
        else:
            self._send(404, {"error": "no such route"})


class Web(ThreadingHTTPServer):
    """Simple threaded web server on top of http.server."""

    def __init__(self, host, port, handler):
        super().__init__((host, port), handler)

# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

_SHUTTING_DOWN = False                          # guard against repeated shutdown


def _shutdown(web):
    """Stop the stack and exit. Idempotent (double SIGTERM is safe)."""
    global _SHUTTING_DOWN
    if _SHUTTING_DOWN:
        return
    _SHUTTING_DOWN = True
    try:
        LOG.add("switch", "stopping the stack and exiting")
        S.stack_down()
        # The native Strata runtime must go too — never leave orphans on :8082
        name = _strata_current_preset()
        if name:
            try:
                _strata_official_stop(name)
            except Exception:
                pass
    finally:
        try:
            web.shutdown()
        except Exception:
            pass
        os._exit(0)


def _install_signals(web):
    """SIGTERM/SIGINT -> graceful stack shutdown in a separate thread
    (web.shutdown() must not be called from a signal handler — deadlock)."""
    def _h(signum, _frame):
        LOG.add("switch", f"received signal {signum} — shutting down")
        threading.Thread(target=_shutdown, args=(web,), daemon=True).start()
    signal.signal(signal.SIGTERM, _h)
    signal.signal(signal.SIGINT, _h)


def main():
    # Write our PID (useful for external scripts and the keeper)
    try:
        with open(PIDFILE_PATH, "w", encoding="utf-8") as f:
            f.write(str(os.getpid()))
    except OSError:
        pass

    # Try to make the supervisor the last OOM-killer target:
    # without root rights this will not work (it can only raise), so just log it.
    soa = int(_mem_cfg("supervisor_oom_score_adj", -500))
    try:
        with open("/proc/self/oom_score_adj", "w") as f:
            f.write(str(soa))
        print(f"[switch] supervisor oom_score_adj = {soa}", flush=True)
    except OSError:
        print("[switch] failed to lower oom_score_adj (needs root rights); "
              "continuing without supervisor OOM protection", flush=True)

    web_cfg = CFG.get("web", {})
    host = web_cfg.get("host", "0.0.0.0")
    port = int(web_cfg.get("port", 8081))

    try:
        web = Web(host, port, Handler)
    except OSError as e:
        print(f"[switch] port {port} busy: {e}", flush=True)
        sys.exit(2)

    print(f"[switch-linux] v{V} — web on {host}:{port}, components {len(S.comps)}", flush=True)
    LOG.add("switch", f"started v{V}, web {host}:{port}")

    _install_signals(web)

    # Supervisor-loop and memory-monitor threads
    threading.Thread(target=S.loop, daemon=True, name="sup-loop").start()
    threading.Thread(target=GUARD.loop, daemon=True, name="mem-guard").start()

    # Strata: kill foreign runtimes and align the component with the native preset
    try:
        _strata_startup()
    except Exception as e:
        LOG.add("strata", "startup check failed: %s: %s" % (e.__class__.__name__, e))

    # Bring the stack up at start if needed
    if CFG.get("rules", {}).get("stack_up_boot", True):
        S.stack_up()

    try:
        web.serve_forever()
    except KeyboardInterrupt:
        LOG.add("switch", "shutting down on Ctrl+C")
        _shutdown(web)


if __name__ == "__main__":
    main()
