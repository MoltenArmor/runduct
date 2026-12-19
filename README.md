# runduct

Minimal **dumb-executor** pipeline runner built on OS primitives. Requires Python `>= 3.12` (POSIX).

```bash
pip install -e ./src
```

## Models

Directory name `<type>@<name>` selects the execution model:

| Type | Channel | Lifecycle | Resume |
| :--- | :--- | :--- | :--- |
| `simple` | Exit codes only | Sequential / DAG | No |
| `artifact` | Isolated artifact dirs (`RUNDUCT_OUT` -> `RUNDUCT_IN`) | Sequential / DAG | Yes (`--resume`) |
| `stream` | `os.pipe()` (`stdout -> stdin`) & `mkfifo()` | All concurrent | No |

## Layout & Config

```text
<type>@<name>/
├── pipeline.yaml        # Optional; omitted -> lexicographical chain
├── 01_first/run         # Executable (chmod +x)
├── 02_second/run
└── _shared/             # Leading '.' or '_' ignored
```

Optional `pipeline.yaml` (or `pipeline.yml`):

```yaml
description: Example pipeline
max_workers: 4           # Max parallel steps within one run (simple/artifact, default: 4)
concurrency: 2           # Optional max concurrent runs of this pipeline (default: null = unlimited; fail-fast when full)
history: 5               # Optional max recent runs to keep after each run (default: null = unlimited; protects live runs & --resume targets)
fail_fast: true          # default: true
timeout: 120             # Pipeline default timeout in seconds (steps may override or set null)
retries: 1               # Pipeline default retries (simple/artifact only; steps may override)
env:                     # Evaluated in order: str forwards from host (not persisted), mapping sets literal
  - LOG_LEVEL: info
  - LOG_LEVEL
  - API_TOKEN

steps:
  01_split:
    outputs: [left, right]
    timeout: 60
    retries: 2
  02_left:
    inputs: { src: 01_split.left }
    outputs: [res]
  03_merge:
    inputs: { a: 02_left.res, b: 01_split.right }
```

Topology rules:
- When `pipeline.yaml` (or `steps`) is omitted, subdirectories run in lexicographical order (`simple`: sequential `needs`; `artifact`: chained `default` artifacts; `stream`: chained `stdout -> stdin` pipes).
- Declaring `inputs` implicitly adds the upstream step to `needs`.
- `simple` forbids `inputs`/`outputs`; `stream` forbids explicit `needs`, `retries > 0`, unconsumed outputs, and fan-out from the same output port.

## Environment Variables

### Step Environment (Injected into Each Step)

Steps do **not** inherit the full host environment. Variables are assembled in increasing precedence:

1. **Minimal host baseline**: `PATH`, `HOME`, `USER`, `LOGNAME`, `LANG`, `LC_ALL`, `LC_CTYPE`, `TMPDIR`, `TZ`, `TERM`, `XDG_*`, and systemd `*_DIRECTORY` (when `XDG_CACHE_HOME` is unset and `CACHE_DIRECTORY` is set, `XDG_CACHE_HOME` defaults to `CACHE_DIRECTORY`).
2. **`pipeline.yaml` `env`**: evaluated in order (bare string forwards the host variable if set—its value is never written to `spec.json`; mapping sets a literal value).
3. **Runtime overrides**: `RUNDUCT_OVERRIDE_ENV` (JSON object), then CLI `--env KEY=VALUE` (only keys—never values—are recorded in `events.jsonl`).
4. **Built-in `RUNDUCT_*` variables** (always authoritative):

| Variable | Scope | Meaning & Lifecycle |
| :--- | :--- | :--- |
| `RUNDUCT_PIPELINE` | All | Pipeline ID in `<type>@<name>` form. |
| `RUNDUCT_RUN_ID` | All | Unique run identifier (`YYYYMMDDTHHMMSSZ-<hex>`). |
| `RUNDUCT_STEP` | All | Current step directory name. |
| `RUNDUCT_RUN_DIR` | All | Root directory of the current run (`<state_root>/runs/<id>/<run_id>`). |
| `RUNDUCT_STEP_DIR` | All | Path to the step's definition directory (`<pipeline>/<step>`). Treat as **read-only**. |
| `RUNDUCT_WORK_DIR` | All | Writable scratch directory and initial `cwd` (`<run_dir>/work/<step>`). Isolated per run and **recreated empty before every attempt**; deleted on exit for `simple`, and pruned for non-running prior runs when a new run starts (`artifact`/`stream`, plus crashed `simple` leftovers). |
| `RUNDUCT_CACHE_DIR` | All | Persistent per-step cache (`<cache_root>/<id>/<step>`). **Survives retries and runs** and is never cleaned by `runduct` (use for downloaded models, build caches, etc.). |
| `RUNDUCT_OUT_<PORT>` / `RUNDUCT_OUT` | `artifact` | Isolated output directory (`<run_dir>/artifacts/<step>/<port>`). Reset before each retry, then **persisted permanently under `<run_dir>/artifacts/`** (including the final step—it is separate from `work/` and reused via zero-copy symlinks on `--resume`). |
| `RUNDUCT_IN_<PORT>` / `RUNDUCT_IN` | `artifact` | Upstream artifact directory bound to input `<port>`. Treat as **read-only** (`cp` rather than `mv` into `RUNDUCT_WORK_DIR` so `--resume` and `--step` can reuse upstream artifacts). |
| `RUNDUCT_PIPE_OUT_<PORT>` / `RUNDUCT_PIPE_OUT` | `stream` | Named FIFO path (`<run_dir>/pipes/<step>.<port>`) for non-anonymous output channels. |
| `RUNDUCT_PIPE_IN_<PORT>` / `RUNDUCT_PIPE_IN` | `stream` | Named FIFO path bound to input `<port>`. |

Port naming notes:
- `<PORT>` normalizes `-` to `_` and uppercases the port name (e.g. `val-set` -> `RUNDUCT_IN_VAL_SET`).
- The `default` port also sets the unsuffixed alias (`RUNDUCT_OUT`/`RUNDUCT_IN`, or `RUNDUCT_PIPE_OUT`/`RUNDUCT_PIPE_IN` when wired through a FIFO).
- In `stream` pipelines, a `default -> default` edge connects upstream `stdout` directly to downstream `stdin` via `os.pipe()` (no `RUNDUCT_PIPE_*` variable is set); any edge involving a named port uses `os.mkfifo()`.

### Runner Environment (Read by `runduct` CLI)

| Variable | Purpose |
| :--- | :--- |
| `RUNDUCT_STATE` | Override state root (highest precedence; holds `runs/`). |
| `RUNDUCT_CACHE` | Override cache root (highest precedence; holds per-step `RUNDUCT_CACHE_DIR`). |
| `RUNDUCT_OVERRIDE_RESUME` | Default for `runduct run --resume` (CLI flag wins if both are set). |
| `RUNDUCT_OVERRIDE_STEP` | Default for `runduct run --step` (CLI flag wins if both are set). |
| `RUNDUCT_OVERRIDE_ENV` | JSON object (`{"KEY": "VALUE"}`) merged before CLI `--env` overrides (used by systemd/WebUI one-shot runs). |

## CLI

```bash
runduct list [root] [--json]
runduct inspect <pipeline_dir> [--json]
runduct run <pipeline_dir> [--json] [--resume <run_id|latest>] [--step STEP] [--env KEY=VALUE ...]
runduct runs <pipeline_dir | type@name> [--json]
runduct prune <pipeline_dir | type@name> [--keep N] [--json]
```

- `--step STEP` (`simple`/`artifact`): run a single step; on `artifact`, steps with upstream `inputs` require `--resume`.
- `--env KEY=VALUE` (repeatable): inject or override a runtime env var without declaring it in `pipeline.yaml`.
- `runduct prune`: delete oldest finished runs beyond `--keep N` in the resolved state root (`~/.local/state/runduct` for non-root, `/var/lib/runduct` for `sudo`/root, or `$RUNDUCT_STATE`; defaults to `pipeline.yaml` `history` when passed a directory; `--keep 0` removes all finished runs, including deleted pipelines). Always skips live runs (`.lock`) and upstream runs referenced by kept `--resume` artifact symlinks.

## State & Cache

State root precedence: `$RUNDUCT_STATE` > `$STATE_DIRECTORY` (systemd `StateDirectory=`) > `/var/lib/runduct` (root) > `$XDG_STATE_HOME/runduct` (`~/.local/state/runduct`).

Cache root precedence: `$RUNDUCT_CACHE` > `$CACHE_DIRECTORY` (systemd `CacheDirectory=`) > `/var/cache/runduct` (root) > `$XDG_CACHE_HOME/runduct` (`~/.cache/runduct`).

```text
<state_root>/runs/<type>@<name>/
├── .slots/slot-<n>.lock          # Kernel flock slots when `concurrency` is configured
├── latest -> <run_id>            # Symlink to most recently started run
└── <run_id>/
    ├── .lock                     # Per-run kernel flock for liveness & safe concurrent cleanup
    ├── spec.json | events.jsonl
    ├── logs/<step>.{stdout,stderr}
    ├── work/<step>/              # Per-run ephemeral cwd (deleted on exit for simple; pruned when no longer running on next run)
    ├── artifacts/<step>/<output>/ # Persisted artifact outputs (never auto-deleted; symlinked on --resume)
    └── pipes/<step>.<output>     # stream FIFOs

<cache_root>/<type>@<name>/<step>/  # Persistent per-step cache (RUNDUCT_CACHE_DIR; never auto-deleted)
```

Directory retention summary:
- **`work/` (`RUNDUCT_WORK_DIR`)**: scratch space only—do not store outputs you need later.
- **`artifacts/` (`RUNDUCT_OUT*`)**: archived per run under `<run_dir>/artifacts/` and kept until pruned via `history` or `runduct prune` (symlinked `--resume` sources are transitively protected while still referenced); `runduct` does not copy final outputs to an external fixed path, so export them explicitly in your final step if an external consumer expects a fixed location.
- **`cache/` (`RUNDUCT_CACHE_DIR`)**: shared across runs of the same step for reusable data (never auto-cleaned).

## Isolation (systemd)

Templates in `systemd/` (`runduct@.service` with `Type=oneshot` for `simple`/`artifact`, `runduct-stream@.service` with `Type=notify` for `stream`) and the transient prefix drop-in (`systemd/runduct-run-.service.d/`) delegate sandboxing to systemd with a dedicated static system user (`User=runduct` via `systemd/userdb/`, `StateDirectory=runduct/%i`, `CacheDirectory=runduct/%i`, `ProtectHome=yes`, `ProtectSystem=strict`, `KillMode=mixed`):

```bash
sudo cp -a systemd/userdb/. /etc/userdb/
sudo systemctl enable --now systemd-userdbd.service
sudo cp systemd/runduct@.service systemd/runduct-stream@.service /etc/systemd/system/
sudo cp -a systemd/runduct-run-.service.d /etc/systemd/system/
# Edit /<path-to>/runduct and /<path-to>/pipelines in the templates
sudo systemctl daemon-reload
sudo systemctl start runduct@artifact@gpu-train.service
```

- Customize secrets or extra permissions per static unit via `systemctl edit <unit>` (`EnvironmentFile=`, `LoadCredential=`, `ReadWritePaths=`, `PrivateNetwork=yes`), or per transient pipeline via prefix drop-ins (`/etc/systemd/system/runduct-run-<kind>-<name>-.service.d/`).
- Keep binaries, venvs, and pipeline directories world-readable/executable (`0755`/`0644`) and outside `/home` or `/root` (`ProtectHome=yes`, e.g. `UV_PYTHON_INSTALL_DIR=/opt/python`).
- Auto-prune old runs declaratively via `history: N` in `pipeline.yaml` (applies consistently to CLI, static units, and WebUI transient runs), or trim systemd-managed runs (`StateDirectory=runduct/%i`, `0700` owned by `runduct`) live-safely via `sudo RUNDUCT_STATE=/var/lib/runduct/<id> runduct prune <id> --keep N` (without `RUNDUCT_STATE`, `sudo runduct prune` targets the default root CLI state under `/var/lib/runduct`).
- Wipe a template unit's state or cache directly with `systemctl clean` (refused while the template unit is active; ensure no WebUI transient runs for the same pipeline are active before `--what=state`):
  ```bash
  sudo systemctl clean --what=cache runduct@artifact@gpu-train.service
  sudo systemctl clean --what=state runduct@artifact@gpu-train.service  # or --what=cache,state
  ```
  For automatic age-based cache expiration (default `14d`), install `systemd/tmpfiles.d/runduct.conf` to `/etc/tmpfiles.d/`.

## WebUI (optional)

Standalone Ludic + HTMX WebUI in `src/web/` (`runduct-web`, requires Python `>= 3.14`), coupled strictly via CLI contracts (`runduct`, `systemd-run`, `systemctl`, `journalctl`):

```bash
pip install -e ./src/web
sudo cp systemd/runduct-web.service /etc/systemd/system/
sudo cp -a systemd/runduct-run-.service.d /etc/systemd/system/
# Edit /<path-to>/runduct-web, /<path-to>/runduct, /<path-to>/pipelines
sudo systemctl daemon-reload && sudo systemctl enable --now runduct-web.service
```

- Reads systemd-managed state (`RUNDUCT_STATE=/var/lib/runduct/<id>` via `CAP_DAC_READ_SEARCH`); CLI runs only appear if invoked with the same `RUNDUCT_STATE`.
- Launches each run as an isolated transient unit (`runduct-run-<kind>-<name>-<nonce>.service`) via `systemd-run --system --collect --service-type=notify`, allowing concurrent runs up to `concurrency` while surfacing startup or concurrency-limit errors synchronously.
- The **Runtime Env** panel uses a YAML mapping (prefilled from `pipeline.yaml` `env` with defaults or `null`, and persisted in `/run/runduct-web/` tmpfs across reloads and `runduct-web` restarts, cleared on reboot), ignores `null` entries, and injects non-`null` scalar values as `RUNDUCT_OVERRIDE_ENV` via `--setenv`; per-step **Run** passes `--step` / `--resume` directly to `runduct run`.

## Container (mkosi / nspawn)

Build an immutable read-only EROFS DDI container (`runduct` + `runduct-web` + dedicated container `systemd` PID 1) via `mkosi`:

```bash
mkosi build
# Optional composable tool profiles (git, uv, make, mkosi):
# mkosi --profile=git,uv,make,mkosi build
sudo importctl -m import-raw --read-only ./mkosi.output/runduct_0.1.0.raw runduct
sudo cp systemd/runduct.nspawn /etc/systemd/nspawn/runduct.nspawn
# Edit /<path-to>/pipelines in /etc/systemd/nspawn/runduct.nspawn
sudo mkdir -p /var/lib/runduct /var/cache/runduct
sudo machinectl enable --now runduct
```

- Requires a distribution providing Python `>= 3.14` (e.g. Fedora 43+, Debian testing, Arch); on Fedora, also add `systemd-networkd` to `Packages=` in `mkosi.conf`.
- Optional profiles in `mkosi.profiles/`: `git` (`git` + SSH client), `uv` (standalone `uv`/`uvx` in `/usr/local/bin`), `make`, and `mkosi` (`mkosi` + distro package manager & disk tools for ToolsTree/image builds; point `WorkspaceDirectory`/`CacheDirectory` to `$XDG_CACHE_HOME` so builds use disk instead of `/var` tmpfs).
- Runs with `PrivateUsers=pick` and `Volatile=state` (immutable read-only EROFS `/` + writable `/var` tmpfs); pipelines are mounted read-only at `/pipelines`, and state/cache persist via `Bind=/var/lib/runduct:/var/lib/runduct:idmap` and `Bind=/var/cache/runduct:/var/cache/runduct:idmap` (container units run under static user `runduct` via `sysusers.d` so dirs live directly under `/var/{lib,cache}/runduct/%i`).
- Inspect from host with `systemctl -M runduct status runduct-web.service` and `journalctl -M runduct`.
