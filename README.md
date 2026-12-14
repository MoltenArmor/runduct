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

Optional `pipeline.yaml`:

```yaml
description: Example pipeline
max_workers: 4           # simple/artifact (default: 4)
fail_fast: true          # default: true
timeout: 120             # Pipeline default timeout in seconds (steps may override or set null)
retries: 1               # Pipeline default retries (simple/artifact only; steps may override)
env:                     # Evaluated in order: str forwards from host (not persisted), mapping sets literal
  - LOG_LEVEL: info
  - LOG_LEVEL

steps:
  01_split:
    outputs: [left, right]
    env: [API_TOKEN, { MODE: fast }]
    timeout: 60
    retries: 2
  02_left:
    inputs: { src: 01_split.left }
    outputs: [res]
  03_merge:
    inputs: { a: 02_left.res, b: 01_split.right }
```

- `inputs` implicitly add `needs`. `simple` forbids `inputs`/`outputs`; `stream` forbids `needs`, `retries > 0`, unconsumed outputs, and fan-out on the same port.
- Each step runs with an isolated writable `cwd` at `<run_dir>/work/<step>/` (recreated cleanly before every retry attempt) and a persistent per-step cache at `RUNDUCT_CACHE_DIR` (`<cache_root>/<type>@<name>/<step>/`, preserved across retries and runs).
- Steps inherit a minimal host baseline (`PATH`, `HOME`, `USER`, `LOGNAME`, `LANG`, `LC_ALL`, `LC_CTYPE`, `TMPDIR`, `TZ`, `TERM`, `XDG_*`, and systemd `*_DIRECTORY`), then `env` lists, `--env` overrides (only keys logged), and `RUNDUCT_*`:
  - Common: `RUNDUCT_PIPELINE`, `RUNDUCT_RUN_ID`, `RUNDUCT_STEP`, `RUNDUCT_RUN_DIR`, `RUNDUCT_STEP_DIR` (read-only step dir), `RUNDUCT_WORK_DIR` (step `cwd`), `RUNDUCT_CACHE_DIR` (persistent per-step cache)
  - `artifact`: `RUNDUCT_OUT_<PORT>` / `RUNDUCT_IN_<PORT>` (plus `RUNDUCT_OUT` / `RUNDUCT_IN` for `default`)
  - `stream`: `default -> default` wires `stdout -> stdin`; named FIFOs expose `RUNDUCT_PIPE_OUT_<PORT>` / `RUNDUCT_PIPE_IN_<PORT>` (plus `RUNDUCT_PIPE_{OUT,IN}`)

## CLI

```bash
runduct list [root] [--json]
runduct inspect <pipeline_dir> [--json]
runduct run <pipeline_dir> [--json] [--resume <run_id|latest>] [--step STEP] [--env KEY=VALUE ...]
runduct runs <pipeline_dir | type@name> [--json]
```

- `--step STEP` (`simple`/`artifact`): run a single step; on `artifact`, steps with upstream `inputs` require `--resume`.
- `--env KEY=VALUE` (repeatable): runtime env override without declaring in `pipeline.yaml`.

## State & Cache

State root precedence: `$RUNDUCT_STATE` > `/var/lib/runduct` (root) > `$XDG_STATE_HOME/runduct` (`~/.local/state/runduct`).

Cache root precedence: `$RUNDUCT_CACHE` > `$CACHE_DIRECTORY` (systemd `CacheDirectory=`) > `/var/cache/runduct` (root) > `$XDG_CACHE_HOME/runduct` (`~/.cache/runduct`).

```text
<state_root>/runs/<type>@<name>/<run_id>/
├── spec.json | events.jsonl
├── logs/<step>.{stdout,stderr}
├── work/<step>/                  # Writable step cwd (cleaned unconditionally for simple; latest run only for artifact/stream)
├── artifacts/<step>/<output>/    # artifact (symlinks on --resume)
└── pipes/<step>.<output>         # stream FIFOs

<cache_root>/<type>@<name>/<step>/  # Persistent per-step cache (RUNDUCT_CACHE_DIR, never cleaned by runduct)
```

## Isolation (systemd)

Templates in `systemd/` (`runduct@.service` for `simple`/`artifact`, `runduct-stream@.service` for `stream`) delegate sandboxing to systemd with a dedicated static system user (`User=runduct` via `systemd/userdb/`, `StateDirectory=runduct/%i`, `CacheDirectory=runduct/%i`, `ProtectHome=yes`, `ProtectSystem=strict`, `KillMode=mixed`):

```bash
sudo cp -a systemd/userdb/. /etc/userdb/
sudo systemctl enable --now systemd-userdbd.service
sudo cp systemd/runduct@.service systemd/runduct-stream@.service /etc/systemd/system/
# Edit /<path-to>/runduct and /<path-to>/pipelines in the templates
sudo systemctl daemon-reload
sudo systemctl start runduct@artifact@gpu-train.service
```

- Customize secrets or extra permissions per unit via `systemctl edit <unit>` (`EnvironmentFile=`, `LoadCredential=`, `ReadWritePaths=`, `PrivateNetwork=yes`).
- Keep binaries, venvs, and pipeline directories world-readable/executable (`0755`/`0644`) and outside `/home` or `/root` (`ProtectHome=yes`, e.g. `UV_PYTHON_INSTALL_DIR=/opt/python`).
- Auto-prune old runs (example keeping 3 previous runs) via drop-in:
  ```ini
  [Service]
  ExecStartPre=-|ls -1t "%S/runduct/%i/runs/%i" | tail -n +4 | xargs -r -I {} rm -rf -- "%S/runduct/%i/runs/%i/{}"
  ```
  (On systemd `< 258`, replace leading `|` with `/bin/sh -c '...'`.)

## WebUI (optional)

Standalone Ludic + HTMX WebUI in `src/web/` (`runduct-web`, requires Python `>= 3.14`), coupled strictly via CLI contracts (`runduct`, `systemctl`, `journalctl`):

```bash
pip install -e ./src/web
sudo cp systemd/runduct-web.service /etc/systemd/system/
# Edit /<path-to>/runduct-web, /<path-to>/runduct, /<path-to>/pipelines
sudo systemctl daemon-reload && sudo systemctl enable --now runduct-web.service
```

- Reads systemd-managed state (`RUNDUCT_STATE=/var/lib/runduct/<id>` via `CAP_DAC_READ_SEARCH`); CLI runs only appear if invoked with the same `RUNDUCT_STATE`.
- **Env** dialog and per-step **Run** pass one-shot `RUNDUCT_OVERRIDE_{STEP,RESUME,ENV}` through `/run/runduct/envs/override-<id>.env` (`0600` via `UMask=0077`, auto-removed by `ExecStopPost`).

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
