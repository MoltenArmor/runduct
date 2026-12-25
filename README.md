# runduct

Minimal **dumb-executor** pipeline runner built on OS primitives.
Requires Python `>= 3.12` (POSIX).

```bash
pip install -e ./src
```

## Models

Directory name `<type>@<name>` selects the execution model:

| Type | Channel | Lifecycle | Resume |
| :--- | :--- | :--- | :--- |
| `simple` | Exit codes only | Sequential / DAG | No |
| `artifact` | Isolated dirs (`RUNDUCT_OUT` -> `RUNDUCT_IN`) | Sequential / DAG | Yes (`--resume`) |
| `stream` | `os.pipe()` (`stdout -> stdin`) & `mkfifo()` | All concurrent | No |

## Layout & Config

```text
<type>@<name>/
├── pipeline.yaml        # Optional; omitted -> lexicographical chain
├── 01_first/run         # Executable (chmod +x)
├── 02_second/run
└── _shared/             # Leading '.' or '_' ignored
```

Optional `pipeline.yaml` (or `pipeline.yml`) differs by model.

### `simple` example (control-flow DAG via `needs`)

`simple` steps communicate only through exit codes and declare dependencies with `needs`:

```yaml
description: Lint, test, and deploy
max_workers: 4           # Max parallel steps per run (default: 4)
fail_fast: true          # Stop scheduling new steps on failure (default: true)
timeout: 120             # Default step timeout in seconds (steps may override or set null)
retries: 1               # Default step retries (steps may override)
env:                     # Evaluated in order: mapping sets literal, str forwards host var
  - LOG_LEVEL: info
  - LOG_LEVEL
  - API_TOKEN

steps:
  01_lint:
    timeout: 60
  01_test:               # Runs in parallel with 01_lint (no needs)
    retries: 2
  02_deploy:
    needs: [01_lint, 01_test]
    retries: 0
```

### `artifact` example (data-flow DAG via `outputs` / `inputs`)

`artifact` steps pass isolated directories through named ports; `inputs` implicitly adds `needs`:

```yaml
description: Split, process, and merge datasets
max_workers: 4
concurrency: 2           # Max concurrent runs of this pipeline (default: null = unlimited)
history: 5               # Max finished runs to keep after each run (default: null = unlimited)
timeout: 300
retries: 1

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

### Topology Rules

- **Zero-config default** (when `pipeline.yaml` or `steps` is omitted):
  - Subdirectories run in lexicographical order:
    - `simple`: sequential `needs` chain.
    - `artifact`: chained `default` artifact ports.
    - `stream`: chained `stdout -> stdin` pipes.
- **Implicit dependencies**:
  - Declaring `inputs` automatically adds the upstream step to `needs`.
- **Model constraints**:
  - `simple`: forbids `inputs` and `outputs`.
  - `stream`: forbids explicit `needs`, `retries > 0`, unconsumed outputs, and fan-out from the same output port.
- **Concurrency & history**:
  - `concurrency`: fail-fast when all slots are occupied.
  - `history`: automatically prunes oldest finished runs while protecting live runs and `--resume` targets.

## Environment Variables

### Step Environment (Injected into Each Step)

Steps do **not** inherit the full host environment.
Variables are assembled in increasing precedence:

1. **Minimal host baseline**:
   - `PATH`, `HOME`, `USER`, `LOGNAME`, `LANG`, `LC_ALL`, `LC_CTYPE`, `TMPDIR`, `TZ`, `TERM`
   - `XDG_*` and systemd `*_DIRECTORY`
   - If `XDG_CACHE_HOME` is unset and `CACHE_DIRECTORY` is set, `XDG_CACHE_HOME` defaults to `CACHE_DIRECTORY`.
2. **`pipeline.yaml` `env`** (evaluated in order):
   - Bare string: forwards the host variable if set (value is **never** written to `spec.json`).
   - Mapping (`KEY: VALUE`): sets a literal value.
3. **Runtime overrides**:
   - `RUNDUCT_OVERRIDE_ENV` (JSON object), then CLI `--env KEY=VALUE`.
   - Only keys—never values—are recorded in `events.jsonl`.
4. **Built-in `RUNDUCT_*` variables** (always authoritative):

| Variable | Scope | Meaning |
| :--- | :--- | :--- |
| `RUNDUCT_PIPELINE` | All | Pipeline ID (`<type>@<name>`). |
| `RUNDUCT_RUN_ID` | All | Unique run ID (`YYYYMMDDTHHMMSSZ-<hex>`). |
| `RUNDUCT_STEP` | All | Current step directory name. |
| `RUNDUCT_RUN_DIR` | All | Current run root (`<state_root>/runs/<id>/<run_id>`). |
| `RUNDUCT_STEP_DIR` | All | Step definition dir (`<pipeline>/<step>`). Treat as **read-only**. |
| `RUNDUCT_WORK_DIR` | All | Ephemeral writable `cwd` (`<run_dir>/work/<step>`), reset before each attempt. |
| `RUNDUCT_CACHE_DIR` | All | Persistent per-step cache (`<cache_root>/<id>/<step>`), never auto-cleaned. |
| `RUNDUCT_NOTIFY` | All | Per-step FIFO path for single-line status notifications. |
| `RUNDUCT_OUT_<PORT>` / `RUNDUCT_OUT` | `artifact` | Output dir (`<run_dir>/artifacts/<step>/<port>`), persisted per run. |
| `RUNDUCT_IN_<PORT>` / `RUNDUCT_IN` | `artifact` | Upstream artifact dir bound to `<port>`. Treat as **read-only**. |
| `RUNDUCT_PIPE_OUT_<PORT>` / `RUNDUCT_PIPE_OUT` | `stream` | Named FIFO path (`<run_dir>/pipes/<step>.<port>`) for output. |
| `RUNDUCT_PIPE_IN_<PORT>` / `RUNDUCT_PIPE_IN` | `stream` | Named FIFO path bound to input `<port>`. |

#### Built-in Variable Details

- **`RUNDUCT_WORK_DIR` lifecycle**:
  - Isolated per run and recreated empty before every retry attempt.
  - Deleted on exit for `simple`; pruned for non-running prior runs when a new run starts (`artifact`/`stream`, plus crashed `simple` leftovers).
- **`RUNDUCT_IN*` & `RUNDUCT_OUT*`**:
  - `RUNDUCT_OUT*` is reset before each retry and persisted under `<run_dir>/artifacts/` (including the final step) for zero-copy symlink reuse on `--resume`.
  - Treat `RUNDUCT_IN*` as read-only: use `cp` rather than `mv` into `RUNDUCT_WORK_DIR` so `--resume` and `--step` remain intact.
- **`RUNDUCT_NOTIFY` protocol**:
  - Single-line plain text written to the FIFO:
    - `echo "ok: 3" > "$RUNDUCT_NOTIFY"` sets the step notification.
    - Writing an empty line clears it.
    - Lines over 64 chars (or 4096 bytes) are replaced with `Warning: message too long.`.
  - Emits `step_notify` in `events.jsonl`, forwards `STATUS=<step>: <msg>` to systemd `NOTIFY_SOCKET`, and displays on WebUI step buttons.
- **Port naming**:
  - `<PORT>` converts `-` to `_` and uppercases the name (e.g. `val-set` -> `RUNDUCT_IN_VAL_SET`).
  - The `default` port also sets the unsuffixed alias (`RUNDUCT_OUT` / `RUNDUCT_IN`, or `RUNDUCT_PIPE_OUT` / `RUNDUCT_PIPE_IN` when wired via FIFO).
  - In `stream`, a `default -> default` edge connects upstream `stdout` directly to downstream `stdin` via `os.pipe()` (no `RUNDUCT_PIPE_*` var is set); any named-port edge uses `os.mkfifo()`.

### Runner Environment (Read by `runduct` CLI)

| Variable | Purpose |
| :--- | :--- |
| `RUNDUCT_STATE` | Override state root (highest precedence; holds `runs/`). |
| `RUNDUCT_CACHE` | Override cache root (highest precedence; holds `RUNDUCT_CACHE_DIR`). |
| `RUNDUCT_OVERRIDE_RESUME` | Default for `runduct run --resume` (CLI flag wins). |
| `RUNDUCT_OVERRIDE_STEP` | Default for `runduct run --step` (CLI flag wins). |
| `RUNDUCT_OVERRIDE_ENV` | JSON object (`{"KEY": "VALUE"}`) merged before CLI `--env`. |

## CLI

```bash
runduct list [root] [--json]
runduct inspect <pipeline_dir> [--json]
runduct run <pipeline_dir> [--json] [--resume <run_id|latest>] [--step STEP] [--env KEY=VALUE ...]
runduct runs <pipeline_dir | type@name> [--json]
runduct prune <pipeline_dir | type@name> [--keep N] [--json]
```

- **`--step STEP`** (`simple` / `artifact`):
  - Runs a single step.
  - On `artifact`, steps with upstream `inputs` require `--resume`.
- **`--env KEY=VALUE`** (repeatable):
  - Injects or overrides a runtime env var without declaring it in `pipeline.yaml`.
- **`runduct prune`**:
  - Deletes oldest finished runs beyond `--keep N` in the resolved state root:
    - Non-root: `~/.local/state/runduct`
    - `sudo` / root: `/var/lib/runduct`
    - Override: `$RUNDUCT_STATE`
  - Defaults `--keep` to `pipeline.yaml` `history` when passed a pipeline directory.
  - `--keep 0` removes all finished runs (works for deleted pipelines too).
  - Always preserves live runs (`.lock`) and upstream runs referenced by kept `--resume` symlinks.

## State & Cache

Precedence (highest to lowest):

- **State root**:
  1. `$RUNDUCT_STATE`
  2. `$STATE_DIRECTORY` (systemd `StateDirectory=`)
  3. `/var/lib/runduct` (root)
  4. `$XDG_STATE_HOME/runduct` (`~/.local/state/runduct`)
- **Cache root**:
  1. `$RUNDUCT_CACHE`
  2. `$CACHE_DIRECTORY` (systemd `CacheDirectory=`)
  3. `/var/cache/runduct` (root)
  4. `$XDG_CACHE_HOME/runduct` (`~/.cache/runduct`)

```text
<state_root>/runs/<type>@<name>/
├── .slots/slot-<n>.lock           # Kernel flock slots when concurrency is set
├── latest -> <run_id>             # Symlink to most recently started run
└── <run_id>/
    ├── .lock                      # Per-run flock for liveness & safe cleanup
    ├── spec.json | events.jsonl
    ├── logs/<step>.{stdout,stderr}
    ├── work/<step>/               # Ephemeral cwd (auto-cleaned)
    ├── artifacts/<step>/<output>/ # Persisted outputs (symlinked on --resume)
    └── pipes/<step>.<output>      # stream FIFOs

<cache_root>/<type>@<name>/<step>/ # Persistent per-step cache (RUNDUCT_CACHE_DIR)
```

### Directory Retention

- **`work/` (`RUNDUCT_WORK_DIR`)**:
  - Scratch space only—never store outputs you need later.
- **`artifacts/` (`RUNDUCT_OUT*`)**:
  - Archived per run and kept until pruned via `history` or `runduct prune`.
  - Symlinked `--resume` sources are transitively protected while still referenced.
  - `runduct` does not copy final outputs to an external fixed path; export them explicitly in the final step if an external consumer expects one.
- **`cache/` (`RUNDUCT_CACHE_DIR`)**:
  - Shared across runs of the same step for reusable data (models, build caches); never auto-cleaned.

## Isolation (systemd)

Templates in `systemd/` delegate sandboxing to systemd under a dedicated static user (`User=runduct` via `systemd/userdb/`):

- `runduct@.service`: `Type=oneshot` + `NotifyAccess=main` for `simple` / `artifact`.
- `runduct-stream@.service`: `Type=notify` for `stream`.
- `runduct-run-.service.d/`: shared sandbox drop-in for WebUI transient units (`StateDirectory=runduct/%i`, `CacheDirectory=runduct/%i`, `ProtectHome=yes`, `ProtectSystem=strict`, `KillMode=mixed`).

```bash
cp -a systemd/userdb/. /etc/userdb/
systemctl enable --now systemd-userdbd.service
cp systemd/runduct@.service systemd/runduct-stream@.service /etc/systemd/system/
cp -a systemd/runduct-run-.service.d /etc/systemd/system/
# Edit /<path-to>/runduct and /<path-to>/pipelines in the templates
systemctl daemon-reload
systemctl start runduct@artifact@gpu-train.service
```

- **Per-unit customization**:
  - Static units: `systemctl edit <unit>` (`EnvironmentFile=`, `LoadCredential=`, `LoadCredentialEncrypted=`, `ReadWritePaths=`, `PrivateNetwork=yes`).
  - Transient runs: prefix drop-in under `/etc/systemd/system/runduct-run-<kind>-<name>-.service.d/`.
  - **Systemd credentials**: `CREDENTIALS_DIRECTORY` is forwarded to every step automatically, so steps can read secrets directly from `$CREDENTIALS_DIRECTORY/<id>` without granting `User=runduct` access to host secret files (inside an nspawn container, forward credentials via `LoadCredentialEncrypted=` + `--load-credential=<id>:<id>` on `systemd-nspawn@runduct.service` and import them into inner units with `ImportCredential=`).
- **Filesystem permissions**:
  - Keep binaries, venvs, and pipeline directories world-readable/executable (`0755` / `0644`).
  - Place them outside `/home` and `/root` (`ProtectHome=yes`, e.g. `UV_PYTHON_INSTALL_DIR=/opt/python`).
- **Pruning & cleaning**:
  - Declarative auto-prune: set `history: N` in `pipeline.yaml` (applies to CLI, static units, and WebUI).
  - Manual live-safe prune for systemd state (`0700` owned by `runduct`):
    ```bash
    sudo RUNDUCT_STATE=/var/lib/runduct/<id> runduct prune <id> --keep N
    ```
    (Without `RUNDUCT_STATE`, `sudo runduct prune` targets root CLI state under `/var/lib/runduct`.)
  - Full state/cache wipe via `systemctl clean` (refused while the template unit is active; ensure no WebUI transient runs for the same pipeline are active before `--what=state`):
    ```bash
    systemctl clean --what=cache runduct@artifact@gpu-train.service
    systemctl clean --what=state runduct@artifact@gpu-train.service  # or --what=cache,state
    ```
  - Age-based cache expiration (default `14d`): install `systemd/tmpfiles.d/runduct.conf` to `/etc/tmpfiles.d/`.

## WebUI (optional)

Standalone Ludic + HTMX WebUI in `src/web/` (`runduct-web`, requires Python `>= 3.14`), coupled strictly via CLI contracts (`runduct`, `systemd-run`, `systemctl`, `journalctl`):

```bash
pip install -e ./src/web
cp systemd/runduct-web.service /etc/systemd/system/
cp -a systemd/runduct-run-.service.d /etc/systemd/system/
# Edit /<path-to>/runduct-web, /<path-to>/runduct, /<path-to>/pipelines
systemctl daemon-reload && systemctl enable --now runduct-web.service
```

- **State visibility**:
  - Reads systemd-managed state (`RUNDUCT_STATE=/var/lib/runduct/<id>` via `CAP_DAC_READ_SEARCH`).
  - CLI runs only appear if invoked with the same `RUNDUCT_STATE`.
- **Execution model**:
  - Launches each run as an isolated transient unit (`runduct-run-<kind>-<name>-<nonce>.service`) via `systemd-run --system --collect --service-type=notify`.
  - Supports concurrent runs up to `concurrency` and surfaces startup or concurrency-limit errors synchronously.
  - Per-step **Run** passes `--step` / `--resume` directly to `runduct run`.
- **Runtime Env panel**:
  - Interactive key/value editor prefilled with read-only keys and defaults from `pipeline.yaml` `env`.
  - Supports **Add** / **Delete** for custom entries and `\n` / `\\` escape decoding.
  - Blank values are ignored; non-empty values are injected as `RUNDUCT_OVERRIDE_ENV` via `--setenv`.
- **Transport & Basic Auth**:
  - TCP by default (`--host` / `--port`), or Unix domain socket via `--uds <path>` (`RUNDUCT_WEB_UDS`) to keep the control plane off TCP and grant access selectively via systemd `InaccessiblePaths=` / `BindPaths=` or a reverse proxy / `systemd-socket-proxyd`.
  - Optional HTTP Basic Auth protecting both UI and `/api/*`, configured with a single-line `user:password` value (UTF-8, optional trailing newline; password may contain `:`) via (highest to lowest): `--auth-file` (`RUNDUCT_WEB_AUTH_FILE`), `RUNDUCT_WEB_AUTH`, or systemd credential **`runduct-web-auth`** (`$CREDENTIALS_DIRECTORY/runduct-web-auth`, auto-imported by `runduct-web.service` when present):
    - **Systemd credential (recommended)**:
      - Host (`systemctl edit runduct-web.service`): add `LoadCredentialEncrypted=runduct-web-auth:/etc/credstore.encrypted/runduct-web-auth` (no `ExecStart=` override needed).
      - Nspawn container (`systemd/systemd-nspawn@runduct.service.d/10-credential.conf`): copy the drop-in to `/etc/systemd/system/` (combines `LoadCredentialEncrypted=runduct-web-auth:...` with `--load-credential=runduct-web-auth:runduct-web-auth` on `systemd-nspawn`, since nspawn only forwards credentials explicitly named via `--load-credential=`). Host PID 1 decrypts the credential and nspawn forwards it into the read-only container's `/run/host/credentials/`.
    - **Plaintext file (`--auth-file` / `RUNDUCT_WEB_AUTH_FILE`)**: pass a path directly on the host, or bind-mount a file into the nspawn container via `BindReadOnly=/etc/runduct/web.auth:/etc/runduct/web.auth:rootidmap` and point `RUNDUCT_WEB_AUTH_FILE` to it.
- **REST API** (opt-in via `--enable-api` or `RUNDUCT_WEB_ENABLE_API=1`, served on the same socket):
  - `GET /api/pipelines`, `GET /api/pipelines/{id}`
  - `POST /api/pipelines/{id}/run` (JSON `{env, step, resume}`; `202` accepted / `409` concurrency limit)
  - `POST /api/pipelines/{id}/stop` (optional JSON `{unit}`)
  - `GET /api/pipelines/{id}/runs`, `GET /api/pipelines/{id}/runs/{run_id}`
  - `GET /api/pipelines/{id}/runs/{run_id}/steps/{step}/logs`

## Container (mkosi / nspawn)

Build an immutable read-only EROFS DDI container (`runduct` + `runduct-web` + dedicated container `systemd` PID 1) via `mkosi`:

```bash
mkosi build
# Optional composable tool profiles (git, uv, make, mkosi):
# mkosi --profile=git,uv,make,mkosi build
importctl -m import-raw --read-only ./mkosi.output/runduct_0.1.0.raw runduct
cp systemd/runduct.nspawn /etc/systemd/nspawn/runduct.nspawn
# Edit /<path-to>/pipelines in /etc/systemd/nspawn/runduct.nspawn
mkdir -p /var/lib/runduct /var/cache/runduct
machinectl enable --now runduct
```

- **Base requirement**:
  - A distribution providing Python `>= 3.14` (e.g. Fedora 43+, Debian testing, Arch).
- **Optional profiles** (`mkosi.profiles/`):
  - `git`: `git` + SSH client.
  - `uv`: standalone `uv` / `uvx` in `/usr/local/bin`.
  - `make`: GNU Make.
  - `mkosi`: `mkosi` + distro package manager & disk tools for ToolsTree/image builds (point `WorkspaceDirectory` / `CacheDirectory` to `$XDG_CACHE_HOME` so builds use disk instead of `/var` tmpfs).
- **Storage & user isolation**:
  - Runs with `PrivateUsers=pick` and `Volatile=state` (immutable read-only EROFS `/` + writable `/var` tmpfs).
  - Pipelines are mounted read-only at `/pipelines`.
  - State and cache persist via `Bind=/var/lib/runduct:/var/lib/runduct:idmap` and `Bind=/var/cache/runduct:/var/cache/runduct:idmap`.
  - Container units run under static user `runduct` via `sysusers.d`, so directories live directly under `/var/{lib,cache}/runduct/%i`.
- **Host inspection**:
  - `systemctl -M runduct status runduct-web.service`
  - `journalctl -M runduct`

## Export final artifacts

`runduct` keeps `artifacts/` scoped to each `run_id` (`simple` and `stream` has no `RUNDUCT_OUT` at all). When an external consumer expects outputs at a stable path—or when a `stream` sink produces files—export them explicitly from the final step:

- **Remote export** (no extra filesystem permissions needed):
  - Upload directly from the final step (e.g. object storage, registry, SSH/rsync).
- **Local export under systemd (`ReadWritePaths=`)**:
  - Because units run with `ProtectSystem=strict`, grant write access to a dedicated export directory via a drop-in:
    - Static unit: `systemctl edit runduct@<type>@<name>.service`
    - WebUI transient unit: `/etc/systemd/system/runduct-run-<kind>-<name>-.service.d/20-export.conf`
    ```ini
    [Service]
    ReadWritePaths=/srv/runduct-exports
    ```
  - Ensure the directory is owned by (or writable by) `User=runduct`.
- **Local export from the nspawn container (`Bind=` + `ReadWritePaths=`)**:
  - Because the container uses `Volatile=state` and `PrivateUsers=pick`, add an idmapped bind mount under `[Files]` in `/etc/systemd/nspawn/runduct.nspawn`:
    ```ini
    [Files]
    Bind=/srv/runduct-exports:/exports:idmap
    ```
  - Pair it with `ReadWritePaths=/exports` in the service drop-in inside the container so the final step can write to `/exports` and expose outputs directly on the host.
- **Operational notes**:
  - For `artifact` pipelines, writing the final output to `$RUNDUCT_OUT` is fine for per-run archival and `--resume`, **but** it is poorly suited as an external consumer endpoint:
    - Paths are scoped by `<run_id>`, and the `latest` symlink tracks the most recently *started* run (which may be running or failed), not the last *succeeded* run.
    - State directories under systemd are `0700` owned by `runduct` and subject to `history` / `runduct prune` rotation.
  - Avoid treating `RUNDUCT_CACHE_DIR` as permanent artifact storage—`systemctl clean --what=cache` and `tmpfiles.d` may purge it at any time.

