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

### `simple` Example (Control-Flow DAG via `needs`)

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

### `artifact` Example (Data-Flow DAG via `outputs` / `inputs`)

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
   - `XDG_*` and systemd `*_DIRECTORY` (including `CREDENTIALS_DIRECTORY`)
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
runduct run <pipeline_dir> [--json | --no-capture] [--resume <run_id|latest>] [--step STEP] [--env KEY=VALUE ...]
runduct runs <pipeline_dir | type@name> [--json]
runduct show <pipeline_dir | type@name> [run_id] [--json]
runduct prune <pipeline_dir | type@name> [--keep N] [--json]
```

- **`--no-capture`** (mutually exclusive with `--json`):
  - Lets step `stdout`/`stderr` inherit parent stdio instead of writing `logs/<step>.{stdout,stderr}` (used by static systemd templates to stream directly to journald).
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
- **Exit codes**:
  - `0`: succeeded.
  - `1`: pipeline run started and failed (step error or timeout).
  - `2`: invalid CLI usage, config/YAML error, missing entrypoint, or permission error.
  - `75` (`EX_TEMPFAIL`): rejected because `concurrency` limit is reached.

## State & Cache

### Directory Resolution Precedence

- **State root** (highest to lowest):
  1. `$RUNDUCT_STATE`
  2. `$STATE_DIRECTORY` (systemd `StateDirectory=`)
  3. `/var/lib/runduct` (root)
  4. `$XDG_STATE_HOME/runduct` (`~/.local/state/runduct`)
- **Cache root** (highest to lowest):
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
    ├── spec.json | env.json | events.jsonl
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

### Units & Setup

Templates in `systemd/` delegate sandboxing to systemd under a dedicated static user (`User=runduct` via `systemd/userdb/`):

- `runduct@.service`: `Type=oneshot` + `NotifyAccess=main` for `simple` / `artifact`.
- `runduct-stream@.service`: `Type=notify` + `Restart=on-failure` (`RestartPreventExitStatus=2 75`) for `stream`.
- `runduct-run-.service.d/`: shared sandbox drop-in for WebUI transient units (`User=runduct`, `ProtectHome=yes`, `ProtectSystem=strict`, `InaccessiblePaths=-/run/runduct-api`, `KillMode=mixed`).
- `runduct-run-stream-.service.d/`: default auto-restart drop-in for WebUI `stream` transient units (`Restart=on-failure`, `RestartSec=5s`, `RestartPreventExitStatus=2 75`; override per pipeline with `Restart=no` if needed).

```bash
cp -a systemd/userdb/. /etc/userdb/
systemctl enable --now systemd-userdbd.service
cp systemd/runduct@.service systemd/runduct-stream@.service /etc/systemd/system/
cp -a systemd/runduct-run-.service.d systemd/runduct-run-stream-.service.d /etc/systemd/system/
# Edit /<path-to>/runduct and /<path-to>/pipelines in the templates
systemctl daemon-reload
systemctl start runduct@artifact@gpu-train.service
```

### Per-Unit Customization

- **Static units**:
  - Run `systemctl edit runduct@<type>@<name>.service` (or `runduct-stream@...`) to add `EnvironmentFile=`, `LoadCredentialEncrypted=`, `ReadWritePaths=`, `PrivateNetwork=yes`, etc.
- **WebUI transient units**:
  - Create prefix drop-ins under `/etc/systemd/system/runduct-run-<kind>-<name>-.service.d/` (matches every `runduct-run-<kind>-<name>-<nonce>.service` instance).
- **Filesystem permissions**:
  - Keep binaries, venvs, and pipeline directories world-readable/executable (`0755` / `0644`).
  - Place them outside `/home` and `/root` (`ProtectHome=yes`, e.g. `UV_PYTHON_INSTALL_DIR=/opt/python`).

### Systemd Credentials for Steps

`CREDENTIALS_DIRECTORY` is forwarded to every step automatically (in `BASE_ENV_KEYS`). systemd exposes each credential as a `0400` read-only file owned by the service user, so steps can consume secrets directly as POSIX files without passing them through `pipeline.yaml`, `spec.json`, `events.jsonl`, or `/proc/*/environ`—a natural fit for tools like Ansible (`0400` satisfies OpenSSH key checks, and non-executable vault password files work out of the box):

```bash
TOKEN=$(cat "$CREDENTIALS_DIRECTORY/api-token")
ssh -i "$CREDENTIALS_DIRECTORY/deploy-key" user@host ...
ansible-playbook site.yml \
  --private-key "$CREDENTIALS_DIRECTORY/deploy-key" \
  --vault-password-file "$CREDENTIALS_DIRECTORY/vault-pass"
```

- **Host deployment** (per-pipeline isolation out of the box):
  - Encrypt on the host (`0600 root:root`, no permissions needed for `User=runduct`):
    ```bash
    printf 's3cr3t' | sudo systemd-creds encrypt --name=api-token - /etc/credstore.encrypted/api-token
    ```
  - Attach only to the target pipeline unit:
    - Static unit (`systemctl edit runduct@artifact@gpu-train.service`):
      ```ini
      [Service]
      LoadCredentialEncrypted=api-token:/etc/credstore.encrypted/api-token
      ```
    - WebUI transient unit (`/etc/systemd/system/runduct-run-artifact-gpu-train-.service.d/20-cred.conf`): same `[Service]` snippet.
- **Nspawn immutable container deployment**:
  1. **Host -> container PID 1**: add both `LoadCredentialEncrypted=<id>:/etc/credstore.encrypted/<id>` and `--load-credential=<id>:<id>` to `systemd-nspawn@runduct.service.d/10-credential.conf` so host PID 1 decrypts the secret and nspawn exposes it in container `/run/host/credentials/` (verify inside the container via `systemd-creds --system list`).
  2. **Container PID 1 -> target pipeline unit**: `runduct-web-auth` stays isolated from step processes. Inject a per-pipeline drop-in into the container without modifying the image by passing `--load-credential=systemd.unit-dropin.<unit>~20-cred:/etc/runduct/20-cred.conf` on `systemd-nspawn` (containing `[Service]\nLoadCredential=<id>`, where `<unit>` is e.g. `runduct-run-<kind>-<name>-.service`), or by baking a scoped drop-in into a custom image.

### Storage Maintenance

- **Declarative auto-prune**:
  - Set `history: N` in `pipeline.yaml` (applies to CLI, static units, and WebUI).
- **Manual live-safe prune** (systemd state is `0700` owned by `runduct`):
  ```bash
  sudo RUNDUCT_STATE=/var/lib/runduct/<id> runduct prune <id> --keep N
  ```
  - Without `RUNDUCT_STATE`, `sudo runduct prune` targets root CLI state under `/var/lib/runduct`.
- **Full wipe via `systemctl clean`**:
  - Refused while the template unit is active; ensure no WebUI transient runs for the same pipeline are active before `--what=state`:
    ```bash
    systemctl clean --what=cache runduct@artifact@gpu-train.service
    systemctl clean --what=state runduct@artifact@gpu-train.service  # or --what=cache,state
    ```
- **Age-based cache expiration** (default `14d`):
  - Install `systemd/tmpfiles.d/runduct.conf` to `/etc/tmpfiles.d/`.

## WebUI & REST API (optional)

Stateless Ludic + HTMX WebUI and internal JSON REST API in `src/web/` (`runduct-web`, requires Python `>= 3.14`), coupled strictly via CLI contracts (`runduct`, `systemd-run`, `systemctl`, `journalctl`).

Exposes two zero-arg ASGI factories (`runduct_web.app:AppFactory.create_web` for WebUI, `runduct_web.app:AppFactory.create_api` for REST API) configured purely via environment variables (`RUNDUCT_PIPELINES_DIR`, `RUNDUCT_BIN`, `RUNDUCT_STATE_BASE`) — no custom server wrapper or CLI, runnable directly under any ASGI server (`uvicorn --factory ... --fd 3`, `hypercorn -b fd://3`, `granian --interface asgi --factory`, etc.).

### Setup & Execution Model

```bash
pip install -e ./src/web
cp systemd/runduct-web.{socket,service} systemd/runduct-api.{socket,service} /etc/systemd/system/
cp -a systemd/runduct-run-.service.d systemd/runduct-run-stream-.service.d /etc/systemd/system/
# Edit /<path-to>/uvicorn, /<path-to>/runduct, /<path-to>/pipelines
systemctl daemon-reload
systemctl enable --now runduct-web.socket runduct-api.socket
```

- **Native systemd socket activation (fd 3)**:
  - `runduct-web.socket` + `runduct-web.service`: TCP WebUI (optional HTTP Basic Auth), activated on first connection via `--fd 3`.
  - `runduct-api.socket` + `runduct-api.service`: UDS REST API (`/run/runduct-api/api.sock`, `AF_UNIX`-only, unauthenticated), activated on first connection via `--fd 3`.
  - Socket binding, permissions, cleanup (`RemoveOnStop=yes`), and process lifecycle live entirely in PID 1.
- **State visibility**:
  - Reads systemd-managed state (`RUNDUCT_STATE=/var/lib/runduct/<id>` via `CAP_DAC_READ_SEARCH`).
  - CLI runs only appear if invoked with the same `RUNDUCT_STATE`.
- **Transient unit execution**:
  - Launches each run as an isolated transient unit (`runduct-run-<kind>-<name>-<nonce>.service`) via `systemd-run --system --collect --service-type=notify`.
  - Supports concurrent runs up to `concurrency` and surfaces startup or concurrency-limit errors synchronously.
  - Per-step **Run** passes `--step` / `--resume` directly to `runduct run`.

### Runtime Env Panel

- Prefilled with read-only keys and literal defaults from `pipeline.yaml` `env`.
- Supports **Add** / **Delete** for custom entries and `\n` / `\\` escape decoding.
- Blank values are ignored; non-empty values are injected as `RUNDUCT_OVERRIDE_ENV` via `--setenv`.

### Transport & Basic Auth

- **Two independent socket-activated services**:
  - **`runduct-web.{socket,service}` (TCP)**: serves **only** the HTMX WebUI (never `/api/*`), with optional HTTP Basic Auth.
  - **`runduct-api.{socket,service}` (UDS)**: serves **only** the internal JSON REST API (`/api/*`) with **no** HTTP auth and `RestrictAddressFamilies=AF_UNIX`; access control is delegated strictly to OS primitives (socket permissions + systemd mount namespaces).
- **HTTP Basic Auth** (optional; loaded by `AppFactory.create_web` / `runduct-web.service` only):
  - **Format**: single-line `user:password` (UTF-8, optional trailing newline; password may contain `:`).
  - **Precedence** (highest to lowest):
    1. `RUNDUCT_WEB_AUTH_FILE`
    2. `RUNDUCT_WEB_AUTH` (mutually exclusive with `RUNDUCT_WEB_AUTH_FILE`)
    3. Systemd credential **`runduct-web-auth`** (`$CREDENTIALS_DIRECTORY/runduct-web-auth`, auto-loaded by `runduct-web.service` when present)
  - **Systemd credential (recommended)**:
    - **Host** (`systemctl edit runduct-web.service`): add `LoadCredentialEncrypted=runduct-web-auth:/etc/credstore.encrypted/runduct-web-auth` (no `ExecStart=` override needed).
    - **Nspawn container** (`systemd/systemd-nspawn@runduct.service.d/10-credential.conf`): copy the drop-in to `/etc/systemd/system/` (combines `LoadCredentialEncrypted=runduct-web-auth:...` with `--load-credential=runduct-web-auth:runduct-web-auth`, since nspawn only forwards credentials explicitly named via `--load-credential=`). Host PID 1 decrypts the credential and nspawn forwards it to container `/run/host/credentials/`, where `runduct-web.service` consumes it via `LoadCredential=runduct-web-auth`.
  - **Plaintext file (`RUNDUCT_WEB_AUTH_FILE`)**:
    - On the host, set `Environment=RUNDUCT_WEB_AUTH_FILE=/path/to/web.auth` via a drop-in.
    - In an nspawn container, bind-mount the file via `BindReadOnly=/etc/runduct/web.auth:/etc/runduct/web.auth:rootidmap` and point `RUNDUCT_WEB_AUTH_FILE` to it.

### Internal REST API (UDS)

Served by `runduct-api.socket` / `runduct-api.service` at `/run/runduct-api/api.sock`:

- **Access control (default-deny for steps)**:
  - `runduct-api.socket` creates `/run/runduct-api/api.sock` with `DirectoryMode=0755`, `SocketGroup=runduct`, `SocketMode=0660` (only `root` and group `runduct` can connect).
  - All pipeline units (`runduct-run-.service.d/10-runduct.conf`, `runduct@.service`, `runduct-stream@.service`) set `InaccessiblePaths=-/run/runduct-api`, so ordinary steps cannot see or connect to the socket.
  - To let a trusted orchestrator pipeline trigger other pipelines with zero hardcoded credentials, clear `InaccessiblePaths=` via a per-pipeline drop-in:
    ```ini
    [Service]
    InaccessiblePaths=
    ```
    - **Host**: place it under `/etc/systemd/system/runduct-run-stream-auto-ci-.service.d/20-api.conf` (WebUI transient runs) or `runduct-stream@stream@auto-ci.service.d/20-api.conf` (static template).
    - **Nspawn container**: store the snippet on the host (e.g. `/etc/runduct/auto-ci-api.conf`) and append `--load-credential=systemd.unit-dropin.<unit>~20-api:/etc/runduct/auto-ci-api.conf` to `ExecStart=` in `systemd-nspawn@runduct.service.d/10-credential.conf` (where `<unit>` is `runduct-run-stream-auto-ci-.service` or `runduct-stream@stream@auto-ci.service`). Container PID 1 loads `systemd.unit-dropin.<unit>~<name>` automatically as `<unit>.d/<name>.conf`.
    - Its steps can then call `curl --unix-socket /run/runduct-api/api.sock http://localhost/api/pipelines/<id>/run -X POST`.
- **External exposure**:
  - Place a reverse proxy or `systemd-socket-proxyd` in front of the UDS with your own authentication/TLS boundary.
  - Alternatively, override `runduct-api.socket` to listen on TCP (warning: `AppFactory.create_api` has no HTTP auth):
    - Clear and re-set `ListenStream=` to a TCP address in a `runduct-api.socket` drop-in, and widen `RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6` in a `runduct-api.service` drop-in.
- **Endpoints**:
  - `GET /api/pipelines`
  - `GET /api/pipelines/{id}`
  - `POST /api/pipelines/{id}/run` (JSON `{env, step, resume}`; `202` accepted / `409` concurrency limit)
  - `POST /api/pipelines/{id}/stop` (optional JSON `{unit}`)
  - `GET /api/pipelines/{id}/runs`
  - `GET /api/pipelines/{id}/runs/{run_id}`
  - `GET /api/pipelines/{id}/runs/{run_id}/steps/{step}/logs`

## Container (mkosi / nspawn)

Build an immutable read-only EROFS DDI container (`runduct` + `runduct-web` + dedicated container `systemd` PID 1) via `mkosi`:

```bash
mkosi build
# Optional composable tool profiles (git, uv, make, mkosi, ansible):
# mkosi --profile=git,uv,make,mkosi,ansible build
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
  - `ansible`: `ansible-core` + `rsync` + `sshpass` + SSH client (set `ANSIBLE_LOCAL_TEMP="$RUNDUCT_WORK_DIR/.ansible-tmp"` and `ANSIBLE_HOME="$RUNDUCT_CACHE_DIR/.ansible"` under `ProtectHome=yes`).
- **Storage & user isolation**:
  - Runs with `PrivateUsers=pick` and `Volatile=state` (immutable read-only EROFS `/` + writable `/var` tmpfs).
  - Pipelines are mounted read-only at `/pipelines`.
  - State and cache persist via `Bind=/var/lib/runduct:/var/lib/runduct:idmap` and `Bind=/var/cache/runduct:/var/cache/runduct:idmap`.
  - Container units run under static user `runduct` via `sysusers.d`, so directories live directly under `/var/{lib,cache}/runduct/%i`.
- **Host inspection**:
  - `systemctl -M runduct status runduct-web.socket runduct-api.socket`
  - `journalctl -M runduct`

## Exporting Final Artifacts

`runduct` keeps `artifacts/` scoped to each `run_id` (`simple` and `stream` have no `RUNDUCT_OUT` at all). When an external consumer expects outputs at a stable path—or when a `stream` sink produces files—export them explicitly from the final step:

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
- **Local export from an nspawn container (`Bind=` + `ReadWritePaths=`)**:
  - Because the container uses `Volatile=state` and `PrivateUsers=pick`, add an idmapped bind mount under `[Files]` in `/etc/systemd/nspawn/runduct.nspawn`:
    ```ini
    [Files]
    Bind=/srv/runduct-exports:/exports:idmap
    ```
  - Pair it with a `ReadWritePaths=/exports` drop-in for the target unit—either injected without rebuilding the image via `--load-credential=systemd.unit-dropin.<unit>~20-export:/etc/runduct/20-export.conf` on `systemd-nspawn` or baked into a custom image—so the final step can write to `/exports` and expose outputs directly on the host.
- **Operational notes**:
  - For `artifact` pipelines, writing the final output to `$RUNDUCT_OUT` is fine for per-run archival and `--resume`, **but** it is poorly suited as an external consumer endpoint:
    - Paths are scoped by `<run_id>`, and the `latest` symlink tracks the most recently *started* run (which may be running or failed), not the last *succeeded* run.
    - State directories under systemd are `0700` owned by `runduct` and subject to `history` / `runduct prune` rotation.
  - Avoid treating `RUNDUCT_CACHE_DIR` as permanent artifact storage—`systemctl clean --what=cache` and `tmpfiles.d` may purge it at any time.
