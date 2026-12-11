# runduct

A minimal **dumb-executor** pipeline runner built directly on OS primitives.

## Models

Encoded in the pipeline directory name as `<type>@<name>`:

| Type | Model | Channel | Lifecycle | Resume |
| :--- | :--- | :--- | :--- | :--- |
| `simple` | Control flow (`&&`) | Exit codes only | Sequential / DAG | No |
| `dag` | Store-and-Forward | Isolated artifact dirs | Sequential / DAG | Yes (`--resume`) |
| `stream` | Cut-Through | `os.pipe()` & `mkfifo()` | All concurrent | No |

## Install

Requires Python `>= 3.12` and POSIX (Linux / macOS).

```bash
pip install -e .
```

## Layout

```text
<type>@<name>/
├── pipeline.yaml        # Optional; omitted -> lexicographical chain
├── 01_first/run         # Executable (chmod +x)
├── 02_second/run
└── _shared/             # Leading '.' or '_' ignored
```

Without `pipeline.yaml`, steps chain lexicographically:
- `simple`: `01 -> 02 -> ...`
- `dag`: `default` artifact dir chained (`RUNDUCT_OUT` -> `RUNDUCT_IN`)
- `stream`: concurrent `default` pipe chained (`stdout` -> `stdin`)

Optional `pipeline.yaml`:

```yaml
description: Example pipeline  # Optional human-readable description
max_workers: 4           # simple/dag only (default: 4)
fail_fast: true          # default: true
env:                     # Applied in order: str forwards from host, mapping sets value
  - LOG_LEVEL: info
  - LOG_LEVEL            # Override from host if present (value not persisted)

steps:
  01_split:
    outputs: [left, right]
    env:
      - API_TOKEN
      - MODE: fast
    timeout: 60
    retries: 1           # simple/dag only
  02_left:
    inputs: { src: 01_split.left }    # {<port>: <step>.<output>}
    outputs: [res]
  03_merge:
    inputs: { a: 02_left.res, b: 01_split.right }
```

- `inputs` implicitly add upstream dependencies (`needs`).
- `simple` forbids `inputs`/`outputs`; `stream` forbids `needs`, `retries > 0`, unconsumed outputs, and fan-out on the same port.

## Environment

Steps inherit only a minimal host baseline (`PATH`, `HOME`, `USER`, `LOGNAME`, `LANG`, `LC_ALL`, `LC_CTYPE`, `TMPDIR`, `TZ`, `TERM`). Pipeline and step `env` lists are evaluated in order (`str` forwards from host without persisting its value; `{KEY: value}` sets a literal value), followed by CLI `--env KEY=VALUE` runtime overrides (only injected key names are logged in `events.jsonl`; values are never persisted), and finally `RUNDUCT_*`.

All steps receive `RUNDUCT_PIPELINE`, `RUNDUCT_RUN_ID`, `RUNDUCT_STEP`, `RUNDUCT_RUN_DIR`. Port names are uppercased with `-` -> `_`:

- `dag`: `RUNDUCT_OUT_<PORT>` / `RUNDUCT_IN_<PORT>` (plus `RUNDUCT_OUT` / `RUNDUCT_IN` for `default`)
- `stream`: `default -> default` wires `stdout -> stdin`; named FIFOs expose `RUNDUCT_PIPE_OUT_<PORT>` / `RUNDUCT_PIPE_IN_<PORT>` (plus `RUNDUCT_PIPE_OUT` / `RUNDUCT_PIPE_IN` for `default`)

## CLI

Every subcommand supports `--json` (`run --json` streams JSON Lines).

```bash
runduct list [root] [--json]
runduct inspect <pipeline_dir> [--json]
runduct run <pipeline_dir> [--json] [--resume <run_id|latest>] [--step STEP] [--env KEY=VALUE ...]
runduct runs <pipeline_dir | type@name> [--json]
```

- `--step STEP` (`simple` / `dag` only): execute a single step in isolation. On `dag`, steps with upstream `inputs` require `--resume <run_id|latest>`; unaffected reusable steps are symlinked as `cached` while descendants of `STEP` are invalidated.
- `--env KEY=VALUE` (repeatable): inject runtime environment overrides without declaring them in `pipeline.yaml`. Applies to the target `--step` or the entire pipeline.

## State

Root precedence: `$RUNDUCT_STATE` > `/var/lib/runduct` (root) > `$XDG_STATE_HOME/runduct` (`~/.local/state/runduct`).

```text
<state_root>/runs/<type>@<name>/<run_id>/
├── spec.json            # Frozen resolved spec
├── events.jsonl         # Append-only lifecycle events
├── logs/<step>.{stdout,stderr}
├── artifacts/           # dag: <step>/<output>/ (symlinks on --resume)
└── pipes/               # stream: <step>.<output> FIFOs
```

## Isolation (systemd)

`runduct` does not implement an in-process sandbox. On Linux, delegate identity, filesystem, and cgroup boundaries to systemd using the provided templates in `systemd/`:

- `systemd/runduct@.service` — oneshot template for `simple@*` and `dag@*` pipelines
- `systemd/runduct-stream@.service` — long-running template for unbounded `stream@*` pipelines

Each instance runs with `DynamicUser=yes`, `StateDirectory=runduct/%i`, `UMask=0077`, `ProtectHome=yes`, `KillMode=mixed`, and kernel filesystem/capability/syscall hardening:

```bash
sudo cp systemd/runduct@.service systemd/runduct-stream@.service /etc/systemd/system/
# Edit /path-to/runduct and /path-to/pipelines in the installed templates
sudo systemctl daemon-reload

sudo systemctl start runduct@dag@gpu-train.service
sudo systemctl enable --now runduct-stream@stream@heartbeat.service
```

Inject secrets or extra permissions per pipeline via drop-ins (`systemctl edit <unit>`) using `EnvironmentFile=` / `LoadCredential=`, `ReadWritePaths=`, or `PrivateNetwork=yes`.

Deployment notes:
- `ProtectSystem=strict` makes `/` read-only while still allowing execution from `/opt` or `/usr/local`; ensure installed binaries, venvs, and pipeline directories are world-readable/executable (`0755`/`0644`) for `DynamicUser=yes`.
- `ProtectHome=yes` blocks `/home` and `/root` — avoid symlinking `.venv` Python interpreters into `/home` or `/root` (e.g., set `UV_PYTHON_INSTALL_DIR=/opt/python` when provisioning under `/opt`).
- Each unit sets `Environment=RUNDUCT_STATE=%S/runduct/%i` to bridge systemd's `StateDirectory=runduct/%i` (`/var/lib/runduct/<id>` -> `/var/lib/private/runduct/<id>`) into `runduct`.

## WebUI (optional)

An independent, zero-coupling Ludic + HTMX WebUI lives under `web/` (`runduct-web`, requires Python `>= 3.14` due to `ludic`) and interacts with `runduct`, `systemctl --system`, and `journalctl --system` strictly via CLI contracts.

```bash
pip install -e ./web
sudo cp systemd/runduct-web.service /etc/systemd/system/
# Edit /path-to/runduct-web, /path-to/runduct, and /path-to/pipelines
sudo systemctl daemon-reload
sudo systemctl enable --now runduct-web.service
```

Run history lookup in `runduct-web` targets systemd-managed private state only (`RUNDUCT_STATE=<state_base>/<pipeline_id>`, defaulting to `/var/lib/runduct/<id>` which symlinks to `/var/lib/private/runduct/<id>`, read read-only via `CAP_DAC_READ_SEARCH`).

Runs executed directly via CLI use `/var/lib/runduct` (root) or `~/.local/state/runduct` (non-root) and will not appear in the WebUI unless invoked with `RUNDUCT_STATE=/var/lib/runduct/<id>`.

Runtime overrides from the WebUI (the **Env** dialog button next to **Refresh** and per-step **Run** buttons on `simple`/`dag` cards) pass one-shot `RUNDUCT_OVERRIDE_{STEP,RESUME,ENV}` variables via a `0600` file under `/run/runduct/envs/override-<id>.env` (`EnvironmentFile=-` in the systemd templates, cleaned up automatically on exit by `ExecStopPost=+-rm -f`).

## Tips

### Auto-prune old runs via systemd drop-in

`runduct` keeps historical runs under `runs/<id>/<run_id>` by default. To automatically retain only the most recent runs (e.g., keep the 3 latest previous runs before each execution), add a drop-in with `sudo systemctl edit runduct@<id>.service` (or `runduct@.service` to apply globally):

```ini
[Service]
ExecStartPre=-|ls -1t "%S/runduct/%i/runs/%i" | tail -n +4 | xargs -r -I {} rm -rf -- "%S/runduct/%i/runs/%i/{}"
```

- Leading `-` ignores non-zero exit status on the very first run before `runs/%i` exists.
- Leading `|` (systemd `>= 258`) invokes the command via the system shell (`-c`); on older systemd versions, wrap the command in `/bin/sh -c '...'`.
- Adjust `tail -n +4` (`+N` keeps `N - 1` previous runs) as needed; if you rely on `--resume`, keep at least 1 previous run.



