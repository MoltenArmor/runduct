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

Requires Python `>= 3.15` and POSIX (Linux / macOS).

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
max_workers: 4           # simple/dag only (default: 4)
fail_fast: true          # default: true
env:
  KEY: value

steps:
  01_split:
    outputs: [left, right]
    timeout: 60
    retries: 1           # simple/dag only
  02_left:
    inputs: { src: 01_split.left }
    outputs: [res]
  03_merge:
    inputs: { a: 02_left.res, b: 01_split.right }
```

- `inputs` implicitly add upstream dependencies (`needs`).
- `simple` forbids `inputs`/`outputs`; `stream` forbids `needs`, `retries > 0`, unconsumed outputs, and fan-out on the same port.

## Environment

All steps receive `RUNDUCT_PIPELINE`, `RUNDUCT_RUN_ID`, `RUNDUCT_STEP`, `RUNDUCT_RUN_DIR`. Port names are uppercased with `-` -> `_`:

- `dag`: `RUNDUCT_OUT_<PORT>` / `RUNDUCT_IN_<PORT>` (plus `RUNDUCT_OUT` / `RUNDUCT_IN` for `default`)
- `stream`: `default -> default` wires `stdout -> stdin`; named FIFOs expose `RUNDUCT_PIPE_OUT_<PORT>` / `RUNDUCT_PIPE_IN_<PORT>` (plus `RUNDUCT_PIPE_OUT` / `RUNDUCT_PIPE_IN` for `default`)

## CLI

Every subcommand supports `--json` (`run --json` streams JSON Lines).

```bash
runduct list [root] [--json]
runduct inspect <pipeline_dir> [--json]
runduct run <pipeline_dir> [--json] [--resume <run_id|latest>]
runduct runs <pipeline_dir | type@name> [--json]
```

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
