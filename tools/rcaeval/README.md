# RCAEval tooling

This directory contains the versioned evaluation protocol and the small
repository-level entry points used to run FaultLens against RCAEval. The
FaultLens implementation and its read-only evaluator tools remain in
`src/faultlens/rcaeval_*.py`; this directory is for orchestration and protocol
artifacts, not application runtime code.

## Filesystem contract

```text
D:/Repo/RCAEval/                         # independent upstream checkout
└─ datasets/                             # source data; never copied to worktrees

D:/Repo/FaultLens/                       # canonical `main` checkout
└─ .local/eval/                          # ignored, shared local evaluator state
   ├─ data/rcaeval/                      # private freeze, answers and anonymous exports
   └─ runs/rcaeval/                      # logs and result summaries, one run per directory
```

The default locations are resolved by `faultlens.rcaeval_paths` rather than
hard-coded in a runner. A feature worktree runs its own checked-out code, but
all local evaluator data and output go to the canonical `main` worktree. Use
these overrides only when an isolated acceptance environment is intentional:

- `FAULTLENS_CANONICAL_ROOT`: explicit canonical FaultLens checkout.
- `FAULTLENS_EVAL_HOME`: explicit ignored evaluator home; defaults to
  `<canonical-root>/.local/eval`.
- `RCAEVAL_ROOT`: explicit upstream RCAEval checkout; defaults to the sibling
  `<canonical-root-parent>/RCAEval`.
- `RCAEVAL_DATASET_ROOT`: explicit dataset directory; defaults to
  `RCAEVAL_ROOT/datasets`.

No dataset, private answer, run log, model credential, or generated result
belongs in Git. `.local/` is already ignored by the repository. The tracked
split below contains only anonymous case IDs and public provenance; changing
it requires a new split version and a review of the leakage boundary.

## Tracked protocol

- `splits/re2-ob-v2.json` is the fixed FaultLens RE2-OB development/validation/
  test split and six-case development smoke selection.
- The private freeze must remain in `.local/eval/data/rcaeval`, with its
  integrity metadata and answers outside the Agent-visible case export.
- Anonymous exports supplied to a Worker must contain only the case telemetry
  and anonymous `task.json`; do not expose the parent freeze directory.

## Running the existing evaluator

The package entry points are the supported low-level commands:

```text
faultlens-rcaeval-run --split tools/rcaeval/splits/re2-ob-v2.json \
  --exports .local/eval/data/rcaeval/re2-ob-v3/exports

faultlens-rcaeval-baseline --split tools/rcaeval/splits/re2-ob-v2.json \
  --answers .local/eval/data/rcaeval/re2-ob-v3/answers.smoke.private.jsonl \
  --output .local/eval/runs/rcaeval/<run-id>/baseline.json
```

The runner validates the six frozen anonymous exports without making model
calls unless `--run-workers --exclusive-worker-confirmed` is supplied. Real
model runs must be explicitly bounded and recorded in a fresh
`.local/eval/runs/rcaeval/<run-id>` directory. Do not reuse or overwrite a
previous run directory.

## One-case live diagnostic

`run_diagnostic_case.py` is the reusable, one-case diagnostic entry point. It
uses the tracked six-case development selection, the canonical private export
root, an isolated database DSN (`FAULTLENS_EVAL_DATABASE_DSN`), a configured
model environment file, and the configured tokenizer. It requires explicit
`--run-live-model` acknowledgement before creating/migrating the database or
starting the local API; it can make bounded real model calls (up to 31
budgeted calls for the selected case), so do not run it as a routine test.
Each run requires a fresh name beginning with `rcaeval-` and creates its own
ignored directory; old runs are never reused. The script retains the currently
verified DeepSeek model profile and expects its model environment file and
tokenizer to be configured locally. Do not place credentials in CLI arguments.

From the repository root, using the supported Conda interpreter, configure the
private inputs first (the DSN and model env file must not be committed):

```powershell
$py = 'D:\app\Anaconda3\envs\faultlens\python.exe'
$env:FAULTLENS_EVAL_DATABASE_DSN = '<isolated-evaluation-dsn>'
$env:FAULTLENS_MODEL_ENV_FILE = 'D:\Repo\FaultLens\.env.real-model'
$env:FAULTLENS_TOKENIZER_PATH = 'D:\Repo\FaultLens\.local\deepseek-v41'
$env:RCAEVAL_DEPS = 'D:\Repo\RCAEval'
```

Validate the six anonymous exports without starting Workers or making model/API
calls:

```powershell
& $py -s -m faultlens.rcaeval_execute `
  --split tools/rcaeval/splits/re2-ob-v2.json `
  --exports .local/eval/data/rcaeval/re2-ob-v3/exports
```

Run one explicitly authorized cold diagnostic case. Replace the case ID with
one of the six IDs in `splits/re2-ob-v2.json`; use a new run name every time:

```powershell
& $py -s tools/rcaeval/run_diagnostic_case.py `
  --case-id re2-ob-9705c0f9a0ade8184010620315c4e2a5 `
  --run-name rcaeval-cold-<YYYYMMDD>-01 `
  --condition cold `
  --run-live-model
```

A warm run additionally requires a previously captured, validated topology
artifact:

```powershell
& $py -s tools/rcaeval/run_diagnostic_case.py `
  --case-id re2-ob-9705c0f9a0ade8184010620315c4e2a5 `
  --run-name rcaeval-warm-<YYYYMMDD>-01 `
  --condition warm `
  --topology-artifact .local/eval/data/rcaeval/topology/<artifact>.json `
  --run-live-model
```

After a run, summarize its safe aggregate diagnostics (the DSN may come from
`FAULTLENS_EVAL_DATABASE_DSN`, avoiding shell history):

```powershell
& $py -s tools/rcaeval/summarize_run.py `
  .local/eval/runs/rcaeval/rcaeval-cold-<YYYYMMDD>-01
```

The summary tool accepts only a direct child of the configured RCAEval runs
root and does not print prompts, answer labels, or credentials. Live commands
are intentionally absent from routine tests and must not be run without an
isolated database, bounded call budget, and explicit authorization.
