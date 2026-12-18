# Long-Running Agent Harness

Durable execution for multi-step agent tasks: checkpoint and resume, a
step budget, idempotency keys, retry with backoff and an append-only
audit log. Python standard library only, no installs.

Honest scope: there is no language model in this project. The runner is
deterministic and executes pluggable steps - plain callables that take
the outputs of earlier steps and return a JSON-serialisable dict. A step
could call a model API, but none does here, and no model behaviour is
claimed. What is proven is the execution durability around the steps,
which is the part that decides whether a long task survives a crash,
a flaky API or a budget limit without redoing finished work.

## How this differs from the agent eval projects

- `delivery-agent-evals` evaluates a user-facing agent: routing,
  guardrails, handover and grounding checks. It scores behaviour.
- `coding-agent-rollout-evals` is a deployment readiness gate over live
  GitHub signals. It scores whether to ship.
- This project does neither. It is the runtime underneath a long task:
  if the process dies at step 7 of 12, resume runs steps 8 to 12 only,
  with an audit trail of everything that happened.

## Data source and retrieval

The demo chain runs over two live public APIs, fetched at run time.
There is no fallback data; a failed fetch is a named, retryable error.

| Step | Live source | What it does |
|---|---|---|
| `fetch_bank_holidays` | GOV.UK bank holidays, `https://www.gov.uk/bank-holidays.json` | England and Wales events |
| `next_bank_holiday` | Output of step 1 | First event on or after today |
| `fetch_fx_rates` | Frankfurter, `https://api.frankfurter.dev/v1/latest?base=GBP&symbols=EUR,USD` | Latest GBP to EUR and USD rates |
| `convert_amount` | Output of steps 2 and 3 | Converts an amount (default 100 GBP) |

Each fetch step records its source URL and retrieval timestamp (UTC) in
its checkpointed output. Unit test fixtures are tiny, test-only and
never presented as project data. The simulated crash is a test and
demo device, explicitly requested with `--crash-after-step`, and is
labelled as simulated in the audit log.

## How it works

- **Checkpoint and resume.** After every completed step, the runner
  writes `state/checkpoint.json` atomically (temp file plus rename, so
  a crash mid-write cannot corrupt the previous checkpoint). On the
  next run, completed steps are skipped and their recorded outputs are
  reused as context for later steps.
- **Idempotency keys.** Every step carries a key identifying that exact
  unit of work, plus a SHA-256 hash of its inputs. Same key and same
  inputs on resume: skip. Same key with different inputs:
  `IdempotencyConflictError`, because silently re-running changed work
  under an old key is how duplicates happen.
- **Step budget.** A run executes at most `step_budget` steps (default
  50). Steps skipped from a checkpoint do not consume budget. Hitting
  the budget raises `StepBudgetExceeded` with the checkpoint saved, so
  raising the budget and re-running resumes where it stopped.
- **Retry with backoff.** Steps raise `RetryableStepError` for
  transient failures (network errors, HTTP 5xx in the demo). The runner
  retries with exponential backoff (0.5, 1, 2 seconds by default, sleep
  injectable for tests). Any other exception is non-retryable and fails
  the step immediately. A failed step is never checkpointed.
- **Audit log.** `state/audit.jsonl`, append-only, one JSON event per
  line: `run_started`, `run_resumed`, `step_started`, `step_completed`,
  `step_skipped_checkpoint`, `step_retry`, `step_failed`,
  `budget_exceeded`, `idempotency_conflict`, `simulated_crash`,
  `run_completed`, each with a UTC timestamp.

## Usage

```bash
# Live demo chain
python3 harness.py demo --state-dir state

# Prove crash and resume (simulated crash, test/demo only)
python3 harness.py demo --state-dir state --crash-after-step fetch_fx_rates
python3 harness.py demo --state-dir state

python3 -m unittest discover -s tests -v
```

Generated state under `state/` is gitignored; it is a live snapshot.

## Verified live results, 18 Dec 2026

Crash-and-resume run against the live APIs, 2026-12-18T12:48:46Z to
12:48:48Z:

| Metric | Value |
|---|---|
| Bank holiday events fetched | 75 (2021-01-01 to 2029-12-26) |
| Next bank holiday from 2026-12-18 | Christmas Day, 2026-12-25 |
| FX rates (rate date 2026-12-17, retrieved 2026-12-18T12:48:48Z) | GBP to EUR 1.1926, GBP to USD 1.2774 |
| Conversion of 100 GBP | EUR 119.26, USD 127.74 |
| Simulated crash | After `fetch_fx_rates`, exit code 1, checkpoint saved |
| Resume | 3 steps skipped from checkpoint, only `convert_amount` executed, exit code 0 |
| Unit tests | 9 passed, including crash-and-resume with a side-effect counter proving completed steps do not re-run |

## Error handling

Named errors, all subclasses of `HarnessError`, exit code 1 with the
error name on stderr:

- `StepBudgetExceeded` - budget exhausted; checkpoint saved for resume.
- `CheckpointCorruptError` - checkpoint exists but is unreadable or the
  wrong shape. The runner refuses to guess progress; a human inspects
  or deletes it explicitly.
- `IdempotencyConflictError` - a key was reused with different inputs.
- `StepFailedError` - retries exhausted, a non-retryable failure, a
  step returning a non-dict or non-JSON-serialisable output, HTTP 4xx,
  or a live payload whose shape has drifted (for example missing
  EUR/USD rates).
- `RetryableStepError` - raised by steps for transient failures;
  handled by the runner's backoff loop.
- `SimulatedCrash` - test and demo only, never raised by normal
  operation.

## Error analysis and limitations

Real findings from the live run and from building this:

- The Frankfurter rate date lagged the retrieval date by one day
  (rates dated 2026-12-17, retrieved 2026-12-18), because the
  underlying reference rates are published once per working day. The
  demo surfaces `rate_date` next to `retrieved_at_utc` so nobody
  mistakes a reference rate for a live dealing rate.
- The GOV.UK list is finite: 75 England and Wales events ending
  2029-12-26. `next_bank_holiday` raises a named error when no event
  remains on or after today instead of returning a stale answer.
- Idempotency keys must encode freshness where it matters. The demo
  fetch keys do not include a date, so resuming days later reuses the
  checkpointed rates rather than refetching. That is correct resume
  semantics for one task, and wrong if the intention was a fresh run;
  a fresh run should use a fresh state directory or date-scoped keys.
  The `next_bank_holiday` key does include the date, so a new day
  recomputes that step.
- Checkpointing is at-least-once for side effects: if a step performs
  an external side effect and the process dies before the checkpoint
  write, resume re-runs that step. The idempotency key is what a
  downstream system should use to deduplicate. Exactly-once across
  systems is not claimed.
- Steps run sequentially in one process. There is no parallelism, no
  distributed locking, and two runners sharing one state directory is
  not supported.
- Checkpoint outputs must be JSON-serialisable and are stored in full
  (13,543 bytes for the demo, mostly the holiday list). Very large
  step outputs belong in external storage with a reference in the
  checkpoint, which this project does not implement.

## Licence

MIT. Copyright (c) 2026 Chrish Pep Felix A.
