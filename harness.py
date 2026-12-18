"""Long-running agent harness: durable execution for multi-step tasks.

Checkpoint and resume, a step budget, idempotency keys, retry with
backoff and an append-only audit log, implemented with the Python
standard library only.

Honest scope: there is no language model in this project. The runner is
deterministic and executes pluggable steps (plain callables returning
JSON-serialisable dicts). A step could call a model API, but none does
here, and no model behaviour is claimed. The demo chain runs over two
live public APIs: GOV.UK bank holidays and Frankfurter foreign exchange.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable

USER_AGENT = "long-running-agent-harness/1.0"
BANK_HOLIDAYS_URL = "https://www.gov.uk/bank-holidays.json"
FRANKFURTER_URL = "https://api.frankfurter.dev/v1/latest?base=GBP&symbols=EUR,USD"


class HarnessError(Exception):
    """Base class for every named harness failure."""


class StepBudgetExceeded(HarnessError):
    """The run used its whole step budget before finishing."""


class CheckpointCorruptError(HarnessError):
    """The checkpoint file exists but cannot be trusted."""


class IdempotencyConflictError(HarnessError):
    """An idempotency key was reused with different step inputs."""


class StepFailedError(HarnessError):
    """A step failed after all retries, or failed non-retryably."""


class RetryableStepError(HarnessError):
    """A step failure worth retrying, for example a network error or 5xx."""


class SimulatedCrash(HarnessError):
    """Test and demo only: simulates the process dying mid-run.

    Raised only when a caller explicitly asks for it, so crash-and-resume
    behaviour can be proven. It is never raised by normal operation.
    """


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def input_hash(payload: dict) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass
class Step:
    """One unit of work.

    name: stable step name.
    idempotency_key: identifies this exact unit of work. On resume, a
        completed step with the same key and the same input hash is
        skipped and its recorded output reused. The same key with a
        different input hash is a conflict, not a silent re-run.
    inputs: JSON-serialisable inputs, hashed for the idempotency check.
    run: callable(context) -> JSON-serialisable dict. Context holds the
        outputs of earlier steps by name.
    max_retries: retries after the first attempt for RetryableStepError.
    """

    name: str
    idempotency_key: str
    inputs: dict
    run: Callable[[dict], dict]
    max_retries: int = 3


@dataclass
class Runner:
    """Executes steps in order, checkpointing after every step.

    state_dir holds checkpoint.json (atomic write via temp file and
    rename) and audit.jsonl (append-only, one JSON event per line).
    step_budget caps the number of steps actually executed in one run;
    steps skipped from a checkpoint do not consume budget. sleep and
    clock are injectable so tests can prove backoff without waiting.
    """

    state_dir: Path
    step_budget: int = 50
    base_backoff_seconds: float = 0.5
    sleep: Callable[[float], None] = time.sleep
    crash_after_step: str | None = None  # test/demo only, see SimulatedCrash
    _executed: int = field(default=0, init=False)

    @property
    def checkpoint_path(self) -> Path:
        return self.state_dir / "checkpoint.json"

    @property
    def audit_path(self) -> Path:
        return self.state_dir / "audit.jsonl"

    def _audit(self, event: str, **fields) -> None:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        record = {"at_utc": utc_now(), "event": event, **fields}
        with self.audit_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, sort_keys=True) + "\n")

    def _load_checkpoint(self) -> dict:
        if not self.checkpoint_path.exists():
            return {"completed": {}}
        try:
            data = json.loads(self.checkpoint_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            raise CheckpointCorruptError(
                f"checkpoint at {self.checkpoint_path} is unreadable: {exc}. "
                "Refusing to guess progress; inspect or delete it explicitly."
            ) from exc
        if not isinstance(data, dict) or not isinstance(data.get("completed"), dict):
            raise CheckpointCorruptError(
                f"checkpoint at {self.checkpoint_path} has an unexpected shape")
        return data

    def _save_checkpoint(self, checkpoint: dict) -> None:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.checkpoint_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(checkpoint, indent=2, sort_keys=True) + "\n",
                       encoding="utf-8")
        tmp.replace(self.checkpoint_path)  # atomic on the same filesystem

    def run(self, steps: list[Step]) -> dict:
        """Run or resume a step chain. Returns outputs by step name."""
        checkpoint = self._load_checkpoint()
        completed: dict = checkpoint["completed"]
        resumed = bool(completed)
        self._audit("run_resumed" if resumed else "run_started",
                    steps=[s.name for s in steps],
                    already_completed=sorted(completed),
                    step_budget=self.step_budget)
        context: dict[str, dict] = {}
        self._executed = 0

        for step in steps:
            digest = input_hash(step.inputs)
            prior = completed.get(step.idempotency_key)
            if prior is not None:
                if prior.get("input_hash") != digest:
                    self._audit("idempotency_conflict", step=step.name,
                                idempotency_key=step.idempotency_key)
                    raise IdempotencyConflictError(
                        f"step {step.name!r} reuses idempotency key "
                        f"{step.idempotency_key!r} with different inputs; "
                        "use a new key for changed work")
                context[step.name] = prior["output"]
                self._audit("step_skipped_checkpoint", step=step.name,
                            idempotency_key=step.idempotency_key)
                continue

            if self._executed >= self.step_budget:
                self._audit("budget_exceeded", step=step.name,
                            executed=self._executed, step_budget=self.step_budget)
                raise StepBudgetExceeded(
                    f"step budget {self.step_budget} exhausted before step "
                    f"{step.name!r}; checkpoint is saved, raise the budget "
                    "and resume")

            output = self._run_step_with_retries(step, context)
            self._executed += 1
            context[step.name] = output
            completed[step.idempotency_key] = {
                "step": step.name,
                "input_hash": digest,
                "output": output,
                "completed_at_utc": utc_now(),
            }
            checkpoint["completed"] = completed
            self._save_checkpoint(checkpoint)
            self._audit("step_completed", step=step.name,
                        idempotency_key=step.idempotency_key)

            if self.crash_after_step == step.name:
                self._audit("simulated_crash", step=step.name,
                            note="test/demo only, explicitly requested")
                raise SimulatedCrash(
                    f"simulated crash after step {step.name!r} "
                    "(test/demo only); checkpoint is saved, run again to resume")

        self._audit("run_completed", executed=self._executed,
                    total_steps=len(steps))
        return context

    def _run_step_with_retries(self, step: Step, context: dict) -> dict:
        attempt = 0
        while True:
            attempt += 1
            self._audit("step_started", step=step.name, attempt=attempt,
                        idempotency_key=step.idempotency_key)
            try:
                output = step.run(context)
            except RetryableStepError as exc:
                if attempt > step.max_retries:
                    self._audit("step_failed", step=step.name, attempt=attempt,
                                error=f"{type(exc).__name__}: {exc}")
                    raise StepFailedError(
                        f"step {step.name!r} failed after {attempt} attempts: {exc}"
                    ) from exc
                delay = self.base_backoff_seconds * (2 ** (attempt - 1))
                self._audit("step_retry", step=step.name, attempt=attempt,
                            delay_seconds=delay,
                            error=f"{type(exc).__name__}: {exc}")
                self.sleep(delay)
                continue
            except HarnessError:
                raise
            except Exception as exc:  # non-retryable by default
                self._audit("step_failed", step=step.name, attempt=attempt,
                            error=f"{type(exc).__name__}: {exc}")
                raise StepFailedError(
                    f"step {step.name!r} failed non-retryably: "
                    f"{type(exc).__name__}: {exc}") from exc
            if not isinstance(output, dict):
                raise StepFailedError(
                    f"step {step.name!r} returned {type(output).__name__}, "
                    "steps must return a dict so output can be checkpointed")
            try:
                json.dumps(output)
            except (TypeError, ValueError) as exc:
                raise StepFailedError(
                    f"step {step.name!r} output is not JSON-serialisable: {exc}"
                ) from exc
            return output


# ------------------------------------------------------------- live demo

def fetch_json(url: str, *, timeout: float = 20.0,
               opener=urllib.request.urlopen) -> tuple[dict, str]:
    """Fetch live JSON. Network errors and 5xx are retryable; 4xx is not.

    Returns (payload, retrieved_at_utc). No fallback data exists.
    """
    request = urllib.request.Request(
        url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
    try:
        with opener(request, timeout=timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        if exc.code >= 500:
            raise RetryableStepError(f"HTTP {exc.code} from {url}") from exc
        raise StepFailedError(f"HTTP {exc.code} from {url}") from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise RetryableStepError(f"could not reach {url}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise StepFailedError(f"invalid JSON from {url}: {exc}") from exc
    if not isinstance(payload, dict):
        raise StepFailedError(f"expected a JSON object from {url}")
    return payload, utc_now()


def demo_steps(today: date, amount_gbp: float = 100.0) -> list[Step]:
    """A four-step chain over live public APIs.

    1. fetch_bank_holidays: GOV.UK bank holidays, England and Wales.
    2. next_bank_holiday: first event on or after today.
    3. fetch_fx_rates: Frankfurter latest GBP rates for EUR and USD.
    4. convert_amount: amount_gbp converted at the fetched rates.
    """

    def fetch_holidays(context: dict) -> dict:
        payload, retrieved = fetch_json(BANK_HOLIDAYS_URL)
        division = payload.get("england-and-wales") or {}
        events = division.get("events")
        if not isinstance(events, list) or not events:
            raise StepFailedError(
                "GOV.UK payload has no england-and-wales events; shape drift")
        return {"source_url": BANK_HOLIDAYS_URL, "retrieved_at_utc": retrieved,
                "event_count": len(events), "events": events}

    def next_holiday(context: dict) -> dict:
        events = context["fetch_bank_holidays"]["events"]
        upcoming = [e for e in events if e.get("date", "") >= today.isoformat()]
        if not upcoming:
            raise StepFailedError(
                f"no bank holiday on or after {today.isoformat()} in the "
                "published GOV.UK list; the source may need refreshing")
        nxt = min(upcoming, key=lambda e: e["date"])
        return {"title": nxt["title"], "date": nxt["date"],
                "notes": nxt.get("notes", ""), "as_of": today.isoformat()}

    def fetch_fx(context: dict) -> dict:
        payload, retrieved = fetch_json(FRANKFURTER_URL)
        rates = payload.get("rates")
        if not isinstance(rates, dict) or not {"EUR", "USD"} <= set(rates):
            raise StepFailedError(
                f"Frankfurter payload missing EUR/USD rates: {payload}")
        return {"source_url": FRANKFURTER_URL, "retrieved_at_utc": retrieved,
                "base": payload.get("base"), "rate_date": payload.get("date"),
                "rates": rates}

    def convert(context: dict) -> dict:
        rates = context["fetch_fx_rates"]["rates"]
        return {
            "amount_gbp": amount_gbp,
            "converted": {code: round(amount_gbp * rate, 2)
                          for code, rate in sorted(rates.items())},
            "rate_date": context["fetch_fx_rates"]["rate_date"],
            "next_bank_holiday": context["next_bank_holiday"],
        }

    return [
        Step("fetch_bank_holidays", "demo:bank-holidays:england-and-wales",
             {"url": BANK_HOLIDAYS_URL}, fetch_holidays),
        Step("next_bank_holiday", f"demo:next-holiday:{today.isoformat()}",
             {"today": today.isoformat()}, next_holiday),
        Step("fetch_fx_rates", "demo:fx:GBP:EUR,USD",
             {"url": FRANKFURTER_URL}, fetch_fx),
        Step("convert_amount", f"demo:convert:{amount_gbp}:GBP",
             {"amount_gbp": amount_gbp}, convert),
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", help="run or resume the live demo chain")
    demo.add_argument("--state-dir", default="state")
    demo.add_argument("--amount-gbp", type=float, default=100.0)
    demo.add_argument("--step-budget", type=int, default=50)
    demo.add_argument("--crash-after-step", default=None,
                      help="test/demo only: simulate a crash after this step")
    demo.add_argument("--today", default=None,
                      help="override today as YYYY-MM-DD (default: real today)")
    args = parser.parse_args(argv)

    today = date.fromisoformat(args.today) if args.today else date.today()
    runner = Runner(Path(args.state_dir), step_budget=args.step_budget,
                    crash_after_step=args.crash_after_step)
    try:
        context = runner.run(demo_steps(today, args.amount_gbp))
    except HarnessError as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    summary = {
        "next_bank_holiday": context["next_bank_holiday"],
        "fx": {k: context["fetch_fx_rates"][k]
               for k in ("base", "rate_date", "rates", "retrieved_at_utc")},
        "conversion": context["convert_amount"],
        "bank_holiday_events_fetched":
            context["fetch_bank_holidays"]["event_count"],
    }
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
