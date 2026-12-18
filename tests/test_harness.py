"""Unit tests. Fixtures are tiny, test-only and labelled as such; the
simulated crash is a test device, never normal operation. Live behaviour
is verified by running the demo itself, not by these tests."""

import json
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from harness import (
    CheckpointCorruptError,
    IdempotencyConflictError,
    RetryableStepError,
    Runner,
    SimulatedCrash,
    Step,
    StepBudgetExceeded,
    StepFailedError,
    demo_steps,
)


def counting_step(name, counter, value=None):
    def run(context):
        counter[name] = counter.get(name, 0) + 1
        return {"value": value if value is not None else name}
    return Step(name, f"key:{name}", {"name": name}, run)


class TestCrashAndResume(unittest.TestCase):
    def test_completed_steps_not_rerun_after_simulated_crash(self):
        with tempfile.TemporaryDirectory() as tmp:
            counter = {}
            steps = [counting_step(n, counter) for n in ("a", "b", "c")]
            runner = Runner(Path(tmp), crash_after_step="b")
            with self.assertRaises(SimulatedCrash):
                runner.run(steps)
            self.assertEqual(counter, {"a": 1, "b": 1})

            resumed = Runner(Path(tmp))
            context = resumed.run(
                [counting_step(n, counter) for n in ("a", "b", "c")])
            # a and b came from the checkpoint; only c actually executed.
            self.assertEqual(counter, {"a": 1, "b": 1, "c": 1})
            self.assertEqual(context["c"], {"value": "c"})

            events = [json.loads(line)["event"]
                      for line in (Path(tmp) / "audit.jsonl")
                      .read_text(encoding="utf-8").splitlines()]
            self.assertIn("simulated_crash", events)
            self.assertIn("run_resumed", events)
            self.assertEqual(events.count("step_skipped_checkpoint"), 2)
            self.assertEqual(events[-1], "run_completed")


class TestIdempotencyAndBudget(unittest.TestCase):
    def test_same_key_different_inputs_is_a_conflict(self):
        with tempfile.TemporaryDirectory() as tmp:
            Runner(Path(tmp)).run([counting_step("a", {})])
            changed = Step("a", "key:a", {"name": "a", "extra": 1},
                           lambda context: {"value": "changed"})
            with self.assertRaises(IdempotencyConflictError):
                Runner(Path(tmp)).run([changed])

    def test_step_budget_stops_then_resume_with_larger_budget(self):
        with tempfile.TemporaryDirectory() as tmp:
            counter = {}
            steps = [counting_step(n, counter) for n in ("a", "b", "c")]
            with self.assertRaises(StepBudgetExceeded):
                Runner(Path(tmp), step_budget=2).run(steps)
            self.assertEqual(counter, {"a": 1, "b": 1})
            context = Runner(Path(tmp), step_budget=50).run(
                [counting_step(n, counter) for n in ("a", "b", "c")])
            self.assertEqual(counter, {"a": 1, "b": 1, "c": 1})
            self.assertEqual(len(context), 3)

    def test_corrupt_checkpoint_refused_not_guessed(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "checkpoint.json").write_text("{not json",
                                                      encoding="utf-8")
            with self.assertRaises(CheckpointCorruptError):
                Runner(Path(tmp)).run([counting_step("a", {})])


class TestRetries(unittest.TestCase):
    def test_retry_with_exponential_backoff_then_success(self):
        attempts = {"n": 0}
        delays = []

        def flaky(context):
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise RetryableStepError("test-only transient failure")
            return {"ok": True}

        with tempfile.TemporaryDirectory() as tmp:
            runner = Runner(Path(tmp), base_backoff_seconds=0.5,
                            sleep=delays.append)
            context = runner.run([Step("flaky", "key:flaky", {}, flaky)])
            self.assertEqual(context["flaky"], {"ok": True})
            self.assertEqual(delays, [0.5, 1.0])

    def test_retry_exhaustion_is_named_failure_and_not_checkpointed(self):
        def always_fails(context):
            raise RetryableStepError("test-only permanent outage")

        with tempfile.TemporaryDirectory() as tmp:
            runner = Runner(Path(tmp), sleep=lambda _: None)
            step = Step("bad", "key:bad", {}, always_fails, max_retries=2)
            with self.assertRaises(StepFailedError):
                runner.run([step])
            checkpoint = Path(tmp) / "checkpoint.json"
            if checkpoint.exists():
                completed = json.loads(
                    checkpoint.read_text(encoding="utf-8"))["completed"]
                self.assertNotIn("key:bad", completed)

    def test_non_retryable_failure_not_retried(self):
        attempts = {"n": 0}

        def broken(context):
            attempts["n"] += 1
            raise ValueError("test-only bug")

        with tempfile.TemporaryDirectory() as tmp:
            runner = Runner(Path(tmp), sleep=lambda _: None)
            with self.assertRaises(StepFailedError):
                runner.run([Step("broken", "key:broken", {}, broken)])
            self.assertEqual(attempts["n"], 1)

    def test_non_dict_output_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            step = Step("bad", "key:bad", {}, lambda context: ["not", "a", "dict"])
            with self.assertRaises(StepFailedError):
                Runner(Path(tmp)).run([step])


class TestDemoChainShape(unittest.TestCase):
    def test_demo_steps_have_unique_idempotency_keys(self):
        steps = demo_steps(date(2026, 12, 18))
        keys = [s.idempotency_key for s in steps]
        self.assertEqual(len(keys), len(set(keys)))
        self.assertEqual([s.name for s in steps],
                         ["fetch_bank_holidays", "next_bank_holiday",
                          "fetch_fx_rates", "convert_amount"])


if __name__ == "__main__":
    unittest.main()
