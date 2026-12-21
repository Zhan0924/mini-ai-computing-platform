"""Run exactly the requested recovery matrix on isolated PostgreSQL targets."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import traceback

import cases
from harness import Evidence, Stack, redact, utc, validated_inputs


# Reuse single-round tests for the exact transaction boundaries they cover;
# run real services for process, TCP, listener, readiness and persistence faults.
GO_TESTS = {
    "REC-02": ("TestPostgresA4RollbackAtMutationBoundaries/after_release", False),
    "CLK-03": ("TestPostgresA6CancellationUsesLockTime/cross_deadline_under_lock", False),
    "ISO-01": ("TestRecoveryScopeCluster", True),
    "ISO-02": ("TestRecoveryScopeTenant", True),
}
COMPOSE_TESTS = {
    "REC-01": cases.rec01,
    "REC-03": cases.rec03,
    "REC-04": cases.rec04,
    "REC-05": cases.rec05,
    "REC-06": cases.rec06,
    "REC-07": cases.rec07,
    "REC-08": cases.rec08,
    "REC-09": cases.rec09,
    "REC-10": cases.rec10,
    "CLK-01": cases.clk01,
    "CLK-02": cases.clk02,
    "CLK-04": cases.clk04,
    "ISO-03": cases.iso03,
    "ISO-04": cases.iso04,
    "ISO-05": cases.iso05,
    "ISO-06": cases.iso06,
}
CASE_ORDER = sorted(GO_TESTS.keys() | COMPOSE_TESTS.keys(), key=lambda name: (
    ("REC", "CLK", "ISO").index(name.split("-")[0]), name))


def go_case(case_id, dsn, evidence):
    test, scope_overlay = GO_TESTS[case_id]
    selector = "/".join(f"^{part}$" for part in test.split("/"))
    args = ["go", "test", "-tags=integration", "-count=1", "-timeout=25s", "-json", "-run", selector]
    if scope_overlay:
        # Keep the temporary package member in Go's overlay, never the repo root.
        source = Path(__file__).resolve().parent / "testdata" / "scoped_test.go"
        dest = Path.cwd() / "recovery_scoped_regression_test.go"
        if dest.exists():
            raise RuntimeError(f"cannot overlay existing package source: {dest.name}")
        overlay = evidence.directory / "go-overlay.json"
        overlay.write_text(json.dumps({"Replace": {str(dest): str(source)}}), encoding="utf-8")
        args += ["-overlay", str(overlay)]
    try:
        proc = subprocess.run(args + ["."], env=dict(os.environ, TEST_DATABASE_URL=dsn), text=True,
                              capture_output=True, timeout=180)
    except subprocess.TimeoutExpired as exc:
        for filename, text in [("go-test.jsonl", exc.stdout), ("go-test.stderr", exc.stderr)]:
            if text:
                evidence.log(filename, text.decode(errors="replace") if isinstance(text, bytes) else text)
        raise
    evidence.log("go-test.jsonl", proc.stdout.rstrip())
    if proc.stderr:
        evidence.log("go-test.stderr", proc.stderr.rstrip())
    if proc.returncode:
        raise RuntimeError(f"{test} failed (go test exit {proc.returncode}); see go-test.jsonl")
    events = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
    if not any(item.get("Action") == "pass" and item.get("Test") == test for item in events):
        raise RuntimeError(f"Go did not run {test}; see go-test.jsonl")


def compose_case(case_id, stack, evidence):
    stack.evidence = evidence
    try:
        stack.reset()
        COMPOSE_TESTS[case_id](stack)
    finally:
        # Preserve the original test traceback if collecting evidence also fails.
        failing = sys.exc_info()[0] is not None
        try:
            evidence.log("services.log", stack.logs())
            proc = stack.command(stack.compose + ["ps", "--all"], timeout=10)
            evidence.log("ps.txt", proc.stdout.rstrip())
        except Exception:
            evidence.log("failure.log", traceback.format_exc())
            if not failing:
                raise


def error_summary(exc):
    lines = redact(str(exc)).splitlines()
    return f"{type(exc).__name__}: {lines[0][:350]}" if lines else type(exc).__name__


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", nargs="*", metavar="CASE-ID", help="default: all REC, CLK and ISO cases")
    args = parser.parse_args()
    unknown = set(args.cases) - set(CASE_ORDER)
    if unknown:
        parser.error("unknown case IDs: " + ", ".join(sorted(unknown)))
    if len(args.cases) != len(set(args.cases)):
        parser.error("each case can be run only once per evidence directory")
    selected = args.cases or CASE_ORDER
    try:
        project, port, out, dsn = validated_inputs()
        out.mkdir(parents=True, exist_ok=True)
        summary = (out / "results.jsonl").open("x", encoding="utf-8", buffering=1)
    except (OSError, ValueError) as exc:
        print(f"recovery setup: {redact(str(exc))}", file=sys.stderr)
        return 2

    stack = None
    setup_error = None
    if any(case_id in COMPOSE_TESTS for case_id in selected):
        setup_dir = out / "setup"
        setup_dir.mkdir(exist_ok=True)
        setup = Evidence(setup_dir)
        try:
            stack = Stack(project, port, setup)
            stack.bootstrap()
        except Exception as exc:
            setup_error = error_summary(exc)
            setup.log("failure.log", traceback.format_exc())
            print(f"{utc()} recovery Compose setup BLOCKED: {setup_error}", file=sys.stderr)

    failed = False
    with summary:
        for case_id in selected:
            directory = out / case_id
            directory.mkdir()
            evidence = Evidence(directory)
            source = GO_TESTS[case_id][0] if case_id in GO_TESTS else "compose"
            result, error = "PASS", ""
            print(f"{evidence.started} {case_id} START ({source})", flush=True)
            try:
                if case_id in GO_TESTS:
                    go_case(case_id, dsn, evidence)
                elif setup_error:
                    result, error = "BLOCKED", setup_error
                else:
                    compose_case(case_id, stack, evidence)
            except Exception as exc:
                error = error_summary(exc)
                result = "FAIL"
                evidence.log("failure.log", traceback.format_exc())
            failed |= result != "PASS"
            ended = utc()
            print(f"{ended} {case_id} {result} {error}".rstrip(), flush=True)
            print(json.dumps(dict(case=case_id, result=result, source=source, error=error,
                                  began=evidence.started, ended=ended)), file=summary)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
