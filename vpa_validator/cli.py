"""Command-line entry point for the VPA validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .acceptance import run_acceptance
from .events import TraceRecorder
from .performance import run_scheduling_benchmark
from .scenario import run_legacy_reproduction, run_soak


def _write_json(path: str | None, report: object) -> None:
    if not path:
        return
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )


def _print_acceptance(report: dict[str, object]) -> None:
    print("\nKubernetes VPA consistency validation")
    print("=" * 78)
    checks = report["checks"]  # type: ignore[index]
    for check in checks.values():  # type: ignore[union-attr]
        status = "PASS" if check["pass"] else "FAIL"  # type: ignore[index]
        observed = str(check["observed"])[:28]  # type: ignore[index]
        print(
            f"  [{status}] {check['name']:<42} observed={observed:<28} "  # type: ignore[index]
            f"target={check['target']}"  # type: ignore[index]
        )

    chaos = report["chaos"]  # type: ignore[index]
    slo = chaos["slo"]  # type: ignore[index]
    print("\nConvergence and capacity:")
    print(f"  convergence_ms:      {chaos.get('convergence_ms')}")  # type: ignore[union-attr]
    print(f"  capacity drop ratio: {slo['capacity']['capacity_drop_ratio']}")  # type: ignore[index]
    print(f"  min available ratio: {slo['capacity']['min_available_ratio']}")  # type: ignore[index]
    print("\nScheduling SLO model:")
    model = slo["scheduling_model"]  # type: ignore[index]
    print(f"  baseline p99:         {model['baseline']['latency']['p99_ms']} ms")  # type: ignore[index]
    print(f"  chaos p99:            {model['chaos']['latency']['p99_ms']} ms")  # type: ignore[index]
    print(f"  p99 ratio:            {model['p99_ratio']}")  # type: ignore[index]
    print(f"  baseline throughput:  {model['baseline']['throughput_per_s']} pods/s")  # type: ignore[index]
    print(f"  chaos throughput:     {model['chaos']['throughput_per_s']} pods/s")  # type: ignore[index]
    print(f"  throughput ratio:     {model['throughput_ratio']}")  # type: ignore[index]
    print("\nMemory high-water / limits:")
    for name, budget in chaos["memory"].items():  # type: ignore[index]
        if isinstance(budget, dict) and "peak_entries" in budget:
            ok = "OK" if budget.get("within_budget") else "OVERFLOW"
            print(
                f"  [{ok}] {name:<18} entries={budget['peak_entries']}/{budget['max_entries']} "
                f"bytes={budget['peak_bytes']}/{budget['max_bytes']}"
            )
    print("\nLegacy reproduction:")
    legacy = report["legacy"]  # type: ignore[index]
    print(f"  reproduced: {legacy['reproduced']}")  # type: ignore[index]
    print(f"  violations: {legacy['invariant_violations']} codes={legacy['violation_codes']}")  # type: ignore[index]
    print("\nSoak:")
    soak = report["soak"]  # type: ignore[index]
    print(
        f"  success: {soak['success']} converged={soak['converged']} "  # type: ignore[index]
        f"samples={soak['counts']['metric_samples']}"  # type: ignore[index]
    )

    print("\n" + ("RESULT: PASS" if report["success"] else "RESULT: FAIL"))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="vpa-validator",
        description="Deterministic VPA consistency validator",
    )
    subparsers = parser.add_subparsers(dest="command")

    acceptance = subparsers.add_parser("acceptance", help="run full deterministic acceptance suite")
    acceptance.add_argument("--seed", type=int, default=81725)
    acceptance.add_argument("--json", default="artifacts/acceptance-report.json")
    acceptance.add_argument("--trace", default="artifacts/trace.jsonl")

    race = subparsers.add_parser("race", help="reproduce the unsafe legacy incident")
    race.add_argument("--json", default=None)

    soak = subparsers.add_parser("soak", help="run bounded-memory soak scenario")
    soak.add_argument("--seed", type=int, default=81725)
    soak.add_argument("--json", default=None)

    baseline = subparsers.add_parser("baseline", help="run deterministic scheduling profile")
    baseline.add_argument("--seed", type=int, default=81725)
    baseline.add_argument("--json", default=None)

    validate = subparsers.add_parser("validate", help="alias for acceptance")
    validate.add_argument("--seed", type=int, default=81725)
    validate.add_argument("--json", default="artifacts/acceptance-report.json")
    validate.add_argument("--trace", default="artifacts/trace.jsonl")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    command = args.command or "acceptance"

    if command in ("acceptance", "validate"):
        trace = TraceRecorder(None, path=args.trace) if args.trace else None
        if trace is not None:
            trace.open()
        try:
            report = run_acceptance(seed=args.seed, trace=trace)
        finally:
            if trace is not None:
                trace.close()
        _write_json(args.json, report)
        _print_acceptance(report)
        if args.json:
            print(f"\nReport written to {args.json}")
        return 0 if report["success"] else 1

    if command == "race":
        report = run_legacy_reproduction()
        _write_json(args.json, report)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report["reproduced"] else 1

    if command == "soak":
        report = run_soak(seed=args.seed)
        _write_json(args.json, report)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report["success"] else 1

    if command == "baseline":
        report = {
            "baseline": run_scheduling_benchmark(args.seed, chaos=False).to_dict(),
            "chaos": run_scheduling_benchmark(args.seed, chaos=True).to_dict(),
        }
        _write_json(args.json, report)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0

    parser.error(f"unknown command: {command}")
    return 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
