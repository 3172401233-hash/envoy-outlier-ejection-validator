"""Command-line interface for the Envoy outlier ejection validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

from .acceptance import run_acceptance
from .performance import run_benchmark
from .pressure import run_memory_pressure
from .scenario import canonical_summary, run_canonical_scenario


def _write_json(path: str, payload: object) -> None:
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False, default=str) + "\n",
        encoding="utf-8",
    )


def _print_gate_summary(report: dict) -> None:
    summary = report["gate_summary"]
    print(f"Acceptance: {summary['passed']}/{summary['total']} gates passed")
    for gate in report["gates"]:
        marker = "PASS" if gate["passed"] else "FAIL"
        print(f"  [{marker}] {gate['id']}: {gate['name']}")
        if not gate["passed"]:
            print(f"         actual={json.dumps(gate['actual'], ensure_ascii=False, default=str)[:2000]}")
    print(f"Overall: {'PASS' if report['overall_pass'] else 'FAIL'}")


def _command_demo(args: argparse.Namespace) -> int:
    scenario = run_canonical_scenario()
    summary = canonical_summary(scenario)
    print(
        json.dumps(
            {
                "convergence_ms": summary["convergence_ms"],
                "violation_count": summary["violation_count"],
                "current_generation": summary["current_address_generation"],
                "old_effects": summary["old_backend_effects"],
                "new_effects": summary["new_backend_effects"],
                "billing": f"{summary['billing_succeeded']}/{summary['billing_requests']}",
                "metrics": summary["metrics"],
            },
            indent=2,
            ensure_ascii=False,
        )
    )
    if args.output:
        _write_json(args.output, summary)
        print(f"Wrote canonical report to {args.output}")
    return 0 if summary["violation_count"] == 0 else 1


def _command_acceptance(args: argparse.Namespace) -> int:
    report = run_acceptance(
        quick=args.quick,
        output_path=args.output,
        trace_path=args.trace,
    )
    _print_gate_summary(report)
    if args.output:
        print(f"Wrote acceptance report to {args.output}")
    if args.trace:
        print(f"Wrote trace to {args.trace}")
    return 0 if report["overall_pass"] else 1


def _command_pressure(args: argparse.Namespace) -> int:
    report = run_memory_pressure()
    print(json.dumps(report, indent=2, ensure_ascii=False, default=str))
    if args.output:
        _write_json(args.output, report)
        print(f"Wrote pressure report to {args.output}")
    return 0 if report["all_caps_enforced"] else 1


def _command_benchmark(args: argparse.Namespace) -> int:
    comparison = run_benchmark(seed=args.seed, request_count=args.requests)
    report = comparison.to_dict()
    print(
        json.dumps(
            {
                "seed": comparison.seed,
                "requests": comparison.request_count,
                "throughput_ratio": round(comparison.throughput_ratio, 6),
                "p99_ratio": round(comparison.p99_ratio, 6),
                "checkout_p99_ratio": round(comparison.checkout_p99_ratio, 6),
                "baseline": {
                    "throughput_ops_s": report["baseline"]["throughput_ops_s"],
                    "p99_ms": report["baseline"]["p99_latency_ms"],
                },
                "protected": {
                    "throughput_ops_s": report["safe"]["throughput_ops_s"],
                    "p99_ms": report["safe"]["p99_latency_ms"],
                    "failed": report["safe"]["failed"],
                },
            },
            indent=2,
            ensure_ascii=False,
        )
    )
    if args.output:
        _write_json(args.output, report)
        print(f"Wrote benchmark report to {args.output}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="envoy-outlier-ejection-validator",
        description="Deterministic Envoy outlier ejection generation-fencing validator.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    demo = subparsers.add_parser("demo", help="Run the canonical incident and print summary")
    demo.add_argument("--output", help="Write full canonical JSON report")
    demo.set_defaults(func=_command_demo)

    acceptance = subparsers.add_parser("acceptance", help="Run all acceptance gates")
    acceptance.add_argument("--quick", action="store_true", help="Use a smaller benchmark")
    acceptance.add_argument(
        "--output",
        default="artifacts/envoy-outlier-acceptance.json",
        help="Acceptance JSON output path",
    )
    acceptance.add_argument(
        "--trace",
        default="artifacts/envoy-outlier-trace.jsonl",
        help="Canonical JSONL trace output path",
    )
    acceptance.set_defaults(func=_command_acceptance)

    pressure = subparsers.add_parser("pressure", help="Exercise hard memory limits")
    pressure.add_argument("--output", default="artifacts/envoy-memory-pressure.json")
    pressure.set_defaults(func=_command_pressure)

    benchmark = subparsers.add_parser("benchmark", help="Run paired SLO benchmark")
    benchmark.add_argument("--seed", type=int, default=80337)
    benchmark.add_argument("--requests", type=int, default=4_800)
    benchmark.add_argument("--output")
    benchmark.set_defaults(func=_command_benchmark)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except BrokenPipeError:
        return 0
    except Exception as exc:  # pragma: no cover - CLI failure path
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
