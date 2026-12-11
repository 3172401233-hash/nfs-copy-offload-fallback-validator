"""Command-line entry point for the NFS copy fallback validator."""

from __future__ import annotations

import argparse
import json

from .benchmark import BenchmarkConfig, run_benchmark
from .scenarios import run_chaos_scenario


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--benchmark", action="store_true", help="run the SLO workload")
    parser.add_argument("--jobs", type=int, default=120)
    parser.add_argument("--seed", type=int, default=82020)
    args = parser.parse_args(argv)

    if args.benchmark:
        report = run_benchmark(BenchmarkConfig(jobs=args.jobs, seed=args.seed))
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        return 0 if report.ok else 1

    report = run_chaos_scenario()
    print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
    return 0 if report.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
