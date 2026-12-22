"""CPU cost of the pure shipment-intelligence core per GPS fix.

Replays every simulator scenario (movement state machine, route projection,
ETA, delay classification) in process, with no database, Kafka or Redis. It
bounds the CPU the engine adds per event; the transaction cost (row locks,
inserts) is measured end to end with the Docker stack, not here.

    python loadtest/intelligence_core_bench.py [--runs 30] [--seed 7]
"""

from __future__ import annotations

import argparse
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from simulator import scenarios  # noqa: E402
from tests.test_simulator_scenarios import replay  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()

    journeys = [
        journey
        for name in scenarios.NAMES
        for journey in scenarios.build(name, seed=args.seed, fleet_size=5).journeys
    ]
    fixes = sum(len(journey.fixes) for journey in journeys)
    for _ in range(3):  # warm-up
        for journey in journeys:
            replay(journey)
    per_fix_us = []
    for _ in range(args.runs):
        started = time.perf_counter()
        for journey in journeys:
            replay(journey)
        per_fix_us.append((time.perf_counter() - started) / fixes * 1e6)
    per_fix_us.sort()
    p90 = per_fix_us[min(len(per_fix_us) - 1, int(0.9 * len(per_fix_us)))]
    print(f"journeys={len(journeys)} fixes_per_run={fixes} runs={args.runs}")
    print(
        f"CPU per fix: median={statistics.median(per_fix_us):.1f} us "
        f"p90={p90:.1f} us min={per_fix_us[0]:.1f} us"
    )


if __name__ == "__main__":
    main()
