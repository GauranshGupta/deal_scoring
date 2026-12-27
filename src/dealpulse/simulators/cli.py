"""Command-line entry point for the DealPulse event simulator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

from .event_simulator import EventSimulator, SimulatorConfig


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Generate synthetic DealPulse events as JSONL.")
    parser.add_argument("--customers", type=int, default=20, help="Number of customers.")
    parser.add_argument("--restaurants", type=int, default=8, help="Number of restaurants.")
    parser.add_argument(
        "--offers-per-restaurant", type=int, default=5, help="Offers generated per restaurant."
    )
    parser.add_argument(
        "--events", type=int, default=200, help="Number of random events after initial snapshots."
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility.")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Output JSONL path. Defaults to stdout.",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config = SimulatorConfig(
            customer_count=args.customers,
            restaurant_count=args.restaurants,
            offers_per_restaurant=args.offers_per_restaurant,
            random_event_count=args.events,
            seed=args.seed,
        )
        simulator = EventSimulator(config)
        if args.output is None:
            output = sys.stdout
            close_output = False
        else:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            output = args.output.open("w", encoding="utf-8")
            close_output = True

        try:
            for event in simulator.generate():
                output.write(json.dumps(event, ensure_ascii=False) + "\n")
        finally:
            if close_output:
                output.close()
    except (TypeError, ValueError, OSError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
