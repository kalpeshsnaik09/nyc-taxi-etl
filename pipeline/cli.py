"""Command line: python -m pipeline <command>

  run --month 2024-01        run bronze -> silver -> gold for one monthly file
  run --all                  run every month from FIRST_MONTH to LAST_MONTH, in order
  answers [--markdown]       print the six business answers from gold
  break --month M --mode X   put a broken copy of month M in data/inject/ (demo)
  unbreak --month M          remove it
"""
from __future__ import annotations

import argparse
import json
import logging
import sys

from . import answers, broken
from .config import load_settings
from .db import connection
from .qc import QCFailure
from .runner import run_month
from .timeutil import month_range


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(prog="pipeline")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    g = r.add_mutually_exclusive_group(required=True)
    g.add_argument("--month")
    g.add_argument("--all", action="store_true")
    a = sub.add_parser("answers")
    a.add_argument("--markdown", action="store_true")
    b = sub.add_parser("break")
    b.add_argument("--month", required=True)
    b.add_argument("--mode", required=True, choices=sorted(broken.MODES))
    u = sub.add_parser("unbreak")
    u.add_argument("--month", required=True)
    args = p.parse_args(argv)
    settings = load_settings()

    if args.cmd == "run":
        months = month_range(settings.first_month, settings.last_month) if args.all else [args.month]
        for m in months:
            try:
                result = run_month(settings, m)
            except QCFailure as e:
                print(f"BLOCKED {m}: {e}", file=sys.stderr)
                return 2
            print(json.dumps({m: result}, default=str, indent=2))
        return 0
    if args.cmd == "answers":
        with connection(settings, read_only=True) as con:
            res = answers.answer_all(con)
        if args.markdown:
            print(answers.to_markdown(res))
        else:
            for title, cols, rows in res:
                print(f"\n{title}\n  {cols}")
                for row in rows:
                    print(f"  {row}")
        return 0
    if args.cmd == "break":
        print(broken.make_broken(settings, args.month, args.mode))
        return 0
    if args.cmd == "unbreak":
        print("removed" if broken.clear(settings, args.month) else "nothing to remove")
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
