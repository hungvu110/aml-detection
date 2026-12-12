"""aml-gen command line (grows with each step)."""
from __future__ import annotations

import argparse
import sys

from aml_datagen.config import load_config


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="aml-gen")
    p.add_argument("--config", default="datagen/configs/datagen.yaml")
    p.add_argument("--endpoint", help="override landing.endpoint, e.g. file:///tmp/landing for a local dry run")
    sub = p.add_subparsers(dest="group", required=True)

    os_ = sub.add_parser("opensanctions").add_subparsers(dest="cmd", required=True)
    pin = os_.add_parser("pin")
    pin.add_argument("--snapshot", choices=["S0", "S1"], default="S0")
    am = sub.add_parser("amlgentex").add_subparsers(dest="cmd", required=True)
    am.add_parser("run")
    am.add_parser("inspect")
    nm = sub.add_parser("names").add_subparsers(dest="cmd", required=True)
    nm.add_parser("build")
    st = sub.add_parser("staging").add_subparsers(dest="cmd", required=True)
    st.add_parser("build")
    pr = st.add_parser("prune")
    pr.add_argument("--before", required=True)
    pr.add_argument("--dry-run", action="store_true")
    rp = sub.add_parser("replay")
    rp.add_argument("--date")
    rp.add_argument("--from", dest="start")
    rp.add_argument("--to", dest="end")
    rp.add_argument("--redrop", action="store_true")
    rp.add_argument("--snapshot", choices=["S0", "S1"], default=None)
    ibm = sub.add_parser("ibm").add_subparsers(dest="cmd", required=True)
    ps = ibm.add_parser("presplit")
    ps.add_argument("--variant", required=True)
    ps.add_argument("--limit", type=int, default=None, help="only the first N rows (CI slices)")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    cfg = load_config(args.config)
    if args.endpoint:
        cfg.raw["landing"]["endpoint"] = args.endpoint
    if args.group == "opensanctions" and args.cmd == "pin":
        from aml_datagen.sources import opensanctions
        print(opensanctions.pin(cfg, args.snapshot))
        return 0
    if args.group == "amlgentex":
        from aml_datagen.sources import amlgentex
        if args.cmd == "run":
            for k in range(int(cfg.amlgentex["shards"])):
                print(amlgentex.run(cfg, k))
        else:
            print(amlgentex.inspect(cfg))
        return 0
    if args.group == "names":
        from aml_datagen.naming import plant
        print(plant.build_names(cfg))
        return 0
    if args.group == "staging":
        from aml_datagen.landing import replay
        from aml_datagen.landing import staging
        if args.cmd == "build":
            print({k: (len(v) if hasattr(v, "__len__") else v) for k, v in staging.build(cfg).items()})
        else:
            for e in replay.prune(cfg, args.before, dry_run=args.dry_run):
                print(e)
        return 0
    if args.group == "replay":
        from aml_datagen.landing import replay
        from aml_datagen.landing.store import LandingUnavailable
        try:
            if args.date:
                res = replay.replay_day(cfg, args.date, redrop=args.redrop, snapshot=args.snapshot)
            else:
                res = replay.replay_range(cfg, args.start, args.end, redrop=args.redrop)
        except LandingUnavailable as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        for r in res:
            print(r)
        return 0
    if args.group == "ibm" and args.cmd == "presplit":
        from aml_datagen.sources import ibm_presplit
        rep = ibm_presplit.presplit(cfg, args.variant, args.limit)
        print({k: v for k, v in rep.items() if k != "days"})
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
