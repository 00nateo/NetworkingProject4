#!/usr/bin/env python3
"""
CS 4254 Fall 2026 -- Project 4 test script.

Runs your 4254send.py / 4254recv.py through a series of network conditions using
the emulator, and prints PASS/FAIL for each.  The grader runs these SAME
tests (with different random seeds), so if a test fails here it will fail
when graded.

    python3 test.py                 run all tests (seed 1)
    python3 test.py --seed 7        same tests, different random packet losses etc.
    python3 test.py --only 8 12     run just tests 8 and 12
    python3 test.py --list          show the tests and the run.py command for each
    python3 test.py -v              show why a test failed

Each test passes when, within its time limit, the receiver printed exactly
the data the sender read, and both programs exited with status 0.  A test is
stopped early (and fails) if no packets at all flow for 10 seconds while the
sender is still running -- that means a lost packet was never retransmitted.
"""

import argparse
import importlib.machinery
import importlib.util
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)


def _load_run():
    loader = importlib.machinery.SourceFileLoader("p4run", os.path.join(HERE, "run.py"))
    spec = importlib.util.spec_from_loader("p4run", loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


# (number, name, size, network options, time limit in seconds)
# Time limits are generous for a stop-and-wait protocol with a sensible
# retransmission timeout (a few hundred ms).
TESTS = [
    # --- basic, reliable network --------------------------------------------
    (1,  "Small, perfect network",                    "small",  {},                                  10),
    (2,  "Medium, perfect network",                   "medium", {},                                  15),
    (3,  "Large, perfect network",                    "large",  {},                                  30),
    (4,  "Medium, 100 ms latency",                    "medium", {"latency": 100},                    30),
    (5,  "Required log messages (medium, perfect)",   "medium", {},                                  15),
    # --- unreliable network ----------------------------------------------------
    (6,  "Medium, 100% duplicate",                    "medium", {"duplicate": 100},                  20),
    (7,  "Medium, 20% drop",                          "medium", {"drop": 20},                        30),
    (8,  "Medium, 50% drop",                          "medium", {"drop": 50},                        120),
    (9,  "Medium, 50% delay + 10% drop",              "medium", {"delay": 50, "drop": 10},           45),
    (10, "Medium, 30% reorder + 10% duplicate",       "medium", {"reorder": 30, "duplicate": 10},    45),
    (11, "Medium, 20% corrupt",                       "medium", {"corrupt": 20},                     30),
    (12, "Medium, 25% duplicate + 25% delay",         "medium", {"duplicate": 25, "delay": 25},      30),
    (13, "Large, 5% of everything",                   "large",  {"drop": 5, "duplicate": 5, "delay": 5,
                                                                 "reorder": 5, "corrupt": 5},         90),
    (14, "Large, 10% drop/dup/delay/corrupt",         "large",  {"drop": 10, "duplicate": 10,
                                                                 "delay": 10, "corrupt": 10},         120),
]
SIZES_KB = {"small": "1 KB", "medium": "10 KB", "large": "100 KB", "huge": "1 MB"}


def run_command(size, net, limit, seed):
    opts = " ".join("--%s %g" % (k, v) for k, v in net.items())
    return ("python3 run.py --size %s %s --timeout %g --seed %d"
            % (size, opts, limit, seed)).replace("  ", " ")


def main():
    ap = argparse.ArgumentParser(description="Project 4 test suite")
    ap.add_argument("--seed", type=int, default=1, help="base random seed (default 1)")
    ap.add_argument("--only", type=int, nargs="+", help="test numbers to run")
    ap.add_argument("--list", action="store_true", help="list the tests and exit")
    ap.add_argument("-v", "--verbose", action="store_true", help="explain failures")
    ap.add_argument("--json", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--workdir", default=HERE, help=argparse.SUPPRESS)
    args = ap.parse_args()

    tests = [t for t in TESTS if not args.only or t[0] in args.only]
    if args.list:
        for num, name, size, net, limit in tests:
            print("%2d. %-45s %s" % (num, name, run_command(size, net, limit, args.seed * 1000 + num)))
        return

    run = _load_run()
    results = []
    if not args.json:
        print("Project 4 tests (seed %d)\n" % args.seed)
    section = None
    for num, name, size, net, limit in tests:
        sec = "Basic tests (reliable network)" if num <= 5 else "Unreliable network tests"
        if sec != section and not args.json:
            print(sec)
            section = sec
        if not args.json:
            print("  %2d. %-46s" % (num, name), end="", flush=True)
        r = run.run_transfer(run.SIZES[size], limit, dict(net), seed=args.seed * 1000 + num,
                             workdir=args.workdir)
        passed = r["passed"] and (r["log_ok"] if num == 5 else True)
        reason = r["reason"]
        if num == 5 and r["passed"] and not r["log_ok"]:
            reason = "; ".join(r["log_problems"])
        results.append({"test": num, "name": name, "passed": passed, "reason": reason,
                        "elapsed_ms": r["elapsed_ms"], "bytes": r["bytes"],
                        "packets": r["packets"]})
        if not args.json:
            t = "" if r["elapsed_ms"] is None else "%6.1f s" % (r["elapsed_ms"] / 1000)
            print("[%s] %s" % ("PASS" if passed else "FAIL", t))
            if not passed and args.verbose:
                print("        why: %s" % reason)
                print("        rerun with: %s --printlog" % run_command(size, net, limit,
                                                                         args.seed * 1000 + num))

    npass = sum(r["passed"] for r in results)
    if args.json:
        print(json.dumps({"seed": args.seed, "passed": npass, "total": len(results),
                          "results": results}))
        return
    print("\nPassed %d of %d tests." % (npass, len(results)))
    if npass < len(results) and not args.verbose:
        print("Run  python3 test.py -v  to see why tests failed.")
    sys.exit(0 if npass == len(results) else 1)


if __name__ == "__main__":
    main()
