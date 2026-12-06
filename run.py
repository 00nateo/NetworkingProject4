#!/usr/bin/env python3
"""
CS 4254 Fall 2026 -- Project 4 helper script.

Runs ONE transfer: starts "python3 4254recv.py", reads its port from
"[bound] PORT", starts the network emulator (netsim.py) in front of it, starts
"python3 4254send.py 127.0.0.1:<emulator port>", feeds the sender random data
on STDIN, collects the receiver's STDOUT, compares the two and prints
statistics.

    python3 run.py [--size small|medium|large|huge] [--timeout SEC] [--printlog | --live]
          [network options: --latency MS --delay PCT --reorder PCT --drop PCT
                            --duplicate PCT --corrupt PCT --bandwidth MBPS --seed N]

Sizes: small = 1 KB, medium = 10 KB, large = 100 KB, huge = 1 MB.
Example: python3 run.py --size medium --drop 20 --duplicate 10 --printlog
"""

import json
import os
import random
import re
import signal
import string
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import netsim  # noqa: E402

SIZES = {"small": 1000, "medium": 10000, "large": 100000, "huge": 1000000}

SEND_RE = {
    "[send data]": re.compile(r"\[send data\] \d+ \(\d+\)"),
    "[recv ack]": re.compile(r"\[recv ack\] \d+"),
    "[completed]": re.compile(r"\[completed\]"),
}
RECV_RE = {
    "[bound]": re.compile(r"\[bound\] \d+"),
    "[recv data]": re.compile(r"\[recv data\] \d+ \(\d+\) (ACCEPTED \(in-order\)|IGNORED)"),
    "[completed]": re.compile(r"\[completed\]"),
}


def make_data(nbytes, seed):
    """Printable random text with newlines (easy to eyeball when it's wrong)."""
    rng = random.Random(seed)
    alphabet = string.ascii_letters + string.digits
    out = []
    n = 0
    while n < nbytes:
        line = "".join(rng.choice(alphabet) for _ in range(min(63, nbytes - n - 1))) + "\n"
        out.append(line)
        n += len(line)
    return "".join(out).encode()[:nbytes]


def _kill(proc):
    if proc and proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.kill()
            except OSError:
                pass


STALL_SECONDS = 10     # no packets at all for this long while 4254send.py runs = stuck


def run_transfer(size_bytes, timeout, net, seed=None, live=False, workdir=HERE,
                 stall=STALL_SECONDS):
    """Run one transfer.  Returns a dict of results (see keys below)."""
    res = {"size": size_bytes, "timeout": timeout, "net": net, "seed": seed,
           "passed": False, "reason": "", "data_match": False,
           "send_exit": None, "recv_exit": None, "send_timed_out": False,
           "recv_timed_out": False, "stalled": False, "recv_lingered": False, "elapsed_ms": None, "packets": 0, "bytes": 0,
           "log_ok": False, "log_problems": [], "log": []}
    send_exe = os.path.join(workdir, "4254send.py")
    recv_exe = os.path.join(workdir, "4254recv.py")
    for exe in (send_exe, recv_exe):
        if not os.path.isfile(exe):
            res["reason"] = "could not find %s in %s" % (os.path.basename(exe), workdir)
            return res
    # Run the programs with the same Python 3 that is running this script.
    python = sys.executable or "python3"

    data_seed = seed if seed is not None else random.randrange(1 << 30)
    data = make_data(size_bytes, data_seed)
    log = []                      # (who, line)
    log_lock = threading.Lock()
    received = []
    port_box = {}
    port_ready = threading.Event()

    def reader(stream, who, sink=None):
        for raw in iter(stream.readline, b""):
            if sink is not None:
                sink.append(raw)
                continue
            line = raw.decode("utf-8", "replace").rstrip("\n")
            with log_lock:
                log.append((who, line))
            if live:
                print("%s: %s" % (who, line), flush=True)
            if who == "4254recv" and "port" not in port_box:
                m = re.search(r"\[bound\] (\d+)", line)
                if m:
                    port_box["port"] = int(m.group(1))
                    port_ready.set()
        stream.close()

    try:
        recv = subprocess.Popen([python, recv_exe], cwd=workdir, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                start_new_session=True)
    except OSError as e:
        res["reason"] = "could not start 4254recv.py (%s)" % e.strerror
        return res
    threads = [threading.Thread(target=reader, args=(recv.stderr, "4254recv"), daemon=True),
               threading.Thread(target=reader, args=(recv.stdout, "4254recv-stdout", received),
                                daemon=True)]
    for t in threads:
        t.start()

    deadline_bound = time.monotonic() + 5
    while not port_ready.is_set() and time.monotonic() < deadline_bound and recv.poll() is None:
        port_ready.wait(0.05)
    if "port" not in port_box:
        _kill(recv)
        res["reason"] = ("4254recv.py did not print '[bound] PORT' to STDERR within 5 seconds"
                         if recv.poll() is None or recv.returncode == -9 else
                         "4254recv.py exited (status %s) before printing '[bound] PORT' "
                         "(a Python error? try: python3 4254recv.py)" % recv.returncode)
        res["log"] = log
        return res

    emu = netsim.Emulator(port_box["port"], seed=seed, **net).start()

    t0 = time.monotonic()
    try:
        send = subprocess.Popen([python, send_exe, "127.0.0.1:%d" % emu.port], cwd=workdir,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, start_new_session=True)
    except OSError as e:
        _kill(recv)
        emu.stop()
        res["reason"] = "could not start 4254send.py (%s)" % e.strerror
        res["log"] = log
        return res

    def feeder():
        try:
            send.stdin.write(data)
            send.stdin.close()
        except (BrokenPipeError, OSError):
            pass

    more = [threading.Thread(target=feeder, daemon=True),
            threading.Thread(target=reader, args=(send.stderr, "4254send"), daemon=True),
            threading.Thread(target=reader, args=(send.stdout, "4254send-stdout"), daemon=True)]
    for t in more:
        t.start()
    threads += more

    deadline = t0 + timeout
    end = None
    send_done = None
    while time.monotonic() < deadline:
        if send.poll() is not None and recv.poll() is not None:
            end = time.monotonic()
            break
        # A working stop-and-wait sender retransmits within a second or so; if
        # nothing at all has crossed the network for `stall` seconds while the
        # sender is still running, the transfer is stuck -- stop waiting.
        if (stall and send.poll() is None
                and time.monotonic() - max(t0, emu.last_activity) > stall):
            res["stalled"] = True
            break
        # Likewise, once the sender has exited the receiver must finish too:
        # give it `stall` seconds after the last packet / the sender's exit.
        if send.poll() is not None and send_done is None:
            send_done = time.monotonic()
        if (stall and send_done is not None and recv.poll() is None
                and time.monotonic() - max(send_done, emu.last_activity) > stall):
            res["recv_lingered"] = True
            break
        time.sleep(0.01)
    if end is None:
        end = time.monotonic()
        res["send_timed_out"] = send.poll() is None
        res["recv_timed_out"] = recv.poll() is None
        _kill(send)
        _kill(recv)
    send.wait()
    recv.wait()
    for t in threads:
        t.join(timeout=2)
    emu.stop()

    got = b"".join(received)
    res.update({
        "elapsed_ms": (end - t0) * 1000.0,
        "packets": emu.stats["packets"],
        "bytes": emu.stats["bytes"],
        "emulator": emu.stats,
        "data_match": got == data,
        "received_bytes": len(got),
        "send_exit": None if res["send_timed_out"] else send.returncode,
        "recv_exit": None if res["recv_timed_out"] else recv.returncode,
        "log": log,
    })

    # Log-format check (required messages present)
    send_lines = [l for w, l in log if w == "4254send"]
    recv_lines = [l for w, l in log if w == "4254recv"]
    probs = []
    for name, rx in SEND_RE.items():
        if not any(rx.search(l) for l in send_lines):
            probs.append("4254send.py never printed %s" % name)
    for name, rx in RECV_RE.items():
        if not any(rx.search(l) for l in recv_lines):
            probs.append("4254recv.py never printed %s" % name)
    stray = [l for w, l in log if w == "4254send-stdout"]
    if stray:
        probs.append("4254send.py wrote to STDOUT (only the receiver may write data to STDOUT)")
    res["log_problems"] = probs
    res["log_ok"] = not probs

    # Verdict
    reasons = []
    if res["stalled"]:
        reasons.append("stuck: no packets crossed the network for %g s while 4254send.py was "
                       "still running (lost packet never retransmitted?)" % stall)
    elif res["recv_lingered"]:
        reasons.append("4254recv.py was still running %g s after 4254send.py exited and the last "
                       "packet arrived (receiver must exit once the transfer is complete)" % stall)
    elif res["send_timed_out"] or res["recv_timed_out"]:
        who = " and ".join(n for n, t in (("4254send.py", res["send_timed_out"]),
                                          ("4254recv.py", res["recv_timed_out"])) if t)
        reasons.append("timed out after %g s (%s still running)" % (timeout, who))
    if not res["data_match"]:
        reasons.append("data mismatch (sent %d bytes, receiver printed %d)" % (len(data), len(got)))
    if res["send_exit"] not in (0, None):
        reasons.append("4254send.py exited with status %s (a Python error? see --printlog)" % res["send_exit"])
    if res["recv_exit"] not in (0, None):
        reasons.append("4254recv.py exited with status %s (a Python error? see --printlog)" % res["recv_exit"])
    res["passed"] = not reasons
    res["reason"] = "; ".join(reasons)
    res["_data"] = data
    res["_got"] = got
    return res


def sorted_log(log):
    def key(item):
        who, line = item
        return (line.split(" ", 1)[0], who)
    return ["%s: %s" % (w, l) for w, l in sorted(log, key=key)]


def main():
    p = netsim.build_parser("Run one 4254send.py -> 4254recv.py transfer through the network emulator.")
    p.add_argument("--size", choices=sorted(SIZES, key=SIZES.get), default="small",
                   help="amount of data: small 1KB, medium 10KB, large 100KB, huge 1MB")
    p.add_argument("--timeout", type=float, default=120.0,
                   help="seconds before both programs are killed (default 120; a stuck "
                        "transfer is stopped much earlier, see --stall)")
    p.add_argument("--stall", type=float, default=STALL_SECONDS,
                   help="stop early if no packets flow for this many seconds while the "
                        "sender runs (default %d, 0 = never)" % STALL_SECONDS)
    g = p.add_mutually_exclusive_group()
    g.add_argument("--printlog", action="store_true",
                   help="print the merged, time-sorted debug output of both programs")
    g.add_argument("--live", action="store_true", help="print debug output as it happens")
    p.add_argument("--json", action="store_true", help=argparse_suppress())
    args = p.parse_args()
    for name in ("delay", "reorder", "drop", "duplicate", "corrupt"):
        if not 0 <= getattr(args, name) <= 100:
            p.error("--%s must be between 0 and 100" % name)

    net = netsim.emulator_kwargs(args)
    seed = net.pop("seed")
    res = run_transfer(SIZES[args.size], args.timeout, net, seed=seed,
                       live=args.live and not args.json, stall=args.stall)

    if args.json:
        out = {k: v for k, v in res.items() if not k.startswith("_") and k != "log"}
        print(json.dumps(out))
        sys.exit(0 if res["passed"] else 1)

    if args.printlog:
        for line in sorted_log(res["log"]):
            print(line)
        print()
    if res["elapsed_ms"] is None:
        print("Error: " + res["reason"])
        sys.exit(2)
    secs = res["elapsed_ms"] / 1000.0
    print("Time elapsed: %.3f ms" % res["elapsed_ms"])
    print("Packets sent: %d" % res["packets"])
    print("Bytes sent: %d" % res["bytes"])
    print("Effective goodput: %.3f Kb/s  (%.3f KB/s)"
          % (8 * res["size"] / 1000.0 / secs, res["size"] / 1000.0 / secs))
    print("Data match: %s" % ("Yes" if res["data_match"] else "No"))
    print("Sender exit: %s   Receiver exit: %s"
          % ("KILLED" if res["send_timed_out"] else res["send_exit"],
             "KILLED" if res["recv_timed_out"] else res["recv_exit"]))
    if res["log_problems"]:
        print("Log format problems: " + "; ".join(res["log_problems"]))
    print("Result: %s" % ("PASS" if res["passed"] else "FAIL -- " + res["reason"]))
    if not res["data_match"] and res["received_bytes"] and res["size"] <= 10000:
        print("\nSENT:\n%s\nRECEIVED:\n%s" % (res["_data"].decode(errors="replace"),
                                              res["_got"].decode(errors="replace")))
    sys.exit(0 if res["passed"] else 1)


def argparse_suppress():
    import argparse
    return argparse.SUPPRESS


if __name__ == "__main__":
    main()
