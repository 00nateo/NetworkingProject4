#!/usr/bin/env python3
"""
CS 4254 Fall 2026 -- Project 4: user-space unreliable-network emulator.

A UDP proxy that sits between 4254send.py and 4254recv.py on this machine and
drops, duplicates, delays/reorders and corrupts packets in BOTH directions.
It needs no special privileges, so it runs anywhere (rlogin, your laptop).

    sender  --UDP-->  netsim (127.0.0.1:E)  --UDP-->  receiver (127.0.0.1:R)
    sender  <--UDP--  netsim                <--UDP--  receiver

You normally don't run this by hand -- run.py and test.py start it for you.
To use it manually:

    terminal 1:  python3 4254recv.py > out.txt      -> prints "[bound] R"
    terminal 2:  python3 netsim.py R --drop 20      -> prints "netsim listening on 127.0.0.1:E"
    terminal 3:  python3 4254send.py 127.0.0.1:E < in.txt

Options (all percentages are 0-100, applied independently to every packet):
  --latency MS     one-way delay added to every packet        (default 10)
  --delay PCT      % of packets that get an extra random delay of up to
                   4*latency+20 ms, so they arrive late/out of order (default 0)
  --reorder PCT    % of packets held back until the next packet in the same
                   direction has been delivered (swaps neighbours), or for
                   2*latency+30 ms if no other packet comes       (default 0)
  --drop PCT       % of packets silently lost                     (default 0)
  --duplicate PCT  % of packets delivered twice                   (default 0)
  --corrupt PCT    % of packets with 1-3 random bytes flipped     (default 0)
  --bandwidth MBPS link rate in Mbit/s per direction, 0 = unlimited (default 0)
  --seed N         random seed, for reproducible runs             (default: random)
"""

import argparse
import heapq
import random
import select
import socket
import sys
import threading
import time


class Emulator:
    """Unreliable UDP relay between one sender and one receiver on localhost."""

    def __init__(self, recv_port, latency=10.0, delay=0.0, reorder=0.0, drop=0.0,
                 duplicate=0.0, corrupt=0.0, bandwidth=0.0, seed=None, host="127.0.0.1"):
        self.recv_addr = (host, int(recv_port))
        self.latency = latency / 1000.0
        self.delay = delay / 100.0
        self.reorder = reorder / 100.0
        self.drop = drop / 100.0
        self.duplicate = duplicate / 100.0
        self.corrupt = corrupt / 100.0
        self.bandwidth = bandwidth * 1e6 / 8.0        # bytes per second, 0 = unlimited
        self.rng = random.Random(seed)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((host, 0))
        self.port = self.sock.getsockname()[1]
        self.sender_addr = None
        self.last_activity = time.monotonic()      # when a packet last arrived
        self._queue = []           # heap of (deliver_time, counter, data, dest)
        self._counter = 0
        self._link_free = {"fwd": 0.0, "rev": 0.0}
        self._held = {"fwd": None, "rev": None}       # packet waiting to be reordered
        self._stop = threading.Event()
        self._thread = None
        # statistics: what the two programs handed to the network
        self.stats = {"packets": 0, "bytes": 0,
                      "fwd_packets": 0, "fwd_bytes": 0,      # sender -> receiver
                      "rev_packets": 0, "rev_bytes": 0,      # receiver -> sender
                      "dropped": 0, "duplicated": 0, "delayed": 0,
                      "reordered": 0, "corrupted": 0}

    # ------------------------------------------------------------------ plumbing
    def start(self):
        self._thread = threading.Thread(target=self.serve, daemon=True)
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2)
        try:
            self.sock.close()
        except OSError:
            pass

    def serve(self):
        while not self._stop.is_set():
            now = time.monotonic()
            timeout = 0.05
            if self._queue:
                timeout = max(0.0, min(timeout, self._queue[0][0] - now))
            try:
                readable, _, _ = select.select([self.sock], [], [], timeout)
            except (OSError, ValueError):
                return
            if readable:
                try:
                    data, addr = self.sock.recvfrom(65535)
                except OSError:
                    continue
                self._arrive(data, addr)
            self._flush_due()

    # ------------------------------------------------------------------- logic
    def _arrive(self, data, addr):
        self.last_activity = time.monotonic()
        if addr == self.recv_addr:
            if self.sender_addr is None:
                return                     # receiver talking before any sender
            direction, dest = "rev", self.sender_addr
        else:
            self.sender_addr = addr        # whoever is not the receiver is the sender
            direction, dest = "fwd", self.recv_addr
        self.stats["packets"] += 1
        self.stats["bytes"] += len(data)
        self.stats[direction + "_packets"] += 1
        self.stats[direction + "_bytes"] += len(data)

        if self.rng.random() < self.drop:
            self.stats["dropped"] += 1
            return
        copies = 1
        if self.rng.random() < self.duplicate:
            copies = 2
            self.stats["duplicated"] += 1
        for _ in range(copies):
            pkt = data
            if self.rng.random() < self.corrupt:
                pkt = self._damage(pkt)
                self.stats["corrupted"] += 1
            self._schedule(pkt, dest, direction)

    def _damage(self, data):
        buf = bytearray(data)
        if not buf:
            return bytes(buf)
        for _ in range(self.rng.randint(1, 3)):
            i = self.rng.randrange(len(buf))
            buf[i] ^= self.rng.randint(1, 255)
        return bytes(buf)

    def _schedule(self, data, dest, direction):
        now = time.monotonic()
        # serialization delay on a rate-limited link
        start = now
        if self.bandwidth > 0:
            start = max(now, self._link_free[direction])
            self._link_free[direction] = start + len(data) / self.bandwidth
            start = self._link_free[direction]
        deliver = start + self.latency
        if self.rng.random() < self.delay:
            deliver += self.rng.uniform(0, 4 * self.latency + 0.020)
            self.stats["delayed"] += 1

        held = self._held[direction]
        if held is not None:
            # deliver the held-back packet just after this one
            self._held[direction] = None
            self._push(deliver, data, dest)
            self._push(max(deliver + 0.0005, held[0]), held[1], held[2])
            return
        if self.reorder > 0 and self.rng.random() < self.reorder:
            self.stats["reordered"] += 1
            self._held[direction] = (deliver, data, dest)
            # if nothing else comes along, release it after a while anyway
            self._push(deliver + 2 * self.latency + 0.030, None, (direction, data))
            return
        self._push(deliver, data, dest)

    def _push(self, when, data, dest):
        self._counter += 1
        heapq.heappush(self._queue, (when, self._counter, data, dest))

    def _flush_due(self):
        now = time.monotonic()
        while self._queue and self._queue[0][0] <= now:
            _, _, data, dest = heapq.heappop(self._queue)
            if data is None:                       # reorder release timer
                direction, held_data = dest
                held = self._held[direction]
                if held is not None and held[1] is held_data:
                    self._held[direction] = None
                    data, dest = held[1], held[2]
                else:
                    continue
            try:
                self.sock.sendto(data, dest)
            except OSError:
                pass


MANUAL_USE = """how to use it by hand (run.py and test.py normally do all this for you):
  terminal 1:  python3 4254recv.py > out.txt      prints "[bound] R" (R = its port)
  terminal 2:  python3 netsim.py R --drop 20      prints "netsim listening on 127.0.0.1:E"
  terminal 3:  python3 4254send.py 127.0.0.1:E < in.txt
  then compare:  cmp in.txt out.txt   (stop netsim with Ctrl-C)

percentages are 0-100 and apply independently to every packet, in both
directions (data and ACKs)."""


def build_parser(prog_description=None, epilog=None):
    p = argparse.ArgumentParser(description=prog_description, epilog=epilog,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--latency", type=float, default=10.0, metavar="MS",
                   help="one-way delay added to every packet, in ms (default 10)")
    p.add_argument("--delay", type=float, default=0.0, metavar="PCT",
                   help="%% of packets given an extra random delay of up to "
                        "4*latency+20 ms (they arrive late)")
    p.add_argument("--reorder", type=float, default=0.0, metavar="PCT",
                   help="%% of packets held back until after the next packet "
                        "(or 2*latency+30 ms if none comes)")
    p.add_argument("--drop", type=float, default=0.0, metavar="PCT", help="%% of packets lost")
    p.add_argument("--duplicate", type=float, default=0.0, metavar="PCT",
                   help="%% of packets delivered twice")
    p.add_argument("--corrupt", type=float, default=0.0, metavar="PCT",
                   help="%% of packets with 1-3 random bytes changed")
    p.add_argument("--bandwidth", type=float, default=0.0, metavar="MBPS",
                   help="link rate in Mbit/s per direction (default 0 = unlimited)")
    p.add_argument("--seed", type=int, default=None, metavar="N",
                   help="random seed: same seed = same sequence of random decisions")
    return p


def emulator_kwargs(args):
    return dict(latency=args.latency, delay=args.delay, reorder=args.reorder, drop=args.drop,
                duplicate=args.duplicate, corrupt=args.corrupt, bandwidth=args.bandwidth,
                seed=args.seed)


def main():
    p = build_parser("Unreliable-network emulator (UDP proxy) for CS 4254 Project 4.",
                     epilog=MANUAL_USE)
    p.add_argument("recv_port", type=int, help="port printed by 4254recv.py ([bound] PORT)")
    args = p.parse_args()
    for name in ("delay", "reorder", "drop", "duplicate", "corrupt"):
        if not 0 <= getattr(args, name) <= 100:
            p.error("--%s must be between 0 and 100" % name)
    emu = Emulator(args.recv_port, **emulator_kwargs(args))
    print("netsim listening on 127.0.0.1:%d, forwarding to receiver on 127.0.0.1:%d"
          % (emu.port, args.recv_port), flush=True)
    print("start your sender with:  python3 4254send.py 127.0.0.1:%d   (Ctrl-C to stop netsim)" % emu.port,
          flush=True)
    try:
        emu.serve()
    except KeyboardInterrupt:
        pass
    s = emu.stats
    print("\nnetsim: %d packets / %d bytes sent by the programs; dropped %d, duplicated %d, "
          "delayed %d, reordered %d, corrupted %d"
          % (s["packets"], s["bytes"], s["dropped"], s["duplicated"], s["delayed"],
             s["reordered"], s["corrupted"]))


if __name__ == "__main__":
    main()
