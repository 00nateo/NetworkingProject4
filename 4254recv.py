#!/usr/bin/env python3
#
# CS 4254 Fall 2026 -- Project 4: Simple Transport Protocol
# 4254recv.py -- STARTER CODE
#
# Usage:  python3 4254recv.py  > output
#
# Binds to a random UDP port on 127.0.0.1, prints "[bound] PORT" to STDERR,
# then writes the data it receives to STDOUT.
#
# What this starter does: accepts every DATA packet as if it were the next
# one, ACKs it, and exits as soon as it sees a FIN.  It works ONLY on a
# perfect network.  Your job is to make it reliable (stop-and-wait ARQ).
#
# Look for the TODO comments.
#
import socket
import sys

from stp import (ACK, DATA, FIN, MAX_PACKET, log, log_bound, log_completed,
                 log_recv_data, make_packet, parse_packet)


def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 0))                 # port 0 = let the OS pick one
    log_bound(sock.getsockname()[1])

    out = sys.stdout.buffer
    expected = 0                                # next byte offset we want

    while True:
        raw, addr = sock.recvfrom(MAX_PACKET)
        pkt = parse_packet(raw)
        if pkt is None:
            log("[recv corrupt packet]")
            continue                            # damaged: ignore it

        if pkt.type == DATA:
            # TODO: only accept the packet if it is the one you expect
            #       (pkt.seq == expected).  Duplicates and old packets must be
            #       IGNORED -- but still ACKed, because your previous ACK may
            #       have been lost.
            if pkt.seq == expected:
                #next byte needed
                out.write(pkt.payload)
                out.flush()
                log_recv_data(pkt.seq, len(pkt.payload), True)
                expected = pkt.seq + len(pkt.payload)
            else:
                log_recv_data(pkt.seq, len(pkt.payload), False)
            sock.sendto(make_packet(ACK, expected), addr)

        elif pkt.type == FIN:
            # TODO: acknowledge the FIN, and don't exit immediately: the ACK
            #       may be lost, so keep answering repeated FINs for a little
            #       while (e.g. until ~2 seconds pass with no packets), then exit.
            #       Also make sure the FIN really comes after all the data.
            sock.sendto(make_packet(ACK, expected), addr)
            sock.settimeout(2.0)
            while True:
                try:
                    raw, addr2 = sock.recvfrom(MAX_PACKET)
                except socket.timeout:
                    break
                pkt2 = parse_packet(raw)
                if pkt2 is None:
                    continue
                if pkt2.type == FIN:
                    sock.sendto(make_packet(ACK, expected), addr2)
                elif pkt2.type == DATA:
                    sock.sendto(make_packet(ACK, expected), addr2)

                
            log_completed()
            sys.exit(0)


if __name__ == "__main__":
    main()
