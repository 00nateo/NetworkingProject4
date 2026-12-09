#!/usr/bin/env python3
# CS 4254 Project 4: Simple Transport Protocol receiver
#
# Usage:  python3 4254recv.py  > output

import socket
import sys

from stp import (ACK, DATA, FIN, MAX_PACKET, log, log_bound, log_completed,
                 log_recv_data, make_packet, parse_packet)


LINGER = 2.0  # seconds to keep answering after the FIN before exiting


def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 0))  # port 0 = let the OS pick one
    log_bound(sock.getsockname()[1])

    out = sys.stdout.buffer
    expected = 0  # next byte offset we want

    while True:
        raw, addr = sock.recvfrom(MAX_PACKET)
        pkt = parse_packet(raw)
        if pkt is None:
            log("[recv corrupt packet]")
            continue

        if pkt.type == DATA:
            # Accept only the next in-order packet, ignore the rest, and ACK both
            if pkt.seq == expected:
                out.write(pkt.payload)
                out.flush()
                log_recv_data(pkt.seq, len(pkt.payload), True)
                expected = pkt.seq + len(pkt.payload)
            else:
                log_recv_data(pkt.seq, len(pkt.payload), False)
            sock.sendto(make_packet(ACK, expected), addr)

        elif pkt.type == FIN:
            # ACK the FIN with expected + 1 so the sender can tell it apart from a data ACK
            fin_ack = make_packet(ACK, expected + 1)
            sock.sendto(fin_ack, addr)

            # Keep answering until LINGER seconds pass with no packets in case our ACK was lost
            sock.settimeout(LINGER)
            while True:
                try:
                    raw, addr2 = sock.recvfrom(MAX_PACKET)
                except socket.timeout:
                    break
                pkt2 = parse_packet(raw)
                if pkt2 is None:
                    log("[recv corrupt packet]")
                    continue
                if pkt2.type == FIN:
                    sock.sendto(fin_ack, addr2)
                elif pkt2.type == DATA:
                    log_recv_data(pkt2.seq, len(pkt2.payload), False)
                    sock.sendto(make_packet(ACK, expected), addr2)

            log_completed()
            sys.exit(0)


if __name__ == "__main__":
    main()
