#!/usr/bin/env python3
# CS 4254 Project 4: Simple Transport Protocol sender
#
# Usage:  python3 4254send.py <recv_host>:<recv_port>  < input

import socket
import sys
import time

from stp import (ACK, DATA, DATA_SIZE, FIN, MAX_PACKET, log, log_completed,
                 log_recv_ack, log_send_data, make_packet, parse_packet)


RTO = 0.3           # retransmission timeout in seconds
MAX_FIN_TRIES = 15  # give up on the FIN after this many attempts


def wait_for_ack(sock, expected_ack):
    # Wait up to RTO for an ACK carrying expected_ack, skipping corrupt, non-ACK and old ACK packets
    deadline = time.monotonic() + RTO
    while True:
        time_left = deadline - time.monotonic()
        if time_left <= 0:
            return False
        sock.settimeout(time_left)
        try:
            raw, _ = sock.recvfrom(MAX_PACKET)
        except socket.timeout:
            return False
        except ConnectionRefusedError:
            # nobody is listening on the other end
            return False
        ack = parse_packet(raw)
        if ack is None:
            log("[recv corrupt packet]")
            continue
        if ack.type != ACK:
            continue
        log_recv_ack(ack.seq)
        if ack.seq == expected_ack:
            return True


def main():
    if len(sys.argv) != 2 or ":" not in sys.argv[1]:
        sys.exit("usage: python3 4254send.py <recv_host>:<recv_port>")
    host, port = sys.argv[1].rsplit(":", 1)
    dest = (host, int(port))

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    offset = 0  # byte offset of the next new data
    while True:
        chunk = sys.stdin.buffer.read(DATA_SIZE)
        if not chunk:
            break

        packet = make_packet(DATA, offset, chunk)
        expected_ack = offset + len(chunk)
        sock.sendto(packet, dest)
        log_send_data(offset, len(chunk))

        # Resend the same packet until its ACK arrives
        acked = wait_for_ack(sock, expected_ack)
        while not acked:
            log("[timeout] resending %d" % offset)
            sock.sendto(packet, dest)
            log_send_data(offset, len(chunk))
            acked = wait_for_ack(sock, expected_ack)

        offset += len(chunk)

    # The FIN is ACKed with offset + 1 so a late ACK of the last data packet can't end the transfer
    fin_packet = make_packet(FIN, offset)
    fin_ack_value = offset + 1
    sock.sendto(fin_packet, dest)
    fin_tries = 1
    fin_acked = wait_for_ack(sock, fin_ack_value)
    while not fin_acked:
        if fin_tries >= MAX_FIN_TRIES:
            log("[fin not acknowledged]")
            break
        sock.sendto(fin_packet, dest)
        fin_tries = fin_tries + 1
        fin_acked = wait_for_ack(sock, fin_ack_value)

    log_completed()
    sys.exit(0)


if __name__ == "__main__":
    main()
