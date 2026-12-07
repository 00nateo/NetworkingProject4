#!/usr/bin/env python3
#
# CS 4254 Fall 2026 -- Project 4: Simple Transport Protocol
# 4254send.py -- STARTER CODE
#
# Usage:  python3 4254send.py <recv_host>:<recv_port>  < input
#
# What this starter does: reads STDIN in DATA_SIZE chunks and sends them one at
# a time, waiting for each ACK before sending the next.  It works ONLY on a
# perfect network: one lost, duplicated, delayed or corrupted packet and it
# hangs or breaks.  Your job is to make it reliable (stop-and-wait ARQ).
#
# Look for the TODO comments.
#
import socket
import sys
import time

from stp import (ACK, DATA, DATA_SIZE, FIN, MAX_PACKET, log, log_completed,
                 log_recv_ack, log_send_data, make_packet, parse_packet)


RTO = 0.3 #retransmission timeout in seconds
MAX_FIN_TRIES = 15 #give up on the FIN after this many attempts

# wait for up to RTO for an ACK carrying expected_ack
# returns true if the right ACK arrived and FALSE if the timer ran out, skip corrupted packs and non-ack packes and old duplicate ACKS

def wait_for_ack(sock, expected_ack):
    deadline = time.monotonic() + RTO
    while True :
        time_left = deadline - time.monotonic()
        if time_left <= 0:
            return False
        sock.settimeout(time_left)
        try:
            raw, _  = sock.recvfrom(MAX_PACKET)
        except socket.timeout:
            return False
        except ConnectionRefusedError:
            #nobody is listening on the other end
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
    # TODO: use a timeout so a lost packet doesn't block you forever, e.g.
    #       sock.settimeout(<retransmission timeout in seconds>)
    #       and catch socket.timeout around sock.recvfrom().

    offset = 0                                  # byte offset of the next new data
    while True:
        chunk = sys.stdin.buffer.read(DATA_SIZE)
        if not chunk:
            break

        packet = make_packet(DATA, offset, chunk)
        expected_ack = offset + len(chunk)
        sock.sendto(packet, dest)
        log_send_data(offset, len(chunk))

        # Wait for the ACK of this packet.
        # TODO: this loop must survive lost packets (retransmit on timeout),
        #       duplicate/old ACKs, corrupted ACKs and delayed ACKs.
        acked = wait_for_ack(sock,expected_ack)
        while not acked:
            log("[timeout] resending %d" % offset)
            sock.sendto(packet,dest)
            log_send_data(offset,len(chunk))
            acked = wait_for_ack(sock,expected_ack)

        # raw, _ = sock.recvfrom(MAX_PACKET)
        # ack = parse_packet(raw)
        # if ack is None or ack.type != ACK:
        #     log("[recv corrupt packet]")
        #     continue                            # BUG on purpose: chunk is never resent
        # log_recv_ack(ack.seq)


        offset += len(chunk)

    # Tell the receiver we are done.
    # TODO: the FIN can be lost too -- retransmit it until it is acknowledged
    #       (give up after a reasonable number of tries; the receiver may have
    #       already finished and exited).
    sock.sendto(make_packet(FIN, offset), dest)
    fin_tries = 1
    fin_acked = wait_for_ack(sock,offset)
    while not fin_acked:
        if fin_tries >= MAX_FIN_TRIES:
            log("[fin not acknowledged]")
            break
        sock.sendto(make_packet(FIN,offset), dest)
        fin_tries = fin_tries + 1
        fin_acked = wait_for_ack(sock, offset)

    log_completed()
    sys.exit(0)


if __name__ == "__main__":
    main()
