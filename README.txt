CS4254 Project 4 - Simple Transport Protocol README
12/09/2026

Nate Obcemea (nateo) Denis Melara (denismel)

High-level approach:
The sender and receiver use stop-and-wait over a single UDP socket each, with
the packet format from stp.py. Every DATA packet carries the byte offset of its
first byte, and every ACK carries the next offset the receiver expects, so an
ACK is cumulative and the sender knows exactly which value it is waiting for.

The sender reads stdin in 1000-byte chunks, builds one packet, sends it, and
keeps a copy until it is acknowledged. wait_for_ack() computes a deadline of
RTO (0.3 seconds) from when the packet was sent and sets the socket timeout to
whatever time is left on each loop. Because of that, a corrupt packet, a
non-ACK packet, or an old duplicate ACK is skipped without restarting the
timer, so a stream of junk can't keep the sender waiting forever. If the
deadline passes the same packet is resent and logged again, and the sender only
moves to the next chunk once an ACK with offset + length arrives.

The receiver keeps one variable, expected, for the next byte offset it wants.
A DATA packet whose seq matches expected is written to stdout, logged as
ACCEPTED, and expected moves forward by the payload length. Anything else is a
duplicate or an old packet and is logged as IGNORED. Both cases are ACKed with
the current expected value, since a duplicate usually means our last ACK was
lost. Packets that fail the CRC-32 check in parse_packet() are dropped on both
sides.

For the FIN the sender sends a FIN with the total byte count and waits for an
ACK of total + 1, retrying up to 15 times before giving up and exiting anyway.
The receiver ACKs the FIN with expected + 1 and then lingers for 2 seconds,
re-ACKing repeated FINs and stray DATA packets, and exits once 2 seconds pass
with nothing arriving. Both programs exit with status 0.

Challenges:
The hardest part was the end of the transfer. Our first version had the
receiver ACK the FIN with expected, which is the same value as the ACK for the
last data packet. If a late duplicate of that data ACK showed up while the
sender was waiting on the FIN, and the FIN itself had been dropped, the sender
took the duplicate as the FIN-ACK and exited. The receiver never saw a FIN and
sat waiting forever, which fails the 10 second exit rule. It never showed up
in test.py runs because it needs a duplicate and a drop to line up on the last
packets, so we found it by reading the code and then forced it with a small
proxy script. Making the FIN take one sequence number of its own (ACK of
total + 1) fixed it, since no data ACK can ever have that value.

The timer was the other thing we had to think about. Calling settimeout(RTO)
on every recvfrom() would restart the full timeout each time a duplicate ACK
arrived, so we track a deadline with time.monotonic() and only wait for the
time that is left.

The receiver also first exited as soon as it saw the FIN, so a lost FIN-ACK
left the sender retrying into a closed port. Adding the 2 second linger loop
fixed that, and we also log ignored DATA packets during the linger so every
valid data packet is logged like the spec asks.

Testing:
We ran python3 test.py with seeds 1 through 15 and every run passed all 14
tests, with the slowest test taking about 25 seconds. When something looked
off we reran the run.py command from test.py -v with --printlog to see both
logs in time order, for example python3 run.py --size medium --drop 50
--printlog. We also sent an empty file to check that the FIN handshake still
works with no data, and used a small UDP proxy between the two programs that
drops the first FIN and replays the last data ACK late, to confirm the FIN
fix. Before the fix the receiver was still running 10 seconds after the
sender exited, and after the fix both exit 0 and the data matches.
