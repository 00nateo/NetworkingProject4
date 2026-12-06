"""
CS 4254 Fall 2026 -- Project 4: Simple Transport Protocol
Shared helpers for 4254send.py and 4254recv.py (PROVIDED -- you may use, extend or
change anything in this file; just submit it together with your programs).

What is here:
  * a packet format (header + payload) with a CRC-32 checksum
  * make_packet() / parse_packet() to build and decode packets
  * the logging functions whose output format the spec requires

Packet layout (11-byte header, then the payload), all fields big-endian:

     0        1                5          7                11
    +--------+----------------+----------+----------------+--------------+
    |  type  |      seq       |  length  |    checksum    |  payload ... |
    | 1 byte |    4 bytes     | 2 bytes  |    4 bytes     | length bytes |
    +--------+----------------+----------+----------------+--------------+

  type     DATA, ACK or FIN (constants below)
  seq      a number whose meaning you decide.  A natural choice:
             DATA: byte offset of the first payload byte in the file
             ACK : the next byte offset the receiver expects (cumulative ACK)
             FIN : total number of bytes in the file
  length   number of payload bytes (0 for ACK / FIN)
  checksum CRC-32 of the whole packet computed with this field set to 0
"""

import datetime
import struct
import sys
import zlib
from collections import namedtuple

# ----------------------------------------------------------------------------
# Sizes
# ----------------------------------------------------------------------------
DATA_SIZE = 1000        # max payload bytes per DATA packet
MAX_PACKET = 1500       # max bytes in one UDP datagram we send or receive

# ----------------------------------------------------------------------------
# Packet types
# ----------------------------------------------------------------------------
DATA = 0
ACK = 1
FIN = 2
TYPE_NAMES = {DATA: "DATA", ACK: "ACK", FIN: "FIN"}

_HEADER = struct.Struct("!BIHI")      # type, seq, length, checksum
HEADER_SIZE = _HEADER.size            # 11 bytes

Packet = namedtuple("Packet", ["type", "seq", "payload"])


def make_packet(ptype, seq, payload=b""):
    """Build the bytes of one packet, ready for sock.sendto()."""
    if not isinstance(payload, (bytes, bytearray)):
        raise TypeError("payload must be bytes")
    if len(payload) > DATA_SIZE:
        raise ValueError("payload larger than DATA_SIZE")
    seq &= 0xFFFFFFFF
    header = _HEADER.pack(ptype, seq, len(payload), 0)
    checksum = zlib.crc32(header + payload) & 0xFFFFFFFF
    return _HEADER.pack(ptype, seq, len(payload), checksum) + bytes(payload)


def parse_packet(raw):
    """Decode a received datagram.

    Returns a Packet(type, seq, payload) if the packet is well formed and its
    checksum is correct, or None if it is damaged/garbage (just ignore those).
    """
    if len(raw) < HEADER_SIZE:
        return None
    ptype, seq, length, checksum = _HEADER.unpack_from(raw)
    payload = bytes(raw[HEADER_SIZE:])
    if ptype not in TYPE_NAMES or length != len(payload):
        return None
    header = _HEADER.pack(ptype, seq, length, 0)
    if zlib.crc32(header + payload) & 0xFFFFFFFF != checksum:
        return None
    return Packet(ptype, seq, payload)


# ----------------------------------------------------------------------------
# Logging (to STDERR).  The bracketed messages below are REQUIRED by the spec
# and are checked by the test script -- do not change their format.
# Use log() for any extra messages of your own (timeouts, etc.).
# ----------------------------------------------------------------------------
def log(message):
    stamp = datetime.datetime.now().strftime("%H:%M:%S.%f")
    sys.stderr.write(stamp + " " + message + "\n")
    sys.stderr.flush()


# --- sender -----------------------------------------------------------------
def log_send_data(start, length):
    """Every DATA packet sent, including retransmissions."""
    log("[send data] %d (%d)" % (start, length))


def log_recv_ack(ack):
    """Every valid ACK received.  `ack` = the offset acknowledged."""
    log("[recv ack] %d" % ack)


# --- receiver ---------------------------------------------------------------
def log_bound(port):
    """Once, right after the receiver binds its socket."""
    log("[bound] %d" % port)


def log_recv_data(start, length, accepted):
    """Every valid DATA packet received.

    accepted=True  -> new, in-order data that was written to STDOUT
    accepted=False -> duplicate / unexpected data that was ignored
    """
    status = "ACCEPTED (in-order)" if accepted else "IGNORED"
    log("[recv data] %d (%d) %s" % (start, length, status))


# --- both ---------------------------------------------------------------------
def log_completed():
    """Once, by each program, right before it exits after a successful transfer."""
    log("[completed]")
