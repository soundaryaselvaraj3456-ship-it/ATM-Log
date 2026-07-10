"""
atm_transaction_harvester_daemon.py
-------------------------------------
This is the actual assignment deliverable.

For each simulated ATM machine it:
  1. Opens a TCP socket connection to it (one thread per ATM)
  2. Reads raw bytes as they arrive and manually SLICES the stream
     into individual log lines (TCP has no idea what a "line" is --
     we have to find the '\n' boundaries ourselves)
  3. Validates each line with a regex
  4. Builds a clean structured payload (dict) from valid lines
  5. Dynamically partitions payloads into separate binary files,
     one file per (atm, transaction_type) combination -- a new
     partition file is created the first time that combination shows up
  6. Writes each payload as a compact custom binary record (not plain text)

Run atm_transaction_simulator.py FIRST in another terminal, then run this.
"""

import socket
import threading
import re
import struct
import os
import time
from collections import defaultdict

ATMS = [
    ("ATM-Chennai-01", 9101),
    ("ATM-Bangalore-01", 9102),
    ("ATM-Mumbai-01", 9103),
]

HOST = "127.0.0.1"
PARTITION_DIR = "atm_partitions"

# ---------------------------------------------------------------------------
# STEP 1: The regex that defines what a "valid" transaction line looks like.
# Format expected:
#   2026-07-09 14:32:10 | WITHDRAW | ATM-Chennai-01 | ACC294981 | 2000.00 | some message
# ---------------------------------------------------------------------------
LOG_PATTERN = re.compile(
    r"^(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s*\|\s*"
    r"(?P<txn_type>WITHDRAW|DEPOSIT|BALANCE_INQUIRY|TRANSFER|ERROR)\s*\|\s*"
    r"(?P<atm>[\w\-]+)\s*\|\s*"
    r"(?P<account>ACC\d+)\s*\|\s*"
    r"(?P<amount>\d+\.\d{2})\s*\|\s*"
    r"(?P<message>.+)$"
)

# Maps transaction type text to a single byte code, for compact binary storage
TYPE_CODE = {
    "WITHDRAW": 0,
    "DEPOSIT": 1,
    "BALANCE_INQUIRY": 2,
    "TRANSFER": 3,
    "ERROR": 4,
}
CODE_TYPE = {v: k for k, v in TYPE_CODE.items()}

# ---------------------------------------------------------------------------
# STEP 2: Partition management.
# partitions[(atm, txn_type)] -> open binary file handle
# Each (atm, txn_type) pair gets its OWN file, created the first time
# we see a transaction for that combination ("dynamic" partitioning).
# A lock per file avoids two threads corrupting the same file if they
# both happen to write the same partition at once.
# ---------------------------------------------------------------------------
partition_files = {}
partition_locks = defaultdict(threading.Lock)
partitions_master_lock = threading.Lock()  # protects the dict itself

# Simple running stats, printed every few seconds so you can show
# "real-time" behaviour live during your demo.
stats_lock = threading.Lock()
stats = defaultdict(int)


def get_partition_file(atm, txn_type):
    """Returns the binary file handle for this (atm, txn_type),
    creating the file the first time this combination appears."""
    key = (atm, txn_type)
    with partitions_master_lock:
        if key not in partition_files:
            os.makedirs(PARTITION_DIR, exist_ok=True)
            filename = os.path.join(PARTITION_DIR, f"{atm}_{txn_type}.bin")
            partition_files[key] = open(filename, "ab")  # append, binary mode
            print(f"[partition] created new partition file: {filename}")
        return partition_files[key]


def encode_record(timestamp, txn_type, atm, account, amount, message):
    """
    Builds ONE custom binary record. Layout:

      [19 bytes]  timestamp, fixed width, ascii  e.g. "2026-07-09 14:32:10"
      [1 byte]    transaction type code (0-4)
      [2 bytes]   length of atm name (unsigned short)
      [N bytes]   atm name (utf-8)
      [2 bytes]   length of account string (unsigned short)
      [P bytes]   account string (utf-8), e.g. "ACC294981"
      [8 bytes]   amount (double, network byte order)
      [2 bytes]   length of message (unsigned short)
      [M bytes]   message (utf-8)

    '!' = network byte order, '19s' = 19-byte string, 'B' = 1 byte,
    'H' = 2-byte unsigned short, 'd' = 8-byte double.
    """
    ts_bytes = timestamp.encode("ascii").ljust(19, b" ")[:19]
    type_byte = TYPE_CODE[txn_type]
    atm_bytes = atm.encode("utf-8")
    account_bytes = account.encode("utf-8")
    message_bytes = message.encode("utf-8")

    header = struct.pack("!19sBH", ts_bytes, type_byte, len(atm_bytes))
    account_part = struct.pack("!H", len(account_bytes)) + account_bytes
    amount_part = struct.pack("!d", amount)
    message_part = struct.pack("!H", len(message_bytes)) + message_bytes

    return header + atm_bytes + account_part + amount_part + message_part


def write_payload(record):
    """Writes one structured payload dict to its correct partition file."""
    binary_record = encode_record(
        record["timestamp"],
        record["txn_type"],
        record["atm"],
        record["account"],
        record["amount"],
        record["message"],
    )
    # Prefix the whole record with its total length (4 bytes) so the
    # reader can later slice the file back into records easily.
    length_prefix = struct.pack("!I", len(binary_record))

    key = (record["atm"], record["txn_type"])
    f = get_partition_file(record["atm"], record["txn_type"])
    with partition_locks[key]:
        f.write(length_prefix + binary_record)
        f.flush()


def process_line(raw_line, atm_name):
    """STEP 3 + 4: validate with regex, build structured payload, store it."""
    match = LOG_PATTERN.match(raw_line)
    if not match:
        with stats_lock:
            stats[(atm_name, "REJECTED")] += 1
        return  # corrupted/garbled line -> silently dropped (as a real daemon would)

    payload = {
        "timestamp": match.group("timestamp"),
        "txn_type": match.group("txn_type"),
        "atm": match.group("atm"),
        "account": match.group("account"),
        "amount": float(match.group("amount")),
        "message": match.group("message"),
    }

    write_payload(payload)

    with stats_lock:
        stats[(atm_name, payload["txn_type"])] += 1


def harvest_from_atm(atm_name, port):
    """
    STEP 2 (the 'custom socket slicing' part):
    Opens a TCP socket to one ATM machine and continuously reads
    raw bytes. TCP only guarantees a stream of bytes -- it does NOT
    guarantee that one recv() call = one log line. A line can arrive
    split across two recv() calls, or two lines can arrive in one
    recv() call. So we keep a running byte buffer and manually slice
    it at every newline character.
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.connect((HOST, port))
    print(f"[{atm_name}] connected on port {port}")

    buffer = b""  # our rolling byte buffer -- this IS the "socket slicing"
    try:
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                print(f"[{atm_name}] server closed connection.")
                break

            buffer += chunk

            # Slice out every complete line currently sitting in the buffer
            while b"\n" in buffer:
                line_bytes, buffer = buffer.split(b"\n", 1)
                try:
                    line = line_bytes.decode("utf-8").strip()
                except UnicodeDecodeError:
                    continue
                if line:
                    process_line(line, atm_name)
            # Anything left in `buffer` is an incomplete line fragment --
            # we simply wait for more bytes to arrive and keep appending.
    finally:
        sock.close()


def print_stats_periodically():
    """Runs in the background, printing a live dashboard every 3 seconds."""
    while True:
        time.sleep(3)
        with stats_lock:
            if not stats:
                continue
            print("\n--- live ingestion stats (last snapshot) ---")
            for (atm, txn_type), count in sorted(stats.items()):
                print(f"  {atm:20s} {txn_type:16s} {count}")
            print("---------------------------------------------\n")


if __name__ == "__main__":
    threads = []

    # One dedicated thread per ATM machine -- this is the
    # "multi-threaded" requirement.
    for name, port in ATMS:
        t = threading.Thread(target=harvest_from_atm, args=(name, port), daemon=True)
        t.start()
        threads.append(t)

    stats_thread = threading.Thread(target=print_stats_periodically, daemon=True)
    stats_thread.start()

    print("Harvester daemon running. Press Ctrl+C to stop.\n")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nShutting down harvester. Closing partition files...")
        for f in partition_files.values():
            f.close()
