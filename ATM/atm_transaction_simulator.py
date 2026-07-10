"""
atm_transaction_simulator.py
------------------------------
Pretends to be 3 "live" ATM machines (ATM-Chennai-01, ATM-Bangalore-01,
ATM-Mumbai-01). Each one is a tiny TCP server that, the moment a client
(our harvester daemon) connects, starts firing transaction log lines
continuously, forever, at random intervals.

Run this FIRST, in its own terminal, and leave it running.
"""

import socket
import threading
import random
import time
from datetime import datetime

# One (name, port) per simulated ATM machine
ATMS = [
    ("ATM-Chennai-01", 9101),
    ("ATM-Bangalore-01", 9102),
    ("ATM-Mumbai-01", 9103),
]

TXN_TYPES = ["WITHDRAW", "DEPOSIT", "BALANCE_INQUIRY", "TRANSFER", "ERROR"]

# Sample message templates per transaction type, to make logs feel real
MESSAGE_TEMPLATES = {
    "WITHDRAW": [
        "Withdrawal of Rs.{amt} successful for ACC{acc}",
        "Cash dispensed Rs.{amt} to ACC{acc}",
    ],
    "DEPOSIT": [
        "Deposit of Rs.{amt} credited to ACC{acc}",
        "Cash deposit accepted Rs.{amt} for ACC{acc}",
    ],
    "BALANCE_INQUIRY": [
        "Balance inquiry served for ACC{acc}",
        "Mini statement printed for ACC{acc}",
    ],
    "TRANSFER": [
        "Transfer of Rs.{amt} from ACC{acc} initiated",
        "Fund transfer Rs.{amt} completed for ACC{acc}",
    ],
    "ERROR": [
        "Card reader jam while serving ACC{acc}",
        "Insufficient cash in dispenser, ACC{acc} withdrawal Rs.{amt} failed",
        "Network timeout communicating with bank server for ACC{acc}",
    ],
}


def build_log_line(atm_name):
    """Builds ONE well-formed transaction log line as plain text."""
    txn_type = random.choice(TXN_TYPES)
    acc = random.randint(100000, 999999)
    amt = round(random.uniform(500, 25000), 2)
    message = random.choice(MESSAGE_TEMPLATES[txn_type]).format(amt=amt, acc=acc)
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    # Pipe-separated format -> this is exactly what our regex will validate later
    return f"{timestamp} | {txn_type} | {atm_name} | ACC{acc} | {amt:.2f} | {message}\n"


def handle_client(conn, atm_name):
    """Keeps sending transaction lines to whoever connected, until disconnect."""
    print(f"[{atm_name}] harvester connected, streaming transactions...")
    try:
        while True:
            line = build_log_line(atm_name)
            conn.sendall(line.encode("utf-8"))
            # Random delay simulates real-world transaction bursts
            time.sleep(random.uniform(0.05, 0.4))

            # Occasionally send a corrupted/garbled line on purpose,
            # so the harvester's regex validator has something to reject.
            if random.random() < 0.05:
                conn.sendall(b"CORRUPTED_LINE_NO_STRUCTURE_HERE\n")
    except (BrokenPipeError, ConnectionResetError):
        print(f"[{atm_name}] harvester disconnected.")
    finally:
        conn.close()


def run_atm_server(atm_name, port):
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind(("127.0.0.1", port))
    server_sock.listen(1)
    print(f"[{atm_name}] listening on port {port}...")

    while True:
        conn, addr = server_sock.accept()
        client_thread = threading.Thread(
            target=handle_client, args=(conn, atm_name), daemon=True
        )
        client_thread.start()


if __name__ == "__main__":
    threads = []
    for name, port in ATMS:
        t = threading.Thread(target=run_atm_server, args=(name, port), daemon=True)
        t.start()
        threads.append(t)

    print("\nAll simulated ATM machines are up. Press Ctrl+C to stop.\n")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nShutting down simulator.")
