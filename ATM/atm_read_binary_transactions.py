"""
atm_read_binary_transactions.py
---------------------------------
Reads back one binary partition file and decodes it into human-readable
transaction lines. Use this to PROVE to your faculty that the .bin files
really do contain structured, recoverable transaction data -- not just
raw junk bytes.

Usage:
    python atm_read_binary_transactions.py atm_partitions/ATM-Chennai-01_WITHDRAW.bin
"""

import struct
import sys

TYPE_CODE = {
    "WITHDRAW": 0,
    "DEPOSIT": 1,
    "BALANCE_INQUIRY": 2,
    "TRANSFER": 3,
    "ERROR": 4,
}
CODE_TYPE = {v: k for k, v in TYPE_CODE.items()}


def read_records(filepath):
    with open(filepath, "rb") as f:
        data = f.read()

    offset = 0
    records = []
    while offset < len(data):
        # First 4 bytes = length of the record that follows
        (record_len,) = struct.unpack_from("!I", data, offset)
        offset += 4

        record_bytes = data[offset : offset + record_len]
        offset += record_len

        # Decode the record itself: 19s (timestamp) + B (type) + H (atm name len)
        ts_bytes, type_byte, atm_len = struct.unpack_from("!19sBH", record_bytes, 0)
        pos = 19 + 1 + 2

        atm = record_bytes[pos : pos + atm_len].decode("utf-8")
        pos += atm_len

        (account_len,) = struct.unpack_from("!H", record_bytes, pos)
        pos += 2
        account = record_bytes[pos : pos + account_len].decode("utf-8")
        pos += account_len

        (amount,) = struct.unpack_from("!d", record_bytes, pos)
        pos += 8

        (message_len,) = struct.unpack_from("!H", record_bytes, pos)
        pos += 2
        message = record_bytes[pos : pos + message_len].decode("utf-8")

        records.append(
            {
                "timestamp": ts_bytes.decode("ascii").strip(),
                "txn_type": CODE_TYPE[type_byte],
                "atm": atm,
                "account": account,
                "amount": amount,
                "message": message,
            }
        )

    return records


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python atm_read_binary_transactions.py <path-to-.bin-file>")
        sys.exit(1)

    filepath = sys.argv[1]
    records = read_records(filepath)
    print(f"Found {len(records)} records in {filepath}:\n")
    for r in records:
        print(
            f"{r['timestamp']} | {r['txn_type']:16s} | {r['atm']} | "
            f"{r['account']} | Rs.{r['amount']:.2f} | {r['message']}"
        )
