# Real-Time Parallel ATM Transaction Monitoring System with Custom Socket Slicing

## What this project actually does (plain English)

Imagine 3 ATM machines (ATM-Chennai-01, ATM-Bangalore-01, ATM-Mumbai-01)
constantly sending transaction updates such as "Cash Withdrawal",
"Deposit Successful", "Balance Inquiry", "Fund Transfer", or "ATM Error".
Our job is to build a **daemon** (background program) that:

1. Connects to all 3 ATM machines **at the same time** (multi-threaded)
2. Listens to every transaction live as it arrives
3. Splits the incoming byte stream into individual transaction records
   (this is the "socket slicing" part — TCP gives us a stream of bytes,
   not complete transaction messages)
4. Validates every transaction using a Regular Expression (regex validation)
5. Sorts valid transactions into separate binary files — one file for each
   ATM + transaction type combination (dynamic partitioning)
6. Stores each transaction in a compact binary format (raw binary buffers)
   instead of plain text, making storage smaller and faster

## Files

- `atm_transaction_simulator.py` — simulates 3 live ATM machines continuously sending transaction logs
- `atm_transaction_harvester_daemon.py` — **the actual assignment deliverable**: the multi-threaded daemon that connects to ATM machines, slices incoming socket data, validates transactions, partitions them, and stores them in binary format
- `read_binary_transactions.py` — reads the generated binary transaction files and converts them back into readable transaction records (useful for demo/viva)
- `atm_partitions/` — output folder automatically created, containing one `.bin` file for every ATM + transaction type combination

## How to run it (2 terminals)

**Terminal 1:**

```bash
python3 atm_transaction_simulator.py
```

Leave this running — it continuously generates ATM transaction logs.

**Terminal 2:**

```bash
python3 atm_transaction_harvester_daemon.py
```

Watch the live transaction statistics print every 3 seconds.
Let it run for 10–15 seconds, then press **Ctrl+C** to stop it cleanly (this closes all partition files properly).

**To verify/inspect the output:**

```bash
python3 read_binary_transactions.py atm_partitions/ATM-Chennai-01_WITHDRAW.bin
```

You can try this on any `.bin` file inside the `atm_partitions/` folder.

It will decode the binary records back into readable ATM transaction logs.

## How each requirement in the task description maps to the code

| Requirement | Where it lives |
|---|---|
| "multi-threaded ATM transaction monitoring daemon" | `atm_transaction_harvester_daemon.py` — one `threading.Thread` per ATM machine inside the `if __name__ == "__main__"` block |
| "opens TCP sockets to monitor ATM machines" | `harvest_from_atm()` — `socket.connect((HOST, port))` |
| "parse stream buffers in real-time" | `buffer += chunk` and `while b"\n" in buffer` loop inside `harvest_from_atm()` |
| "execute regular expression validations" | `LOG_PATTERN` regex + `process_line()` |
| "partition transactions into dynamic structured payloads" | `payload = {...}` dictionary + `get_partition_file()`, which automatically creates new binary files for every ATM + transaction type combination |
| "write to partitioned local raw binary buffers" | `encode_record()` (custom `struct.pack()` binary layout) + `write_payload()` |

## Why this design (in case you're asked "why not just use JSON/CSV?")

- TCP is a **stream** protocol — it has no concept of complete transaction messages, only a continuous stream of bytes. Therefore, the program manually buffers incoming bytes and slices them into individual transaction records.
- Binary encoding (`struct.pack`) uses less storage and is much faster to read and write than plain text formats such as JSON or CSV, making it more suitable for high-volume ATM transaction processing.
- Partitioning transactions by **ATM machine + transaction type** allows the system to quickly locate specific transactions without scanning one huge file. This follows the same partitioning concept used in Big Data technologies such as Hadoop and Apache Spark.

## Things worth mentioning if faculty asks follow-up questions

- **Thread safety:** every binary partition file has its own `threading.Lock`, ensuring that multiple ATM threads cannot write to the same file simultaneously and corrupt data.
- **Malformed transaction handling:** the simulator intentionally sends corrupted transaction lines about 5% of the time. These fail regex validation, are automatically rejected, and are counted as **REJECTED** in the live statistics dashboard.
- **Scalability:** adding another ATM machine only requires adding one more entry to the `ATMS` list. New partition files are created automatically without modifying the core logic.
- **Real-world relevance:** the same architecture can be extended for banking transaction monitoring, ATM health monitoring, fraud detection systems, and centralized banking data collection.
