# QuanuX HiveDB Pipeline 0.2.0

Transfer a verified closed D02 tick file or record directory to an independently installed PostgreSQL or DuckDB sink. The native writer has no dependency on this package. Link `HiveDB::pipeline` after `find_package(HiveDBPipeline 0.2.0 EXACT CONFIG REQUIRED)`.

## Install

Use CMake 3.31+, C++26, an installed 0.1.0 core, the matching 0.2.0 HiveDBPluginApi and HiveDBArrow packages and Apache Arrow C++.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$prefix" \
  "-DCMAKE_PREFIX_PATH=$core;$sdk;$arrow_adapter;$apache_arrow"
cmake --build build --parallel
cmake --install build
```

## Transfer contract

Provide an independent file ID and native root for the exact source. Keep the closed source available through reconciliation. `sync` uses a caller-owned connection and one transaction per invocation. Use a separate connection per consumer. Pulling a batch waits for the previous synchronous stage call. Defaults are 8,192 rows and a 16 MiB native byte limit on record batches. A larger single record needs an explicit bound. The verified source image, Arrow allocations, database transaction and temporary table have separate memory and disk costs.

The destination owns schema `hivedb_pipe_v1`. Use an empty dedicated database or a trusted schema owned by the connector. The role must be able to create the schema, tables and temporary staging table and perform the reads and writes below. Keep other writers out of the two projection tables. Use the source system's own backups and receipts.

- `heads` binds a decimal `stream:epoch:file_id` capture key to its form, D02 generation, root and last committed arrival.
- `events` stores that key, arrival sequence, ingress and nullable exchange times, numeric kind, signed tick value and binary payload. Kind 0 is a tick, 1 a raw FIX message and 2 a native sparse record. Keeping original bytes preserves repeated tags and null versus empty fields.
- Reopening checks the checkpoint against an actual ancestor receipt and the destination sequence range. Only new arrivals are sent. Record verification reads referenced objects even on a retry. Use `--verify-prefix` for a full comparison of existing destination values before appending. Ordinary incremental mode assumes access-controlled destination contents.
- A changed source history, incomplete prefix, invalid row or failed copy aborts the transaction. The committed checkpoint advances with the rows. A disconnect during commit returns an uncertain outcome. Reconnect with the identical immutable input and pins to reconcile. The caller selects the retry policy. Concurrent conflicting transactions may need a retry.
- The CLI prints the committed frontier, newly inserted rows, staged batch count and selected native root. Empty captures and legacy D01 are outside this publication contract.

```sql
SELECT arrival_seq, ingress_ns, exchange_ns, tick_value
FROM hivedb_pipe_v1.events
WHERE capture='7:1:42' AND kind=0
ORDER BY arrival_seq;
```

Copyright (c) 2026 QuanuX. AGPL-3.0-only. QuanuX does not accept outside contributions.
