<div align="center">
  <a href="https://quanux.org/HiveDB"><img src="assets/hivedb-hero-terminal.svg" width="100%" alt="QuanuX HiveDB · Transfer pipeline · Keep a verified destination in step with capture."></a>
  <img src="assets/hivedb-pillars-matrix.svg" width="100%" alt="Committed · Arrival 8,192 · Check the previous root → Next upload · 808 new rows · Extend to arrival 9,000 → Restart · Same source pin · Resolve the checkpoint">
  <img src="assets/hivedb-formal-specs.svg" width="100%" alt="HiveDBPipeline · HiveDB::pipeline · CMake 3.31+   /   POSIX">
</div>

<div align="center">

# QuanuX HiveDB · Transfer pipeline

**What happens after a disconnect at commit?**

[Worked example](#worked-example) · [Install](#rolling-install) · [Build from source](#build-from-source) · [HiveDB core](https://github.com/QuanuX/HiveDB) · [Downloads](https://quanux.org/HiveDB#install)

</div>

The connector couples projected rows to a source checkpoint. An interrupted transfer can be retried using the same closed capture and independently retained root. The sink decides what remains to be inserted from the last committed prefix.

## Worked example

A destination has 8,192 arrivals and the next trusted capture includes 9,000. A matching prefix permits an 808-row extension. If the client loses the reply during commit, reconnect with the identical capture and pins. The next transaction sees either the old checkpoint and stages 808 rows or the new one and stages none.

## Rolling install

This selection builds **HiveDBPipeline 0.2.0** in the HiveDB rolling distribution. The RC4 bundle pairs the 0.2.0 extensions with the 0.1.0 native SDK. On Linux or macOS, provide CMake 3.31+, a C++26 toolchain and the [prerequisites below](#build-from-source).

```sh
conda create -n hivedb --override-channels -c QuanuX/label/rolling hivedb
conda activate hivedb
hive-plugins install --plugin pipeline
```

The installer includes HiveDB dependencies. Supply external development libraries separately. Use the paths printed by the installer if your prefix or release changes. To select this frozen beta in a fresh environment, use `-c QuanuX/label/beta hivedb=0.2.0rc4` in place of the rolling channel and package above.

Transfer a verified closed D02 tick file or record directory to an independently installed PostgreSQL or DuckDB sink. The native writer has no dependency on this package. Link `HiveDB::pipeline` after `find_package(HiveDBPipeline 0.2.0 EXACT CONFIG REQUIRED)`.

## Build from source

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

## Ownership and license

**Copyright © 2026 QuanuX.** QuanuX develops and maintains HiveDB and does not accept outside contributions.

QuanuX licenses this component under the [GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`). See [NOTICE](NOTICE) for attribution.
