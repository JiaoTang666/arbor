# Ethereum transaction data

Download Block Transaction archives from [XBlock-ETH](https://xblock.pro/xblock-eth.html). Keep original filenames and file order. Raw records and derived transaction arrays stay outside version control.

## System evaluation

[Main input](../configs/paper-source.json) records the archive starting at block 18,750,000, export sizes, filtering and checksums for the 2024 evaluation. Use the paper data recipe in the [README](../README.md). The 2024 row of [cross-period results](../reference/cross_period.csv) averages the three main runs.

[Cross-period inputs](../configs/datasets/cross_period.json) identify the 2019 and 2021 archives starting at blocks 7,000,000 and 12,000,000. In CSV order, require both contract flags to be zero, distinct hexadecimal addresses of 40 digits after the 0x prefix (case-insensitive), and a nonnegative integer value. Keep duplicate records. Use accepted records 1–5,000,000 for history and 5,000,001–6,000,000 for evaluation. Check the four boundary transactions against the manifest. The input hash identifies the prepared input, not the archive. One archived measurement per earlier period is provided. All three periods use 16 shards and a scheduled injection rate of 2,000 tx/s.

## Independent provenance evaluation

[Window definitions](../configs/datasets/provenance.json) list six later archives. Each trace begins at its first timestamp. Retain rows with both contract flags zero, two distinct 42-byte addresses and a nonnegative value, without an additional execution-status filter. The analysis uses half-open intervals and retains record order within a timestamp. A prefix hash includes the CSV header and the first excluded row, whereas the input digest covers relative timestamps and local endpoint indices as little-endian uint32 triples. Neither is a hash of the complete ZIP.

See the [replay instructions](../reproductions/provenance/README.md) for exact commands. The paper's system replay and the later provenance evaluation use different traces.
