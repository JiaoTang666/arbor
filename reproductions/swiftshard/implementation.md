# Implementation and measurement notes

## Author simulator and native port

TAB is pinned to commit `25ac5a9be3ff94ad1c15845dd3a759fb93b8c86b`, with its complete tracked source included. Its simulator advances a logical block clock and records allocation overhead separately. Our port uses actual PBFT processes, TCP communication, account-state reads/writes and native completion reports. Simulator throughput and native complete TPS retain their respective definitions.

The port retains graph pruning, METIS partitioning, Kuhn–Munkres matching and dual-address admission. Initial prefix placement follows the paper's binary-prefix rule; the archived code study identifies the difference from TAB's hexadecimal-prefix modulo implementation. Replica-wide state-installation waits and a shared I/O slot scheduler are recorded platform adaptations.

## Dynamic execution

The dynamic run uses 20 block rounds per epoch, actual state transfer and protocol-closing phases. Its executable SHA256 is `1fe1a5c05c0934a65404236dc1534a41d97ec462801e2977abb45ff1c517ae53`. The packet retains transaction completion, routing replay, final-account verdicts and the reconfiguration timeline. Protocol activity after the final transaction completion is recorded separately from the transaction completion denominator.

## Historical warmup and static execution

The author allocation flow processes the shared history: 8,840,117 accepted transactions from the fixed nine-million-row export. Warmup uses 100 blocks per epoch, a 10 s interval, capacity of 2,000 stages and 2,000 input transactions/s. It exports the historical allocation after draining the history and completing the boundary allocation.

Native evaluation freezes that allocation while retaining dual-address admission. Runtime repartitioning and migration are disabled. The three runs share executable `327662c1a63f85665a9aa8a1c7bd052a10af1ee0835d6801a90a923e0459df2c` and initial placement. They form the static triplicate aggregate; the dynamic run remains separate.

## Workload and timing

All four packets use input SHA256 `a09949047e1c10b3cd304acec350859526880b6128a68b30c630c8a3d875d339`, 979,572 transactions, 16 shards, four validators per shard, 2,000 input transactions/s, block and batch capacities of 1,000, and a 5 s interval. Synthetic initial balances/nonces are constructed for replay.

Complete TPS covers scheduled release through every required transaction stage. Mean/P95/P99 latency uses the same release boundary. The recorded profile uses `GOMAXPROCS=2`, `GOMEMLIMIT=4GiB` and `BLOCK_EMULATOR_STATE_DB_TABLE_MB=16`, plus two shared migration I/O slots where applicable. These historical settings belong to this reproduction cohort; current Arbor scaling recipes record their own configuration.

Each successful packet includes configuration, executable/input identities, execution checks, normal exits, routing replay and full-account final-state verdicts. Earlier failed attempts remain separately labeled. These values do not replace Arbor's existing reference tables.
