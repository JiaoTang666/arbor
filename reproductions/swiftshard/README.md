# SwiftShard reproduction materials

Source snapshots, configurations and execution records for our **SwiftShard port on BlockEmulator**. [中文说明](README.zh-CN.md)

| Configuration | Historical preparation | Native evaluation | Records |
|---|---|---|---|
| Dynamic SwiftShard | Historical seed and dual-address placement | Periodic repartitioning and state transfer | One completed, audited execution |
| SwiftShard-static | Sequential historical warmup using the author implementation | Frozen historical allocation with dual-address admission | Three completed, audited executions |

SwiftShard-static is the fixed-layout adaptation used for the additional comparison. It is reported separately from the dynamic reproduction.

## Download

The [materials release](https://github.com/JiaoTang666/arbor/releases/tag/swiftshard-materials-20261106) contains the source-and-evidence archive, its file manifest and checksums:

```bash
gh release download swiftshard-materials-20261106 \
  --repo JiaoTang666/arbor --dir swiftshard-materials-download
cd swiftshard-materials-download
sha256sum -c SHA256SUMS
tar -xzf swiftshard-materials.tar.gz
```

Use a GitHub account with access to this private repository. `manifest.json` records SHA256 and size for all 1,776 archived files. Archive SHA256:

```text
114a079b75dc7955b88d6789c9d639e6c9503a5d5bddea41d506feb66579618e
```

## Contents

| Directory | Contents |
|---|---|
| `upstream/TAB` | Complete tracked author source at the pinned commit |
| `source/dynamic`, `source/static` | Separate native Go engines, runners and tests |
| `source/common` | Python allocation worker, pinned author excerpts and numerical dependencies |
| `source/warmup`, `source/repeats` | Historical warmup and repeated-execution tooling |
| `records` | Run plans, source manifests and configurations |
| `repairs` | Worker communication and fallback-check repairs with validation records |
| `results` | Four successful execution packets, static triplicate aggregate and historical failure records |
| `research` | Archived author-code study and version index |

Successful packets retain per-transaction completion arrays, performance metrics, routing replay, final-account verdicts and execution checks. Raw transaction exports, account databases, large native logs, compiler caches and ELF executables are excluded; input and executable hashes remain recorded. Historical notes retain their original date and are read alongside this newer result index.

## Results

The [JSON index](results.json) and [CSV](results.csv) are extracted from the original performance records. Each execution completed 979,572 transactions with zero unfinished transactions and passed its recorded routing and full-account final-state checks.

| Configuration | Runs | Complete TPS | Mean latency (s) | P99 latency (s) | Cross-shard rate |
|---|---:|---:|---:|---:|---:|
| Dynamic SwiftShard | 1 | 240.92 | 1138.53 | 3119.91 | 45.792% |
| SwiftShard-static, historical warmup | 3 | 1367.70 ± 8.98 | 51.05 ± 1.75 | 221.93 ± 5.40 | 45.265% |

The static row reports the mean and sample standard deviation of three executions; P99 is calculated per execution before aggregation. See [implementation and measurement notes](implementation.md) for initialization, runtime settings and timing definitions.

The archive preserves the original research runners and their recorded paths. It is a source-and-evidence snapshot, not an additional `arbor run` recipe. Native build entrypoints are the Go modules in `source/*/native`; original launch settings and dependencies are in `records/` and `source/common/`. Data comes from [XBlock](https://xblock.pro/xblock-eth.html); the shared window is described in [Arbor's data documentation](../../docs/data-models.md).

## Attribution

Author implementation: [qucheng-ustc/TAB](https://github.com/qucheng-ustc/TAB), commit `25ac5a9be3ff94ad1c15845dd3a759fb93b8c86b`. The native substrate is [BlockEmulator](https://github.com/HuangLab-SYSU/block-emulator); its inherited MIT notice remains in both native snapshots. Upstream files and attribution are preserved. Arbor's MIT license does not replace third-party terms.

This upload archives existing materials. It does not execute new experiments or change Arbor's existing recipes and reference tables.
