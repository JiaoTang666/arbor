# SwiftShard复现材料

本目录汇集 **SwiftShard在BlockEmulator上的原生移植**，包含作者源码、移植实现、运行配置、验证记录和结果。完整文件见[私有Release附件](https://github.com/JiaoTang666/arbor/releases/tag/swiftshard-materials-20261106)。

## 两套配置

- **动态SwiftShard**：保留周期性重新分配与真实状态迁移，收录一次完成账本及归属回放核验的原生运行。
- **SwiftShard-static**：使用作者实现对历史数据顺序预热，评价阶段固定历史分配表，并保留双地址接入；收录三次完成核验的运行。这套固定布局适配单独汇总。

| 配置 | 次数 | 完整TPS | 平均延迟/s | P99延迟/s | 跨片率 |
|---|---:|---:|---:|---:|---:|
| 动态SwiftShard | 1 | 240.92 | 1138.53 | 3119.91 | 45.792% |
| 历史预热SwiftShard-static | 3 | 1367.70±8.98 | 51.05±1.75 | 221.93±5.40 | 45.265% |

三次统计采用样本标准差，P99先按各次执行计算，再汇总。逐次原始数值见[JSON索引](results.json)和[CSV表](results.csv)。四次均完成979,572笔交易、未完成0；归属回放和最终账户状态检查记录随包保存。

## 下载与核验

使用具备仓库访问权限的GitHub账号执行：

```bash
gh release download swiftshard-materials-20261106 \
  --repo JiaoTang666/arbor --dir swiftshard-materials-download
cd swiftshard-materials-download
sha256sum -c SHA256SUMS
tar -xzf swiftshard-materials.tar.gz
```

附件包含源码与证据压缩包、逐文件`manifest.json`和压缩包`SHA256SUMS`。共1,776个文件，已逐成员核对哈希。

## 材料组织

`upstream/TAB`保存固定提交的作者完整源码；`source/dynamic`与`source/static`保存两套原生移植；`source/common`保存工作进程、作者依赖和数值库；`source/warmup`与`source/repeats`保存历史预热和复验工具。`records`保存原配置及源码指纹，`repairs`保存接口修补与验证，`results`保存结果包及三次汇总，`research`保存历史研究笔记。

结果包保留逐笔完成数组、性能统计、阶段检查、归属回放和全账户最终状态核验。原始交易数据、账户数据库、大型原生日志、编译缓存和ELF不放入附件；输入与ELF哈希保留。历史笔记按原日期归档，最新结果以本索引及对应结果包为准。

历史预热、静态适配及作者模拟器的差异见[实现与计量说明](implementation.md)。源码包保留原研究运行器和路径记录，未接入`arbor run`命令。构建入口位于各套`source/*/native`的Go模块，启动参数见`records`。数据从[XBlock官方入口](https://xblock.pro/xblock-eth.html)获取，共同窗口见[数据说明](../../docs/data-models.md)。

作者实现：[qucheng-ustc/TAB](https://github.com/qucheng-ustc/TAB)，提交`25ac5a9be3ff94ad1c15845dd3a759fb93b8c86b`。保留BlockEmulator及其他上游声明。本次仅归档与上传既有材料，没有新增实验。
