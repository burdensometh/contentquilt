# ContentQuilt

ContentQuilt 是一个小而完整的内容定义分块对象仓。它用 Gear 滚动指纹切分对象，以明文 SHA-256 作为块身份，以版本化编码写 loose block，以不可变清单发布对象代，并允许读路径在 loose block 与 pack index 之间互换。引用账、读租约、垃圾回收计划、完整性分类和索引重建都直接围绕这些对象运行。

## 快速演示

```bash
go run ./cmd/contentquilt put -repo /tmp/cq -key alpha -input sample.bin
go run ./cmd/contentquilt stat -repo /tmp/cq -key alpha
go run ./cmd/contentquilt get -repo /tmp/cq -key alpha -output restored.bin
go run ./cmd/contentquilt pack -repo /tmp/cq -name backup-1
go run ./cmd/contentquilt gc -repo /tmp/cq
```

`put` 在块全部持久化后写不可变清单，再原子替换 current pointer。`get` 打开时固定对象代；向文件输出时先完整读到临时文件，失败不会覆盖旧目标。`pack` 逐块重新校验后生成不可变 pack，并最后发布 JSON 索引。`gc` 的计划绑定引用账 epoch，计划和执行之间若对象重新引用、租约变化或账本重建，旧计划会被拒绝。

## 目录

- `chunker`：fixed-v1 与 gear-v2 边界合同。
- `blockstore`：块编码、loose store、pack 与索引重建。
- `manifest`：不可变对象代、current pointer 与墓碑。
- `readpath`：固定代范围读、主备互换和来源回执。
- `refs`：引用计数、读租约和 epoch-bound GC。
- `verify`：对象字节、物理块、引用账和索引对账。
- `cmd/contentquilt`：用户可触达的本地对象操作入口。

生产目录不包含作者题卡、隐藏探针或故障答案。可控失败通过普通 Hook 接口由原生测试注入。

## 持久格式

块 ID 始终是明文字节的 SHA-256，与压缩方式和物理位置无关。CQB2 块头记录版本、codec、明文长度、存储长度、存储 CRC 与块 ID；解码先验证头与存储 CRC，再解压并验证明文长度和身份。CQB1 的真实历史 writer/reader 保留在 `blockstore/legacy.go`，样本由它生成，不由手写 JSON 冒充。

对象清单保存 chunk profile、profile ID、连续块序、前代和根摘要。current pointer 只决定新 reader 打开的代，不改变旧代清单。pack 索引可从 pack 字节扫描重建；重复 ID 若物理记录范围冲突会拒绝重建。

## 读取回执与故障审计

范围读返回的 `readpath.Receipt` 除了保持向后兼容的扁平 `attempts`（每个来源一次尝试，含 `source`/`class`/`detail`/`success`）外，还提供两层聚合：

- `blocks[]`：按块聚合，含该块的全部尝试、`final_source`（最终服务来源）、`degraded`（主副本失败但后备来源成功）、失败分类，以及该块贡献的所有 `intervals`（输出坐标 `[start,end)`，并附对象绝对坐标）。
- `root_causes[]`：一次范围读内同一物理故障只产生一条根因（按失败物理位置 + 块身份去重），但合并保留受影响的全部输出区间与 `occurrences`。重复引用同一块的多个 chunk 不会产生多条根因。

`Repository.Open` 默认在 `<repo>/receipts/` 下挂载文件回执日志（`pending/` 每读一个 JSON 回执，消费后移入 `consumed/`）。回执写入失败只记录在回执的 `sink_error` 字段，**不会**把已经正确组装的读改成失败；也可以通过 `Options.ReceiptSink` 注入内存或自定义 sink（`readpath.NewWithReceiptSink` / `Reader.SetReceiptSink`）。

审计闭环：

```bash
# 查看待消费回执
go run ./cmd/contentquilt receipts -repo /tmp/cq
# 消费回执：提取根因并对主 loose 存储再次实时验证；仍损坏才入队，已修复的位置直接 resolved
go run ./cmd/contentquilt receipts -repo /tmp/cq -consume
# 消费并按 pack 交替源验证后执行 restore-loose 修复（原子替换损坏的 loose 文件并清除隔离标记）
go run ./cmd/contentquilt receipts -repo /tmp/cq -repair
```

Go 侧对应 `verify.ConsumeReceipts(receipts, primary, alternates)`（复用 `PlanRepair` 的再验证语义：主副本 `Get` 成功且身份正确即跳过）、`Repository.ProcessReceipts()`（消费日志、隔离仍损坏的 loose 位置、归档回执）与 `Repository.ApplyReceiptQueue(consumption)`。回执可重复消费：消费时的实时再验证保证已修好的位置不再排队，归档也避免同一回执被重复处理。`Open` 会自动发现 `<repo>/packs/*.cqpack`（含同名 `.index.json`）作为只读后备源，因此 `pack` 之后重启进程即可在 loose 损坏时自动回退。

## 验证

```bash
go test ./...
go test -race ./...
go test ./... -run 'TestReplacePinnedRead|TestStaleGCPlan|TestPackFallback'
go test ./... -run 'TestCQ10'
go test ./... -bench BenchmarkLocalizedReplacement -benchmem
```

完整远端命令、镜像身份、退出码和样本哈希记录在作者目录的 `VERIFICATION.md` 与 `evidence/` 中。
