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

`put` 在块全部持久化后，以 `commits/` 下的持久化提交记录为 WAL 驱动四步状态机：写不可变清单 → 条件替换 current pointer → 按提交 ID 幂等更新引用账 → 记录 done。成功回执返回时 current、清单与引用账必属同一代。进程在任一步后失败，重新 `Open`（或执行 `contentquilt recover`）会扫描未终结记录：条件仍成立则**完成原代**（同一 generation，引用增量靠账本内 `applied_commits` 标记恰好应用一次），条件已被并发胜者破坏则把该记录置为 aborted 并移除其从未发布的清单，仓库保持在旧代/胜者代。重复同一提交（`put -commit-id`，或不带 ID 时由 key+profile+明文内容派生的稳定 ID）重放原回执，不会重复加引用。同 key 的提交在进程内按 key 串行，清单条件写（`ExpectedCurrent`/`RequireMissing`）是并发仲裁点：只有一个代获胜，失败者的块从未进入引用账，由后续 GC 安全回收。`get` 打开时固定对象代；向文件输出时先完整读到临时文件，失败不会覆盖旧目标。`pack` 逐块重新校验后生成不可变 pack，并最后发布 JSON 索引。`gc` 的计划绑定引用账 epoch，计划和执行之间若对象重新引用、租约变化或账本重建，旧计划会被拒绝。

## 可恢复提交

提交记录位于 `<repo>/commits/<commit-id>.json`，状态单向推进：`prepared`（意图已落盘）→ `manifest`（不可变清单已写）→ `pointer`（current 已指向该代）→ `done`（引用账增量与提交标记在同一原子快照中持久化）；条件写失败的记录进入 `aborted` 并保留原因。恢复结束后还用 `refs.Reconcile` 以“全部 current 代 + 未过期租约保护的旧代”为准对齐计数，作为最后收敛网。原生测试可经 `Options.BlockHook` / `Options.ManifestHook` / `Options.RefsHook` 在块重命名、清单写入、指针改名和账本持久化边界注入确定性故障；探针测试见 `commit_recovery_behavior_test.go` 与 `commit_wiring_internal_test.go`。

```bash
go test ./... -run 'TestCq'
go test -race ./...
/tmp/cq-bin recover -repo /tmp/cq
```

## 目录

- `chunker`：fixed-v1 与 gear-v2 边界合同。
- `blockstore`：块编码、loose store、pack 与索引重建。
- `manifest`：不可变对象代、current pointer 与墓碑。
- `commit`：提交 WAL 记录、状态机持久化与恢复判定。
- `readpath`：固定代范围读、主备互换和来源回执。
- `refs`：引用计数、读租约、提交幂等标记和 epoch-bound GC。
- `verify`：对象字节、物理块、引用账和索引对账。
- `cmd/contentquilt`：用户可触达的本地对象操作入口。

生产目录不包含作者题卡、隐藏探针或故障答案。可控失败通过普通 Hook 接口由原生测试注入。

## 持久格式

块 ID 始终是明文字节的 SHA-256，与压缩方式和物理位置无关。CQB2 块头记录版本、codec、明文长度、存储长度、存储 CRC 与块 ID；解码先验证头与存储 CRC，再解压并验证明文长度和身份。CQB1 的真实历史 writer/reader 保留在 `blockstore/legacy.go`，样本由它生成，不由手写 JSON 冒充。

对象清单保存 chunk profile、profile ID、连续块序、前代和根摘要。current pointer 只决定新 reader 打开的代，不改变旧代清单。pack 索引可从 pack 字节扫描重建；重复 ID 若物理记录范围冲突会拒绝重建。

## 验证

```bash
go test ./...
go test -race ./...
go test ./... -run 'TestReplacePinnedRead|TestStaleGCPlan|TestPackFallback'
go test . -run 'TestCq'
go test ./... -bench BenchmarkLocalizedReplacement -benchmem
```

完整远端命令、镜像身份、退出码和样本哈希记录在作者目录的 `VERIFICATION.md` 与 `evidence/` 中。
