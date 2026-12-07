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

每次 `put`/`delete` 在发布成功后还会向 `refs/receipts/` 追加一条自包含的对象发布收据（按全局序号命名、临时文件+原子改名）。收据携带该代的完整块引用，因此引用账 `refs/ledger.json` 丢失时，`rebuild` 只需枚举并重放收据目录序列，不必遍历 `catalog/objects/` 下的全部历史清单。重建只计每个 key 的当前代与仍有有效租约的非当前代；墓碑不贡献块。收据重复按 `key+generation` 去重，乱序按 per-key 序号/Previous 链归位，截断的残损收据被跳过并在报告中列出；当前切换收据残损或缺失时，以 `catalog/current` 指针为锚点、按需读取那一份不可变清单恢复。重建报告绑定一个明确的目录序列令牌（文件名摘要 + 边界序号）；重建后生成的新 GC 计划绑定新 epoch，所有被重新引用的块计数非零，旧 epoch 计划在 Sweep 时返回 `ErrStalePlan`。

```bash
go run ./cmd/contentquilt rebuild -repo /tmp/cq
# 也可指定外部收据目录（故障注入/迁移场景）：
go run ./cmd/contentquilt rebuild -repo /tmp/cq -receipts-dir /path/to/receipts
```

## 目录

- `chunker`：fixed-v1 与 gear-v2 边界合同。
- `blockstore`：块编码、loose store、pack 与索引重建。
- `manifest`：不可变对象代、current pointer 与墓碑。
- `readpath`：固定代范围读、主备互换和来源回执。
- `refs`：引用计数、读租约和 epoch-bound GC，以及发布收据增量重建（`refs/receipts.go`）。
- `verify`：对象字节、物理块、引用账和索引对账。
- `cmd/contentquilt`：用户可触达的本地对象操作入口（含 `rebuild`）。

生产目录不包含作者题卡、隐藏探针或故障答案。可控失败通过普通 Hook 接口由原生测试注入。

## 持久格式

块 ID 始终是明文字节的 SHA-256，与压缩方式和物理位置无关。CQB2 块头记录版本、codec、明文长度、存储长度、存储 CRC 与块 ID；解码先验证头与存储 CRC，再解压并验证明文长度和身份。CQB1 的真实历史 writer/reader 保留在 `blockstore/legacy.go`，样本由它生成，不由手写 JSON 冒充。

对象清单保存 chunk profile、profile ID、连续块序、前代和根摘要。current pointer 只决定新 reader 打开的代，不改变旧代清单。pack 索引可从 pack 字节扫描重建；重复 ID 若物理记录范围冲突会拒绝重建。

## 验证

```bash
go test ./...
go test -race ./...
go test ./... -run 'TestReplacePinnedRead|TestStaleGCPlan|TestPackFallback'
go test ./refs -run 'TestCQRcpt|TestReceipt|TestLedgerRebuild' -v
go test . -run 'TestCQRcptRepo' -v
go test ./... -bench BenchmarkLocalizedReplacement -benchmem
```

完整远端命令、镜像身份、退出码和样本哈希记录在作者目录的 `VERIFICATION.md` 与 `evidence/` 中。
