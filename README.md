# ContentQuilt

ContentQuilt 是一个小而完整的内容定义分块对象仓。它用 Gear 滚动指纹切分对象，以明文 SHA-256 作为块身份，以版本化编码写 loose block，以不可变清单发布对象代，并允许读路径在 loose block 与 pack index 之间互换。引用账、读租约、垃圾回收计划、完整性分类和索引重建都直接围绕这些对象运行。

## 快速演示

```bash
go run ./cmd/contentquilt put -repo /tmp/cq -key alpha -input sample.bin
go run ./cmd/contentquilt stat -repo /tmp/cq -key alpha
go run ./cmd/contentquilt get -repo /tmp/cq -key alpha -output restored.bin
go run ./cmd/contentquilt pack -repo /tmp/cq -name backup-1
go run ./cmd/contentquilt migrate -repo /tmp/cq -name cqb1-legacy
go run ./cmd/contentquilt gc -repo /tmp/cq
```

`put` 在块全部持久化后写不可变清单，再原子替换 current pointer。`get` 打开时固定对象代；向文件输出时先完整读到临时文件，失败不会覆盖旧目标。`pack` 逐块重新校验后生成不可变 pack，并最后发布 JSON 索引。`gc` 的计划绑定引用账 epoch，计划和执行之间若对象重新引用、租约变化或账本重建，旧计划会被拒绝。

## 目录

- `chunker`：fixed-v1 与 gear-v2 边界合同。
- `blockstore`：块编码、loose store、pack 与索引重建、CQB1→CQB2 可恢复迁移与位置目录。
- `manifest`：不可变对象代、current pointer 与墓碑。
- `readpath`：固定代范围读、主备互换和来源回执。
- `refs`：引用计数、读租约和 epoch-bound GC。
- `verify`：对象字节、物理块、引用账和索引对账。
- `cmd/contentquilt`：用户可触达的本地对象操作入口。

生产目录不包含作者题卡、隐藏探针或故障答案。可控失败通过普通 Hook 接口由原生测试注入。

## 持久格式

块 ID 始终是明文字节的 SHA-256，与压缩方式和物理位置无关。CQB2 块头记录版本、codec、明文长度、存储长度、存储 CRC 与块 ID；解码先验证头与存储 CRC，再解压并验证明文长度和身份。CQB1 的真实历史 writer/reader 保留在 `blockstore/legacy.go`，样本由它生成，不由手写 JSON 冒充。

对象清单保存 chunk profile、profile ID、连续块序、前代和根摘要。current pointer 只决定新 reader 打开的代，不改变旧代清单。pack 索引可从 pack 字节扫描重建；重复 ID 若物理记录范围冲突会拒绝重建。

## CQB1 → CQB2 在线迁移

`contentquilt migrate`（库入口 `Repository.Migrate` / `blockstore.MigrateLegacyV1`）把历史 CQB1 loose 块收进同一个 CQB2 pack，全程不持全局锁，`put` 与读路径照常服务。每个块严格按 CQB1 合同（魔数、明文长度、存储 CRC32、明文 SHA-256 身份）用 `DecodeV1` 验明正身后才编码为 CQB2 记录；CQB1 loose 文件也能被 `Store.Get` 经 `DecodeAny` 直接读取，因此切换前的混版读取不受影响。

迁移按四个有持久屏障的阶段推进，进度写在 `data/migrations/<name>.json` 逐块确认日志里：

1. **验证**：扫描 `data/blocks/` 下带 CQB1 魔数的 loose 文件，逐块验证并记录 `verified`；任一坏块中止且不发布 pack。
2. **写 pack**：按块 ID 排序确定性写出 `packs/<name>.cqpack`（临时文件 + fsync + 原子 rename），随后原子写完整索引 `<pack>.index.json`，并把每条记录的偏移/长度/`packed` 写入日志。
3. **切换**：pack 与完整索引持久后，才把 loose 来源与 pack 位置登记进 `data/locations.json`（`LocationCatalog`，同名位置合并而非叠加），并把 pack 原子加入在读 `Reader` 的来源快照；此后新打开的仓（包括进程重启后的 `Open`）会按目录自动挂载已登记 pack。
4. **删旧**：删除每个 CQB1 loose 前再从 pack 读回并核验身份，并经过删除闸门——仓储层默认闸门拒绝删除仍被未过期引用租约（`refs` lease / `PinObject`）覆盖的块；`Store.Delete` 走普通 `blockstore.Hook.BeforeBlockDelete` 失败边界。删除成功才把日志记录置为 `deleted`。

中断后用同一 `-name` 重开即从日志的已确认记录继续：已持久的 pack 会经 `RebuildPackIndex` 扫描并与日志范围逐字段比对，一致才复用；删除阶段逐块断点续删。重复运行同一迁移得到相同 pack 路径与相同记录偏移，目录中每个块只有一个 pack 位置，不会产生冲突位置。迁移只做物理搬迁：不写清单、不动引用账，对象代、块 ID、引用计数和逐字节读取结果在迁移前后完全一致。`-keep-loose` 可只切换不删除；租约未释放的块会留在 `retained` 中，释放后再次运行同一命令即完成删除。

## 验证

```bash
go test ./...
go test -race ./...
go test ./... -run 'TestReplacePinnedRead|TestStaleGCPlan|TestPackFallback'
go test ./... -run TestCQ20 -v
go test ./... -bench BenchmarkLocalizedReplacement -benchmem
```

完整远端命令、镜像身份、退出码和样本哈希记录在作者目录的 `VERIFICATION.md` 与 `evidence/` 中。
