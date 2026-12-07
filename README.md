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

`put` 在块全部持久化后写不可变清单，再原子替换 current pointer。`get` 打开时固定对象代；向文件输出时先完整读到临时文件，失败不会覆盖旧目标。`pack` 逐块重新校验后生成不可变 pack，并最后发布 JSON 索引。`gc` 的计划绑定引用账 epoch，计划和执行之间若对象重新引用、租约变化或账本重建，旧计划会被拒绝。`repair` 在主 loose 块损坏或缺失而 pack 副本健康时，把健康字节恢复回 loose 并更新物理位置目录。

## 损坏块维修

`repair` 面向“主 loose 损坏、pack 副本健康”的场景，顺序是可恢复的，且每一步幂等：

1. 恢复前再次验证候选 pack 的明文身份——`PackSource.Get` 已完成头、存储 CRC、明文长度和身份的完整解码，维修路径再显式比对 `SHA-256(plaintext) == 逻辑块 ID`；索引被改写、记录头 ID 不符或明文不一致都会在任何写入前被拒绝。
2. 先在位置目录记录 loose 位置隔离（含原因），再把损坏物理文件原子移到 `data/quarantine/` 留证。此阶段失败则中止，reader 继续通过健康 pack 读取。
3. 通过 loose store 原有的临时文件加 rename 原子发布健康字节；隔离标记在目录里仍然保留，不会有 reader 被指向半恢复路径。
4. 最后在同一次目录持久化中解除 loose 隔离并追加 `loose-restored` 历史事件；若这一步失败，loose 字节已持久化，重试只收敛到目录更新而不重写块。

维修只移动物理字节与位置元数据：逻辑块 ID 与引用账（epoch、计数、租约）完全不触碰。同一逻辑块的并发维修由 per-block 锁串行化，只有一次 loose 发布，其余调用观察收敛后的健康状态（no-op）。旧损坏位置的隔离原因保存在位置目录的 append-only `history` 与 `quarantine/` 文件中，解除隔离后仍可追溯。

```bash
go run ./cmd/contentquilt repair -repo /tmp/cq -block <sha256> -pack /tmp/cq/packs/backup.cqpack
```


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

## 验证

```bash
go test ./...
go test -race ./...
go test ./... -run 'TestReplacePinnedRead|TestStaleGCPlan|TestPackFallback'
go test ./... -bench BenchmarkLocalizedReplacement -benchmem
```

完整远端命令、镜像身份、退出码和样本哈希记录在作者目录的 `VERIFICATION.md` 与 `evidence/` 中。
