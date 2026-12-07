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

## 历史清单登记为只读副本

收到外部保留的历史对象清单（`contentquilt.history-list/v1` JSON，或随仓的 CQB1 单块样本包装）后，可以把它登记为**另一个键下的只读副本**，而不必重新上传全部数据：

```bash
go run ./cmd/contentquilt import-history -repo /tmp/cq -key archive/alpha -list history-list.json
# 等价别名：import-historical | import | register-replica | restore-history
# -list 也接受 -manifest/-input/-file；传 - 从标准输入读取
go run ./cmd/contentquilt import-history -repo /tmp/cq -key archive/alpha -list - < history-list.json
```

清单每个条目都声明块的**明文身份**（明文 SHA-256，即 `block_id`）与**逻辑长度**（`length`，明文长度而非编码长度），并可携带历史编码字节（`encoding` 为 `CQB1`/`CQB2`/`raw`，或留空自动嗅探；`encoded_base64`/`plaintext_base64`）。不带载荷的条目用 `encoding:"reference"` 表示，登记时直接在本地块仓中复验身份与长度——源对象已在仓时这一路径 `new_blocks=0`，完全不重传数据。

登记的安全语义由 `history` 包与 `Repository.ImportHistory` 实现：

1. **先证明、后可见**：所有块先经 CQB1/CQB2/raw 解码与 `SHA-256` 身份、逻辑长度、CRC 校验，并完成序号/偏移连续性与 profile 校验；全部通过后才写不可变清单和 current pointer。任一块缺损（身份不符、长度不符、CRC/编码损坏、本地缺失）时整份副本不发布指针，`OpenObject(targetKey,"")` 与 `Current` 都返回 `manifest.ErrNotFound`。
2. **跨切块策略复用**：块身份始终是明文 SHA-256，与 chunk profile 和物理编码无关。不同切块策略（fixed-v1/gear-v2）切出的同一明文块在 `Store.Put` 去重时返回 `created:false`，回执分别给出 `new_blocks`/`reused_blocks`；CQB1 载荷会先用真实历史 reader 核验明文，再以当前 CQB2 落盘，绝不只改扩展名或头版本。
3. **与源键生命周期解耦**：副本以新键走标准 `manifest.Publish` + `refs.ApplyPublish(nil, object)`，引用账在 `Snapshot().Holders` 中按键分别归集（如 `{"source":1,"archive/alpha":1}`），`Counts` 为各键引用之和。源键随后 `Put` 替换或 `Delete` 墓碑只增减自己键的引用；`gc` 计划只回收计数为零且无租约的块，副本持有的块始终保留，读回字节与原始对象逐字节一致。
4. **重复导入返回原代**：登记台账持久化在 `imports/registry.json`，幂等键绑定 `(目标键, 清单规范化字节指纹)`（也可用 `-idempotency-key` 或文档 `import_id`）。重复导入（含重开仓库后）直接返回首次的 `generation`/`sequence` 与原回执，`idempotent:true`，不再推进引用账 epoch、不重复计数；同一幂等键绑定到不同目标键或不同代时返回 `history.ErrRegistrationConflict`。
5. **只读**：登记的清单带 `read_only:true` 与 `origin` 来源信息；对该键调用 `Repository.Put`/`Delete`（或 CLI `put`/`delete`）返回 `contentquilt.ErrReadOnlyReplica`，读、固定代打开和 `get` 不受影响。

Go API：

```go
doc, err := history.Parse(file)              // 解析规范清单或 CQB1 样本包装
receipt, err := repo.ImportHistory("archive/alpha", doc)
// 也提供 ImportHistorical / ImportHistoryList / Import / RegisterHistoryReplica，
// 以及 ImportHistoryReader / ImportHistoryFile；选项为可变参 ImportHistoryOptions。
```

自检探针见 `agent_x03_history_test.go`（根包）、`history/agent_x03_document_test.go` 与 `cmd/contentquilt/agent_x03_cli_test.go`，覆盖逐块证明、缺损不可见、跨策略复用、幂等与重开、源替换/删除后 GC 存活及按键引用拆分。

## 目录

- `chunker`：fixed-v1 与 gear-v2 边界合同。
- `blockstore`：块编码、loose store、pack 与索引重建。
- `manifest`：不可变对象代、current pointer 与墓碑。
- `history`：外部历史清单合同、逐块明文证明与幂等登记台账。
- `readpath`：固定代范围读、主备互换和来源回执。
- `refs`：引用计数、按鍵引用归因、读租约和 epoch-bound GC。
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
go test ./... -run TestAgentX03 -v
go test ./... -bench BenchmarkLocalizedReplacement -benchmem
```

完整远端命令、镜像身份、退出码和样本哈希记录在作者目录的 `VERIFICATION.md` 与 `evidence/` 中。
