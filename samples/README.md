# 样本

`v1-block.sample.json` 由仓库内真实历史入口 `go run ./cmd/cqfixture` 生成。`encoded_base64` 解码后是 CQB1 原始块，包含魔数、明文长度、CRC32 和明文字节；`block_id` 仍由明文 SHA-256 得到。原生测试会通过 `EncodeV1`/`DecodeV1` 复算同一合同。

这份样本用于迁移和混版读取候选，不代表当前 writer 的输出。当前 writer 写 CQB3；CQB1 物料可被 `Decode`/`Store.Get` 按明文身份直接读取，也可由 `migrate` 只换封装升级为 CQB3。任何迁移实现都必须先用 CQB1 reader 核验明文身份，再写 CQB3 或 pack 记录，不能只改文件扩展名或头版本。
