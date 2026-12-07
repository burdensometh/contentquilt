# 样本

`v1-block.sample.json` 由仓库内真实历史入口 `go run ./cmd/cqfixture` 生成。`encoded_base64` 解码后是 CQB1 原始块，包含魔数、明文长度、CRC32 和明文字节；`block_id` 仍由明文 SHA-256 得到。原生测试会通过 `EncodeV1`/`DecodeV1` 复算同一合同。

这份样本用于迁移和混版读取候选，不代表当前 CQB2 writer 的输出。任何迁移实现都必须先用 CQB1 reader 核验明文身份，再写 CQB2 或 pack 记录，不能只改文件扩展名或头版本。

`contentquilt import-history` 可直接接受本样本包装（自动折叠为单块历史清单，按样本内 `block_id` 与 `plaintext` 证明身份和 37 字节逻辑长度，再迁移为 CQB2）；完整的多块历史对象清单合同见仓库根 `README.md` 的「历史清单登记为只读副本」一节与 `history` 包。
