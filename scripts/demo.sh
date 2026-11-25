#!/usr/bin/env bash
set -euo pipefail

repo_root="${1:-/tmp/contentquilt-demo}"
work_root="${repo_root}.inputs"
rm -rf -- "$repo_root" "$work_root"
mkdir -p -- "$work_root"

python3 - "$work_root" <<'PY'
from pathlib import Path
import sys
root = Path(sys.argv[1])
prefix = (b"stable-prefix/" * 6000)
suffix = (b"stable-suffix/" * 6000)
(root / "a.bin").write_bytes(prefix + b"A" * 8192 + suffix)
(root / "b.bin").write_bytes(prefix + b"B" * 8192 + suffix)
PY

go run ./cmd/contentquilt put -repo "$repo_root" -key alpha -input "$work_root/a.bin" > "$work_root/a.receipt.json"
go run ./cmd/contentquilt put -repo "$repo_root" -key beta -input "$work_root/b.bin" > "$work_root/b.receipt.json"
go run ./cmd/contentquilt get -repo "$repo_root" -key alpha -output "$work_root/a.out"
go run ./cmd/contentquilt get -repo "$repo_root" -key beta -output "$work_root/b.out"
cmp "$work_root/a.bin" "$work_root/a.out"
cmp "$work_root/b.bin" "$work_root/b.out"
go run ./cmd/contentquilt pack -repo "$repo_root" -name backup > "$work_root/pack.json"
go run ./cmd/contentquilt stat -repo "$repo_root" -key alpha > "$work_root/alpha.json"

python3 - "$work_root" <<'PY'
from pathlib import Path
import json, sys
root = Path(sys.argv[1])
a = json.loads((root / "a.receipt.json").read_text())
b = json.loads((root / "b.receipt.json").read_text())
print(json.dumps({
    "alpha_chunks": a["chunks"],
    "beta_chunks": b["chunks"],
    "beta_reused_blocks": b["reused_blocks"],
    "bytes_match": True,
}, indent=2))
PY
