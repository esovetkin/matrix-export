#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

if [[ -x ./target/release/matrix-export ]]; then
    export MATRIX_EXPORT_PROGRAM="$PWD/target/release/matrix-export"
elif command -v matrix-export >/dev/null; then
    export MATRIX_EXPORT_PROGRAM=matrix-export
else
    echo 'matrix-export not found. Build it with cargo build --release or install it first.' >&2
    exit 1
fi

exec emacs -Q "$@" --load "$PWD/matrix-export.el" \
    --eval '(setq matrix-export-program (getenv "MATRIX_EXPORT_PROGRAM"))' \
    --funcall matrix-export
