#!/usr/bin/env bash
set -euo pipefail

# Move timestamped pre-formal runs into data/preformal/.
# Directories containing a formal/ child are left untouched.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DATA_DIR="$(cd "$SCRIPT_DIR/../data" && pwd)"
ARCHIVE_DIR="$DATA_DIR/preformal"

mkdir -p "$ARCHIVE_DIR"
shopt -s nullglob
for dir in "$DATA_DIR"/20*; do
    [ -d "$dir" ] || continue
    [ -d "$dir/formal" ] && continue
    [ "$dir" = "$ARCHIVE_DIR" ] && continue
    echo "archive: $(basename "$dir")"
    mv "$dir" "$ARCHIVE_DIR/"
done
echo "archive: $ARCHIVE_DIR"