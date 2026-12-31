#!/bin/sh
# Run in the repository with a trusted vault. Results stay in private scratch.
set -eu
umask 077
export OMP_THREAD_LIMIT=1
export PATH=/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin
root=${1:?specify a vault path}
test ! -L .local
mkdir -p .local
run=$(mktemp -d "$PWD/.local/cold-XXXXXX")
printf 'Results in %s\n' "$run"
for mode in accurate quick; do
    /usr/bin/time -lp build/tao --vault-root "$root" --index "$run/$mode.idx" \
        vault reindex --pdf-pages 512 --ocr-pages 512 --ocr-mode "$mode" --force \
        >"$run/$mode.json" 2>"$run/$mode.time" || { cat "$run/$mode.json"; exit 1; }
    head -4 "$run/$mode.time"
    cat "$run/$mode.json"
done
