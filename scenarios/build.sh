#!/usr/bin/env bash
# Builds one product-catalog image per scenario branch and loads it into kind.
# The Go binary is compiled on the Mac (cross-compiled for linux/arm64) and
# copied over the binary in the demo's own image, so Docker only copies a
# file: no compiler runs inside the VM (memory).
#
#   scenarios/build.sh            # every pr-* branch
#   scenarios/build.sh 105 111    # just these
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
repo="$here/work/otel-demo"
svc="$repo/src/product-catalog"
out="$here/work/images"
base_image="ghcr.io/open-telemetry/demo:3.2.0-product-catalog"
mkdir -p "$out"

docker image inspect "$base_image" >/dev/null 2>&1 || docker pull -q "$base_image"

prs=("$@")
if [ ${#prs[@]} -eq 0 ]; then
  prs=($(git -C "$repo" branch --list 'pr-*' --format='%(refname:short)' | sed 's/pr-//'))
fi

for n in "${prs[@]}"; do
  tag="auspex-scenario/product-catalog:pr-$n"
  git -C "$repo" checkout -q -f "pr-$n"
  (cd "$svc" && GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -ldflags "-s -w" -o "$out/product-catalog" .)
  printf 'FROM %s\nCOPY product-catalog /usr/src/app/product-catalog\n' "$base_image" > "$out/Dockerfile"
  docker build -q -t "$tag" "$out" >/dev/null
  kind load docker-image --name auspex "$tag" >/dev/null
  echo "pr-$n  $tag  loaded"
done
git -C "$repo" checkout -q -f base
