#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
image="dink:image-smoke-$$"
trap 'docker image rm "$image" >/dev/null 2>&1 || true' EXIT

docker buildx build --platform linux/amd64 --load --tag "$image" .
docker run --rm "$image" --help
