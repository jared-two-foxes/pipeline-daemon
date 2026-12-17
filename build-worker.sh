#!/bin/sh
set -eu
cd "$(dirname "$0")"

if [ "$#" -gt 1 ]; then
    echo "Usage: $0 [image-tag]" >&2
    exit 1
fi

# Resolve before Docker looks up cached layers.
revision=${DELIVERY_REV:-main}
if [ "$revision" = main ]; then
    ref=$(git ls-remote --exit-code https://github.com/jared-two-foxes/delivery-pipeline.git refs/heads/main)
    revision=${ref%%[[:space:]]*}
fi
if [ "${#revision}" -ne 40 ] || ! printf '%s\n' "$revision" | grep -Eq '^[0-9a-fA-F]{40}$'; then
    echo "DELIVERY_REV must be main or a full commit SHA" >&2
    exit 1
fi

echo "Building worker with delivery-pipeline $revision"
exec docker build --build-arg "DELIVERY_REV=$revision" \
    --label "io.github.jared-two-foxes.delivery-pipeline.revision=$revision" \
    -t "${1:-linear-ticket-worker}" .
