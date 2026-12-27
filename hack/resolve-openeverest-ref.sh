#!/usr/bin/env bash
# Prints the openeverest/openeverest ref this provider's go.mod is pinned to,
# so CI and local tooling build/check out the same core the CRDs come from
# instead of drifting ahead on main.
#
# A tagged release is printed as is. A pseudo-version ends in the pinned
# commit's 12-character prefix, which is expanded to the full SHA here
# because git requires the full SHA to fetch an arbitrary (non-tip) commit.
set -euo pipefail

version=$(awk '{for (i = 1; i < NF; i++) if ($i == "github.com/openeverest/openeverest/api/v2") {print $(i+1); exit}}' go.mod)
sha=$(printf '%s' "$version" | sed -nE 's/.*[-.][0-9]{14}-([0-9a-f]{12})$/\1/p')

if [ -z "$sha" ]; then
  echo "$version"
  exit 0
fi

if command -v gh >/dev/null 2>&1; then
  gh api "repos/openeverest/openeverest/commits/${sha}" --jq .sha
else
  curl -fsSL "https://api.github.com/repos/openeverest/openeverest/commits/${sha}" \
    | grep -o '"sha": *"[0-9a-f]\{40\}"' | head -1 | grep -o '[0-9a-f]\{40\}'
fi

