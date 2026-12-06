#!/usr/bin/env bash
# Build the embedded UI with fnm and pnpm. Invoked by build.rs.
set -euo pipefail

root="$(cd "$(dirname "$0")" && pwd)"
cd "$root/web"

export PATH="/home/linuxbrew/.linuxbrew/bin:${HOME}/.local/share/fnm:${PATH}"

if command -v fnm >/dev/null 2>&1; then
  eval "$(fnm env --shell bash)"
  fnm use --install-if-missing
elif ! command -v node >/dev/null 2>&1 || ! command -v pnpm >/dev/null 2>&1; then
  echo "The Alexandria web UI needs fnm (with Node) or both node and pnpm on PATH." >&2
  exit 1
fi

if [[ ! -d node_modules || pnpm-lock.yaml -nt node_modules ]]; then
  pnpm install --frozen-lockfile
fi

pnpm run build
