#!/usr/bin/env bash
# GitHub Actions: install fnm, Node 24, and pnpm so `cargo build` can embed the UI.
set -euo pipefail

if ! command -v fnm >/dev/null 2>&1; then
  curl -fsSL https://fnm.vercel.app/install | bash -s -- --install-dir "$HOME/.local/share/fnm" --skip-shell
fi
export PATH="$HOME/.local/share/fnm:$PATH"
eval "$(fnm env --shell bash)"
fnm install 24
fnm use 24

if ! command -v pnpm >/dev/null 2>&1; then
  npm install -g pnpm@12
fi

if [[ -n "${GITHUB_PATH:-}" ]]; then
  node_bin="$(dirname "$(command -v node)")"
  echo "$node_bin" >> "$GITHUB_PATH"
  echo "$(dirname "$(command -v pnpm)")" >> "$GITHUB_PATH"
fi
