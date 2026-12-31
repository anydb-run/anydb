#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
shared="$HOME/.local/share/cargo_sh"
if [[ ! -d "$shared" ]]; then
  git clone --depth=1 https://atomgit.com/i18n-site/cargo_sh.git "$shared"
  (cd "$shared" && bun install)
else
  git -C "$shared" pull --ff-only
fi
if [[ ! -e sh ]]; then
  ln -s "$shared" sh
fi
mkdir -p skill
for file in sh/skill/*.md; do
  link="skill/${file##*/}"
  if [[ -f "$file" && ! -e "$link" && ! -L "$link" ]]; then
    ln -s "../$file" "$link"
  fi
done
mise trust
