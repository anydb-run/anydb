#!/usr/bin/env bash
set -euo pipefail
unset CDPATH
cd "$(dirname "${BASH_SOURCE[0]}")"
shared="$HOME/.local/share/cargo_sh"

if [[ -e sh || -L sh ]]; then
  if [[ -d sh/.git || -f sh/.git ]]; then
    shared=$(cd sh && pwd -P)
  elif [[ ! -L sh || "$(readlink sh)" != "$shared" ]]; then
    echo '保留已有 sh 路径，无法确认工具仓。' >&2
    exit 1
  fi
fi

if [[ -e "$shared" || -L "$shared" ]]; then
  if [[ ! -d "$shared/.git" && ! -f "$shared/.git" ]]; then
    echo '保留已有工具目录，缺少 Git 元数据。' >&2
    exit 1
  fi
  shared=$(cd "$shared" && pwd -P)
  [[ $(git -C "$shared" rev-parse --show-toplevel) == "$shared" ]] || exit 1
  case $(git -C "$shared" remote get-url origin) in
    https://atomgit.com/i18n-site/cargo_sh.git|git@atomgit.com:i18n-site/cargo_sh.git) ;;
    *) echo '工具仓来源不符，保留原目录。' >&2; exit 1 ;;
  esac
  git -C "$shared" pull --ff-only origin
  (cd "$shared" && bun install)
else
  mkdir -p "$(dirname "$shared")"
  stage=$(mktemp -d "$shared.XXXXXXXX")
  trap 'rm -rf -- "$stage"' EXIT
  git clone --depth=1 https://atomgit.com/i18n-site/cargo_sh.git "$stage"
  (cd "$stage" && bun install)
  [[ ! -e "$shared" && ! -L "$shared" ]] || exit 1
  mv "$stage" "$shared"
  trap - EXIT
fi

if [[ ! -e sh && ! -L sh ]]; then
  ln -s "$shared" sh
fi
mise trust || true
