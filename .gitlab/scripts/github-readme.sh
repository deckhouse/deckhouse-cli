#!/usr/bin/env bash
#
# Generate .github/README.md, the README of the GitHub mirror.
#
# GitHub shows .github/README.md in place of the root README.md, GitLab shows
# the root one. So the mirror notice appears on GitHub only, while the push
# mirror keeps the commits identical. The file is README.md with the notice on
# top and relative links made root-relative: from .github/ they would resolve
# to .github/internal/... and break.
#
# Usage:
#   github-readme.sh          regenerate .github/README.md
#   github-readme.sh --check  fail if .github/README.md is out of date

set -euo pipefail

cd "$(dirname "$0")/../.."

generate() {
  cat <<'EOF'
> [!NOTE]
> This repository is a read-only mirror. deckhouse-cli is developed in an internal repository; its `main` and `release-*` branches and release tags are mirrored here automatically.

EOF
  # internal/x -> /internal/x. Anchors, root-relative links and URLs stay as they are.
  sed -E 's#\]\(([^)#/:][^):]*)\)#](/\1)#g' README.md
}

case "${1:-}" in
  "")
    generate > .github/README.md
    ;;
  --check)
    if ! diff -u .github/README.md <(generate); then
      echo ".github/README.md is out of date: run bash .gitlab/scripts/github-readme.sh and commit the result" >&2
      exit 1
    fi
    ;;
  *)
    echo "usage: $0 [--check]" >&2
    exit 2
    ;;
esac
