#!/usr/bin/env bash
# Reject new top-level directories and non-Go source files outside the
# repository's documented allowlist. Run from the repository root.
set -euo pipefail

allowed_top_dirs=".github cmd deploy docs internal pkg proto schema testdata"
failed=0

fail() {
  echo "::error::$1" >&2
  failed=1
}

while IFS= read -r file; do
  [ -n "$file" ] || continue

  if [[ "$file" == */* ]]; then
    top="${file%%/*}"
    if [[ " $allowed_top_dirs " != *" $top "* ]]; then
      fail "top-level directory '$top' is not in the allowlist ($allowed_top_dirs): $file"
      continue
    fi
  else
    case "$file" in
      *.go|go.mod|go.sum|*.yaml|*.yml|Makefile|Dockerfile|LICENSE|*.md|.gitignore|.golangci.yml) ;;
      *) fail "top-level file is not in the allowlist: $file"; continue ;;
    esac
    continue
  fi

  # Go source is allowed everywhere outside generated/test fixture locations.
  [[ "$file" == *.go ]] && continue

  # Repository metadata, docs, deploy manifests, protobuf definitions and the record schema.
  [[ "$file" == .github/* ]] && continue
  [[ "$file" == deploy/* ]] && continue
  [[ "$file" == docs/* ]] && continue
  [[ "$file" =~ ^proto/.*\.proto$ ]] && continue
  [[ "$file" =~ ^schema/.*\.json$ ]] && continue

  # Offline RPC and command fixtures.
  [[ "$file" =~ ^testdata/(.+/)?[^/]+\.(txt|json|xdr|ndjson)$ ]] && continue
  [[ "$file" =~ ^internal/(.+/)?testdata/.+\.(txt|json|xdr|ndjson|yml|yaml)$ ]] && continue
  [[ "$file" =~ ^pkg/(.+/)?testdata/.+\.(txt|json|xdr|ndjson|yml|yaml)$ ]] && continue

  # No JavaScript/TypeScript source anywhere.
  case "$file" in
    *.ts|*.tsx|*.js|*.jsx)
      fail "JavaScript/TypeScript source is not allowed: $file"
      continue
      ;;
  esac

  fail "non-Go file is not in the allowlist: $file"
done < <(git ls-files --cached --others --exclude-standard)

if [ "$failed" -ne 0 ]; then
  echo "Repository allowlist check failed." >&2
  exit 1
fi

echo "Repository allowlist check passed."
