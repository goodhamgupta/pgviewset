#!/usr/bin/env bash
set -euo pipefail

root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
output_dir="${root_dir}/spec/generated"
source_file="${root_dir}/docs/pgviewkit-spec.md"

mkdir -p "${output_dir}"
rm -f "${output_dir}/pgviewkit.qnt" "${output_dir}/pgviewkit_tests.qnt"

if command -v lmt >/dev/null 2>&1; then
  (
    cd "${output_dir}"
    lmt "${source_file}"
  )
else
  awk -v output_dir="${output_dir}" '
    BEGIN { active = 0; target = "" }
    $1 == "```quint" && $3 == "+=" {
      target = $2
      if (target !~ /^[A-Za-z0-9_.-]+$/) {
        print "unsafe Quint tangle target: " target > "/dev/stderr"
        exit 2
      }
      active = 1
      next
    }
    active && /^```[[:space:]]*$/ {
      active = 0
      target = ""
      next
    }
    active {
      print $0 >> (output_dir "/" target)
    }
  ' "${source_file}"
fi
