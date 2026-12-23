#!/usr/bin/env bash
# Per-package statement coverage from a Go cover profile. Exits 1 when any
# package outside cmd/ is below the threshold.
#
#   scripts/cover.sh cover.out 90
set -euo pipefail

profile=$1
min=$2

awk -v min="$min" '
NR == 1 { next } # "mode:" header

{
	pkg = $1
	sub(/\/[^\/]*$/, "", pkg) # drop /file.go:start,end
	stmts[pkg] += $2
	if ($3 > 0) covered[pkg] += $2
}

END {
	failed = 0
	for (pkg in stmts) {
		if (pkg ~ /\/cmd\//) continue
		pct = sprintf("%.1f", 100 * covered[pkg] / stmts[pkg]) + 0
		printf "%6.1f%%  %s\n", pct, pkg
		if (pct < min) failed = 1
	}
	if (failed) {
		print "coverage: a package is below " min "%" > "/dev/stderr"
		exit 1
	}
}' "$profile" | sort -k2
