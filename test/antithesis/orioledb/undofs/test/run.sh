#!/bin/bash
# Host wrapper: build the shim and run the #1717 matrix in the ci-repro image.
#   test/run.sh <linux-pg-install-dir>
set -eu
here=$(cd "$(dirname "$0")/.." && pwd)
pginst=$(cd "$1" && pwd)
docker run --rm -v "$pginst:/pg:ro" -v "$here:/src/shim:ro" ci-repro:ubuntu24 bash -c '
	set -e
	cp -r /src/shim /tmp/undofs-build && make -s -C /tmp/undofs-build
	for am in heap orioledb; do
		for mode in norollback rollback; do
			echo "=== $am / $mode"
			bash /src/shim/test/repro-1717.sh $am $mode
		done
	done'
