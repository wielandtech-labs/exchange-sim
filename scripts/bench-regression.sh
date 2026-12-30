#!/bin/sh
# Compares the matching latency of the working tree with that of a base commit.
#
#   scripts/bench-regression.sh <base commit>
#
# Both are measured on this machine in alternating rounds, because results from
# different machines, or from minutes apart on a shared one, are not comparable.
set -eu

base=$(git rev-parse --verify "$1^{commit}")
root=$(git rev-parse --show-toplevel)
# Many short rounds: comparing a commit with itself this way stayed within 4%, while
# a few long rounds differed by up to 25%.
rounds=200
tmp=$(mktemp -d)
trap 'git -C "$root" worktree remove --force "$tmp/src" 2>/dev/null || true; rm -rf "$tmp"' EXIT

cd "$root"
git worktree add --quiet --detach "$tmp/src" "$base"
(cd "$tmp/src" && go test -c -o "$tmp/base.test" ./engine)
go test -c -o "$tmp/head.test" ./engine
go build -o "$tmp/benchgate" ./scripts/benchgate

run() {
	"$tmp/$1.test" -test.run '^$' -test.bench 'P99$' -test.benchtime 50000x >>"$tmp/$1.txt"
}
i=0
while [ "$i" -lt "$rounds" ]; do
	run base
	run head
	i=$((i + 1))
done
"$tmp/benchgate" "$tmp/base.txt" "$tmp/head.txt"
