#!/bin/sh
# Inside a container with the pgdata volume at /data: list non-empty undofs
# journals with the file they belong to and the undo records they hold.
cd /data/.undofs 2>/dev/null || { echo "no journal"; exit 0; }
for j in d-*; do
	[ -s "$j" ] || continue
	ino=${j#d-}
	path=$(find /data -inum "$ino" -not -path '/data/.undofs/*' 2>/dev/null | sed 's|^/data/||')
	printf '%8s bytes  %-45s' "$(stat -c %s "$j")" "${path:-(removed)}"
	# records: 48-byte header; path_len at 40, pre_len at 44; off at 16, oldsize at 32
	od -An -v -tu8 -j16 -N8 "$j" | tr -d ' \n' | sed 's/^/ first off=/'
	od -An -v -tu8 -j32 -N8 "$j" | tr -d ' \n' | sed 's/^/ oldsize=/'
	echo
done
