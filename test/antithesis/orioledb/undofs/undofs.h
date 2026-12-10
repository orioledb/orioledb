/*
 * undofs: simulate loss of un-fsynced writes without FUSE or privileges.
 *
 * The LD_PRELOAD shim lets every write reach the real file (so all
 * processes see it), but first appends the overwritten bytes to the undo
 * journal of that inode (JOURNAL/d-<ino>).  Only the first preimage of each
 * block since the last fsync matters, so a per-inode block map
 * (JOURNAL/m-<ino>, one byte per block) skips blocks already saved.  A
 * successful fsync/fdatasync truncates both, so the journal holds at most
 * one copy of each block changed since the last fsync.
 * After a crash (SIGKILL of everything), undofs-rollback applies the
 * journals in reverse, leaving only what was fsynced -- like LazyFS
 * clear-cache.  As with LazyFS, metadata (create/unlink/rename) is never
 * undone.
 */
#ifndef UNDOFS_H
#define UNDOFS_H

#include <stdint.h>

#define UNDOFS_MAGIC 0x55444653u	/* "UDFS" */
#define UNDOFS_PREFIX "d-"
#define UNDOFS_MAP_PREFIX "m-"
#define UNDOFS_BLOCK 4096

/*
 * Undo record: restore pre_len bytes at off.  Rollback applies an inode's
 * records newest first, then truncates the file to the first record's
 * oldsize (its size at the last fsync).
 */
typedef struct
{
	uint32_t	magic;
	uint32_t	pid;
	uint64_t	ino;
	uint64_t	off;
	uint64_t	len;			/* protected range length (diagnostics) */
	uint64_t	oldsize;		/* file size when recorded */
	uint32_t	path_len;		/* path at write time, for diagnostics */
	uint32_t	pre_len;		/* preimage bytes following the path */
} UndoRec;

#endif
