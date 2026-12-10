/*
 * undofs-rollback ROOT JOURNAL_DIR: undo every journaled write that was not
 * fsynced before the crash, then empty the journal.  See undofs.h.
 *
 * Each JOURNAL_DIR/d-<ino> holds one inode's un-fsynced changes in write
 * order; they are undone newest first on whichever file under ROOT has that
 * inode now, which is then cut back to its size at the last fsync.
 * Journals of inodes no longer under ROOT are discarded.
 */
#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "undofs.h"

typedef struct
{
	uint64_t	ino;
	char	   *path;
} Ent;

static Ent *files;
static size_t nfiles,
			cap_files;
static const char *skip_dir;

static int
collect(const char *p, const struct stat *st, int flag, struct FTW *ftw)
{
	(void) ftw;
	if (flag == FTW_D && strcmp(p, skip_dir) == 0)
		return FTW_SKIP_SUBTREE;
	if (flag != FTW_F || !S_ISREG(st->st_mode))
		return FTW_CONTINUE;
	if (nfiles == cap_files)
	{
		cap_files = cap_files ? cap_files * 2 : 4096;
		files = realloc(files, cap_files * sizeof(Ent));
	}
	files[nfiles].ino = st->st_ino;
	files[nfiles].path = strdup(p);
	nfiles++;
	return FTW_CONTINUE;
}

static int
cmp_ino(const void *a, const void *b)
{
	uint64_t	x = ((const Ent *) a)->ino,
				y = ((const Ent *) b)->ino;

	return x < y ? -1 : x > y;
}

static const char *
path_of(uint64_t ino)
{
	Ent			key = {ino, NULL};
	Ent		   *e = bsearch(&key, files, nfiles, sizeof(Ent), cmp_ino);

	return e ? e->path : NULL;
}

static int
fail(const char *what, const char *path)
{
	fprintf(stderr, "undofs-rollback: %s %s: %s\n", what, path, strerror(errno));
	return 1;
}

int
main(int argc, char **argv)
{
	char		jdir[PATH_MAX];
	DIR		   *d;
	struct dirent *de;
	long		nj = 0,
				nrec = 0,
				undone_files = 0,
				orphan = 0;
	unsigned long long journal_bytes = 0,
				undone_bytes = 0;
	int			verbose = getenv("UNDOFS_VERBOSE") != NULL;

	if (argc != 3)
	{
		fprintf(stderr, "usage: %s ROOT JOURNAL_DIR\n", argv[0]);
		return 2;
	}
	if (!realpath(argv[2], jdir))
	{
		printf("undofs-rollback: no journal, nothing to do\n");
		return 0;
	}
	skip_dir = jdir;
	if (nftw(argv[1], collect, 64, FTW_PHYS | FTW_ACTIONRETVAL) != 0)
		return fail("walk", argv[1]);
	qsort(files, nfiles, sizeof(Ent), cmp_ino);

	d = opendir(jdir);
	if (!d)
		return fail("opendir", jdir);
	while ((de = readdir(d)))
	{
		char		jpath[PATH_MAX];
		const char *target;
		FILE	   *f;
		char	   *buf,
				   *p;
		long		size;
		long		cnt = 0,
					cap = 64;
		UndoRec   **recs;
		int			fd;

		snprintf(jpath, sizeof(jpath), "%s/%s", jdir, de->d_name);
		if (strncmp(de->d_name, UNDOFS_MAP_PREFIX, strlen(UNDOFS_MAP_PREFIX)) == 0)
		{
			if (unlink(jpath) != 0)
				return fail("unlink", jpath);
			continue;
		}
		if (strncmp(de->d_name, UNDOFS_PREFIX, strlen(UNDOFS_PREFIX)) != 0)
			continue;
		f = fopen(jpath, "rb");
		if (!f)
			return fail("open", jpath);
		fseek(f, 0, SEEK_END);
		size = ftell(f);
		fseek(f, 0, SEEK_SET);
		buf = malloc(size ? size : 1);
		if (fread(buf, 1, size, f) != (size_t) size)
			return fail("read", jpath);
		fclose(f);
		nj++;
		journal_bytes += size;

		/* parse; a torn final record (killed mid-append) is dropped */
		recs = malloc(cap * sizeof(*recs));
		p = buf;
		while (p + sizeof(UndoRec) <= buf + size)
		{
			UndoRec    *r = (UndoRec *) p;

			if (r->magic != UNDOFS_MAGIC)
			{
				fprintf(stderr, "undofs-rollback: bad record in %s\n", jpath);
				return 1;
			}
			if (p + sizeof(UndoRec) + r->path_len + r->pre_len > buf + size)
				break;
			if (cnt == cap)
				recs = realloc(recs, (cap *= 2) * sizeof(*recs));
			recs[cnt++] = r;
			p += sizeof(UndoRec) + r->path_len + r->pre_len;
		}
		nrec += cnt;

		target = cnt ? path_of(recs[0]->ino) : NULL;
		if (cnt && !target)
			orphan++;
		if (target)
		{
			fd = open(target, O_WRONLY);
			if (fd < 0)
				return fail("open", target);
			for (long i = cnt - 1; i >= 0; i--)
			{
				UndoRec    *r = recs[i];
				char	   *pre = (char *) (r + 1) + r->path_len;

				if (r->pre_len &&
					pwrite(fd, pre, r->pre_len, r->off) != (ssize_t) r->pre_len)
					return fail("pwrite", target);
				undone_bytes += r->pre_len;
			}
			if (ftruncate(fd, recs[0]->oldsize) != 0)
				return fail("ftruncate", target);
			close(fd);
			undone_files++;
			if (verbose)
				fprintf(stderr, "undo %ld writes on %s\n", cnt, target);
		}
		free(recs);
		free(buf);
		if (unlink(jpath) != 0)
			return fail("unlink", jpath);
	}
	closedir(d);

	printf("undofs-rollback: %ld journals (%llu bytes), %ld writes undone on %ld files "
		   "(%llu bytes), %ld journals of removed files dropped\n",
		   nj, journal_bytes, nrec, undone_files, undone_bytes, orphan);
	return 0;
}
