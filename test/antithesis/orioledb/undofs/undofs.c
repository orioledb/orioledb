/*
 * LD_PRELOAD shim, see undofs.h.
 *
 * Env:
 *   UNDOFS_ROOT     directory whose files are tracked (e.g. PGDATA)
 *   UNDOFS_JOURNAL  absolute journal directory; created on first use, so it
 *                   may live inside UNDOFS_ROOT (it is never tracked)
 *
 * Limitations: writes through stdio and mmap are not seen (treated as
 * durable); dup()ed descriptors are not tracked.
 */
#define _GNU_SOURCE
#include <dirent.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

#include "undofs.h"

#define FD_MAX 65536
#define JCACHE 8

static char root[PATH_MAX];
static size_t root_len;
static char jdir[PATH_MAX];
static size_t jdir_len;
static char *fd_path[FD_MAX];
static int	fd_flags[FD_MAX];

/* per-process cache of open journal/map descriptors */
static struct
{
	uint64_t	ino;
	int			jfd;
	int			mfd;
}			jcache[JCACHE];
static int	jcache_next;

#define REAL(name) static __typeof__(name) *real_##name
REAL(openat);
REAL(close);
REAL(write);
REAL(pwrite);
REAL(pwritev);
REAL(pwritev2);
REAL(writev);
REAL(ftruncate);
REAL(truncate);
REAL(fallocate);
REAL(posix_fallocate);
REAL(fsync);
REAL(fdatasync);
REAL(sync);
REAL(syncfs);
REAL(renameat2);
REAL(unlinkat);
REAL(mkdirat);
REAL(pread);

static void normalize(char *p);

static void
die(const char *msg)
{
	fprintf(stderr, "undofs[%d]: %s: %s\n", getpid(), msg, strerror(errno));
	abort();
}

__attribute__((constructor)) static void
undofs_init(void)
{
	const char *r = getenv("UNDOFS_ROOT");
	const char *j = getenv("UNDOFS_JOURNAL");

#define LOAD(name) real_##name = dlsym(RTLD_NEXT, #name)
	LOAD(openat);
	LOAD(close);
	LOAD(write);
	LOAD(pwrite);
	LOAD(pwritev);
	LOAD(pwritev2);
	LOAD(writev);
	LOAD(ftruncate);
	LOAD(truncate);
	LOAD(fallocate);
	LOAD(posix_fallocate);
	LOAD(fsync);
	LOAD(fdatasync);
	LOAD(sync);
	LOAD(syncfs);
	LOAD(renameat2);
	LOAD(unlinkat);
	LOAD(mkdirat);
	LOAD(pread);

	for (int i = 0; i < JCACHE; i++)
		jcache[i].jfd = jcache[i].mfd = -1;

	if (!r || !j || !*r || !*j)
		return;
	if (!realpath(r, root))
		die("UNDOFS_ROOT must exist");
	if (j[0] != '/')
	{
		errno = EINVAL;
		die("UNDOFS_JOURNAL must be absolute");
	}
	snprintf(jdir, sizeof(jdir), "%s", j);
	normalize(jdir);
	jdir_len = strlen(jdir);
	root_len = strlen(root);
}

static int
enabled(void)
{
	return root_len > 0;
}

/* Lexically normalize an absolute path in place ("//", ".", ".."). */
static void
normalize(char *p)
{
	char		out[PATH_MAX];
	size_t		o = 0;
	char	   *s = p;

	while (*s)
	{
		char	   *e;
		size_t		n;

		while (*s == '/')
			s++;
		if (!*s)
			break;
		e = strchrnul(s, '/');
		n = e - s;
		if (n == 1 && s[0] == '.')
			;
		else if (n == 2 && s[0] == '.' && s[1] == '.')
		{
			while (o > 0 && out[o - 1] != '/')
				o--;
			if (o > 0)
				o--;
		}
		else
		{
			out[o++] = '/';
			memcpy(out + o, s, n);
			o += n;
		}
		s = e;
	}
	if (o == 0)
		out[o++] = '/';
	out[o] = '\0';
	strcpy(p, out);
}

static int
under(const char *path, const char *dir, size_t len)
{
	return strncmp(path, dir, len) == 0 &&
		(path[len] == '/' || path[len] == '\0');
}

/* Absolute path for (dirfd, path); returns 1 if it is tracked. */
static int
resolve(int dirfd, const char *path, char *out)
{
	if (!enabled() || !path)
		return 0;
	if (path[0] == '/')
		snprintf(out, PATH_MAX, "%s", path);
	else
	{
		char		base[PATH_MAX];

		if (dirfd == AT_FDCWD)
		{
			if (!getcwd(base, sizeof(base)))
				return 0;
		}
		else if (dirfd >= 0 && dirfd < FD_MAX && fd_path[dirfd])
			snprintf(base, sizeof(base), "%s", fd_path[dirfd]);
		else
		{
			char		link[64];
			ssize_t		n;

			snprintf(link, sizeof(link), "/proc/self/fd/%d", dirfd);
			n = readlink(link, base, sizeof(base) - 1);
			if (n < 0)
				return 0;
			base[n] = '\0';
		}
		snprintf(out, PATH_MAX, "%s/%s", base, path);
	}
	normalize(out);
	return under(out, root, root_len) && !under(out, jdir, jdir_len);
}

static void
jname(const char *prefix, uint64_t ino, char *out)
{
	snprintf(out, PATH_MAX, "%s/%s%llu", jdir, prefix, (unsigned long long) ino);
}

static int
jopen(const char *prefix, uint64_t ino, int flags)
{
	char		path[PATH_MAX];
	int			fd;

	jname(prefix, ino, path);
	fd = real_openat(AT_FDCWD, path, flags | O_CREAT | O_CLOEXEC, 0600);
	if (fd < 0 && errno == ENOENT)
	{
		if (real_mkdirat(AT_FDCWD, jdir, 0700) != 0 && errno != EEXIST)
			die("mkdir journal dir");
		fd = real_openat(AT_FDCWD, path, flags | O_CREAT | O_CLOEXEC, 0600);
	}
	if (fd < 0)
		die("open journal");
	return fd;
}

static int
linked(int fd)
{
	struct stat st;

	return fstat(fd, &st) == 0 && st.st_nlink > 0;
}

/*
 * Journal and map descriptors for an inode.  Cached descriptors (also those
 * inherited over fork) stay valid across truncation by other processes; a
 * dropped (unlinked) journal is detected and reopened.
 */
static int
jfds(uint64_t ino, int *mfd)
{
	int			i;

	for (i = 0; i < JCACHE; i++)
		if (jcache[i].jfd >= 0 && jcache[i].ino == ino)
		{
			if (linked(jcache[i].jfd) && linked(jcache[i].mfd))
				break;
			real_close(jcache[i].jfd);
			real_close(jcache[i].mfd);
			jcache[i].jfd = jcache[i].mfd = -1;
			break;
		}
	if (i == JCACHE || jcache[i].jfd < 0)
	{
		if (i == JCACHE)
		{
			i = jcache_next;
			jcache_next = (jcache_next + 1) % JCACHE;
			if (jcache[i].jfd >= 0)
			{
				real_close(jcache[i].jfd);
				real_close(jcache[i].mfd);
			}
		}
		jcache[i].ino = ino;
		jcache[i].jfd = jopen(UNDOFS_PREFIX, ino, O_WRONLY | O_APPEND);
		jcache[i].mfd = jopen(UNDOFS_MAP_PREFIX, ino, O_RDWR);
	}
	*mfd = jcache[i].mfd;
	return jcache[i].jfd;
}

static void
journal_append(int jfd, UndoRec *rec, const char *path, const void *pre)
{
	size_t		total;
	char	   *buf;

	rec->magic = UNDOFS_MAGIC;
	rec->pid = getpid();
	rec->path_len = strlen(path);
	total = sizeof(*rec) + rec->path_len + rec->pre_len;
	buf = malloc(total);
	if (!buf)
		die("malloc");
	memcpy(buf, rec, sizeof(*rec));
	memcpy(buf + sizeof(*rec), path, rec->path_len);
	if (rec->pre_len)
		memcpy(buf + sizeof(*rec) + rec->path_len, pre, rec->pre_len);
	/* one write() per record: O_APPEND keeps records whole across processes */
	if (real_write(jfd, buf, total) != (ssize_t) total)
		die("journal write");
	free(buf);
}

/* The inode's changes are durable now (fsync). */
static void
journal_reset(uint64_t ino)
{
	char		path[PATH_MAX];

	jname(UNDOFS_PREFIX, ino, path);
	if (real_truncate(path, 0) != 0 && errno != ENOENT)
		die("truncate journal");
	jname(UNDOFS_MAP_PREFIX, ino, path);
	if (real_truncate(path, 0) != 0 && errno != ENOENT)
		die("truncate map");
}

/* The inode is gone; a reused inode number must not inherit its journal. */
static void
journal_drop(uint64_t ino)
{
	char		path[PATH_MAX];

	jname(UNDOFS_PREFIX, ino, path);
	if (real_unlinkat(AT_FDCWD, path, 0) != 0 && errno != ENOENT)
		die("unlink journal");
	jname(UNDOFS_MAP_PREFIX, ino, path);
	if (real_unlinkat(AT_FDCWD, path, 0) != 0 && errno != ENOENT)
		die("unlink map");
}

/* Save the preimage of blocks [b0, b1] once, then mark them saved. */
static void
save_blocks(int fd, int jfd, int mfd, const char *path, struct stat *st,
			uint64_t b0, uint64_t b1)
{
	uint64_t	lo = b0 * UNDOFS_BLOCK;
	uint64_t	hi = (b1 + 1) * UNDOFS_BLOCK;
	uint64_t	plen = 0;
	char	   *pre = NULL;
	UndoRec		rec = {0};
	char		ones[256];

	if (lo < (uint64_t) st->st_size)
		plen = (hi < (uint64_t) st->st_size ? hi : (uint64_t) st->st_size) - lo;
	if (plen)
	{
		int			rfd = fd;
		ssize_t		n;

		if ((fd_flags[fd] & O_ACCMODE) == O_WRONLY)
			rfd = real_openat(AT_FDCWD, path, O_RDONLY | O_CLOEXEC);
		if (rfd < 0)
			die("open for preimage");
		pre = malloc(plen);
		if (!pre)
			die("malloc");
		n = real_pread(rfd, pre, plen, lo);
		if (rfd != fd)
			real_close(rfd);
		if (n < 0)
			die("pread preimage");
		plen = n;
	}
	rec.ino = st->st_ino;
	rec.off = lo;
	rec.len = hi - lo;
	rec.oldsize = st->st_size;
	rec.pre_len = plen;
	/* journal before map: another writer skipping these blocks is safe */
	journal_append(jfd, &rec, path, pre);
	free(pre);

	memset(ones, 1, sizeof(ones));
	for (uint64_t b = b0; b <= b1;)
	{
		size_t		n = b1 - b + 1 < sizeof(ones) ? b1 - b + 1 : sizeof(ones);

		if (real_pwrite(mfd, ones, n, b) != (ssize_t) n)
			die("map write");
		b += n;
	}
}

/*
 * Protect [lo, hi) of tracked fd before it changes: save the preimage of
 * every block not saved since the last fsync.  Ranges past EOF are recorded
 * too, so rollback knows the size to shrink back to.
 */
static void
protect(int fd, const char *path, uint64_t lo, uint64_t hi)
{
	struct stat st;
	uint64_t	b0,
				b1,
				run = UINT64_MAX;
	unsigned char map[256];
	int			jfd,
				mfd;

	if (hi <= lo || fstat(fd, &st) != 0 || !S_ISREG(st.st_mode))
		return;
	jfd = jfds(st.st_ino, &mfd);
	b0 = lo / UNDOFS_BLOCK;
	b1 = (hi - 1) / UNDOFS_BLOCK;
	for (uint64_t b = b0; b <= b1;)
	{
		size_t		n = b1 - b + 1 < sizeof(map) ? b1 - b + 1 : sizeof(map);
		ssize_t		got = real_pread(mfd, map, n, b);

		if (got < 0)
			die("map read");
		memset(map + got, 0, n - got);
		for (size_t i = 0; i < n; i++, b++)
		{
			if (!map[i] && run == UINT64_MAX)
				run = b;
			else if (map[i] && run != UINT64_MAX)
			{
				save_blocks(fd, jfd, mfd, path, &st, run, b - 1);
				run = UINT64_MAX;
			}
		}
	}
	if (run != UINT64_MAX)
		save_blocks(fd, jfd, mfd, path, &st, run, b1);
}

static int
tracked(int fd)
{
	return enabled() && fd >= 0 && fd < FD_MAX && fd_path[fd] != NULL;
}

static void
synced_fd(int fd)
{
	struct stat st;

	if (fstat(fd, &st) == 0 && S_ISREG(st.st_mode))
		journal_reset(st.st_ino);
}

/* O_SYNC/O_DSYNC descriptors are durable on every write. */
static void
after_write(int fd, ssize_t r)
{
	if (r > 0 && (fd_flags[fd] & (O_SYNC | O_DSYNC)))
		synced_fd(fd);
}

static int
do_openat(int dirfd, const char *path, int flags, mode_t mode)
{
	char		abs[PATH_MAX];
	struct stat st;
	int			in_root = resolve(dirfd, path, abs);
	int			existed = 0;
	int			fd;

	if (in_root)
	{
		existed = lstat(abs, &st) == 0;
		if (existed && (flags & O_TRUNC) && S_ISREG(st.st_mode) &&
			(flags & O_ACCMODE) != O_RDONLY && st.st_size > 0)
		{
			int			tfd = real_openat(AT_FDCWD, abs, O_RDONLY | O_CLOEXEC);

			if (tfd >= 0 && tfd < FD_MAX)
			{
				fd_flags[tfd] = O_RDONLY;
				protect(tfd, abs, 0, st.st_size);
			}
			if (tfd >= 0)
				real_close(tfd);
		}
	}

	fd = real_openat(dirfd, path, flags, mode);
	if (fd < 0 || !in_root || fd >= FD_MAX)
		return fd;

	free(fd_path[fd]);
	fd_path[fd] = strdup(abs);
	fd_flags[fd] = flags;
	if (!existed && (flags & O_CREAT) && fstat(fd, &st) == 0)
		journal_drop(st.st_ino);
	return fd;
}

#define OPEN_MODE(flags) \
	mode_t mode = 0; \
	if ((flags) & (O_CREAT | O_TMPFILE)) \
	{ \
		va_list ap; \
		va_start(ap, flags); \
		mode = va_arg(ap, mode_t); \
		va_end(ap); \
	}

int
open(const char *path, int flags,...)
{
	OPEN_MODE(flags);
	return do_openat(AT_FDCWD, path, flags, mode);
}

int
open64(const char *path, int flags,...)
{
	OPEN_MODE(flags);
	return do_openat(AT_FDCWD, path, flags, mode);
}

int
openat(int dirfd, const char *path, int flags,...)
{
	OPEN_MODE(flags);
	return do_openat(dirfd, path, flags, mode);
}

int
openat64(int dirfd, const char *path, int flags,...)
{
	OPEN_MODE(flags);
	return do_openat(dirfd, path, flags, mode);
}

int
__open_2(const char *path, int flags)
{
	return do_openat(AT_FDCWD, path, flags, 0);
}

int
__open64_2(const char *path, int flags)
{
	return do_openat(AT_FDCWD, path, flags, 0);
}

int
creat(const char *path, mode_t mode)
{
	return do_openat(AT_FDCWD, path, O_CREAT | O_WRONLY | O_TRUNC, mode);
}

int
close(int fd)
{
	if (fd >= 0 && fd < FD_MAX && fd_path[fd])
	{
		free(fd_path[fd]);
		fd_path[fd] = NULL;
	}
	return real_close(fd);
}

ssize_t
pwrite(int fd, const void *buf, size_t n, off_t off)
{
	ssize_t		r;

	if (tracked(fd))
		protect(fd, fd_path[fd], off, off + n);
	r = real_pwrite(fd, buf, n, off);
	if (tracked(fd))
		after_write(fd, r);
	return r;
}

ssize_t
pwrite64(int fd, const void *buf, size_t n, off_t off)
{
	return pwrite(fd, buf, n, off);
}

static size_t
iov_len(const struct iovec *iov, int cnt)
{
	size_t		n = 0;

	for (int i = 0; i < cnt; i++)
		n += iov[i].iov_len;
	return n;
}

ssize_t
pwritev(int fd, const struct iovec *iov, int cnt, off_t off)
{
	ssize_t		r;

	if (tracked(fd))
		protect(fd, fd_path[fd], off, off + iov_len(iov, cnt));
	r = real_pwritev(fd, iov, cnt, off);
	if (tracked(fd))
		after_write(fd, r);
	return r;
}

ssize_t
pwritev64(int fd, const struct iovec *iov, int cnt, off_t off)
{
	return pwritev(fd, iov, cnt, off);
}

static off_t
cur_write_off(int fd)
{
	struct stat st;

	if ((fd_flags[fd] & O_APPEND) && fstat(fd, &st) == 0)
		return st.st_size;
	return lseek(fd, 0, SEEK_CUR);
}

ssize_t
pwritev2(int fd, const struct iovec *iov, int cnt, off_t off, int flags)
{
	ssize_t		r;

	if (tracked(fd))
	{
		off_t		o = off == -1 ? cur_write_off(fd) : off;

		if (o >= 0)
			protect(fd, fd_path[fd], o, o + iov_len(iov, cnt));
	}
	r = real_pwritev2(fd, iov, cnt, off, flags);
	if (tracked(fd))
		after_write(fd, r);
	return r;
}

ssize_t
pwritev64v2(int fd, const struct iovec *iov, int cnt, off_t off, int flags)
{
	return pwritev2(fd, iov, cnt, off, flags);
}

ssize_t
write(int fd, const void *buf, size_t n)
{
	ssize_t		r;

	if (tracked(fd))
	{
		off_t		o = cur_write_off(fd);

		if (o >= 0)
			protect(fd, fd_path[fd], o, o + n);
	}
	r = real_write(fd, buf, n);
	if (tracked(fd))
		after_write(fd, r);
	return r;
}

ssize_t
writev(int fd, const struct iovec *iov, int cnt)
{
	ssize_t		r;

	if (tracked(fd))
	{
		off_t		o = cur_write_off(fd);

		if (o >= 0)
			protect(fd, fd_path[fd], o, o + iov_len(iov, cnt));
	}
	r = real_writev(fd, iov, cnt);
	if (tracked(fd))
		after_write(fd, r);
	return r;
}

/* Size change: protect the cut tail, or the grown range (to shrink back). */
static void
protect_resize(int fd, const char *path, off_t len)
{
	struct stat st;

	if (fstat(fd, &st) != 0)
		return;
	if (len < st.st_size)
		protect(fd, path, len, st.st_size);
	else if (len > st.st_size)
		protect(fd, path, st.st_size, len);
}

int
ftruncate(int fd, off_t len)
{
	if (tracked(fd))
		protect_resize(fd, fd_path[fd], len);
	return real_ftruncate(fd, len);
}

int
ftruncate64(int fd, off_t len)
{
	return ftruncate(fd, len);
}

int
truncate(const char *path, off_t len)
{
	char		abs[PATH_MAX];

	if (resolve(AT_FDCWD, path, abs))
	{
		int			fd = real_openat(AT_FDCWD, abs, O_RDONLY | O_CLOEXEC);

		if (fd >= 0 && fd < FD_MAX)
		{
			fd_flags[fd] = O_RDONLY;
			protect_resize(fd, abs, len);
		}
		if (fd >= 0)
			real_close(fd);
	}
	return real_truncate(path, len);
}

int
truncate64(const char *path, off_t len)
{
	return truncate(path, len);
}

int
fallocate(int fd, int mode, off_t off, off_t len)
{
	if (tracked(fd))
	{
		if (mode == 0)
		{
			struct stat st;

			if (fstat(fd, &st) == 0 && off + len > st.st_size)
				protect_resize(fd, fd_path[fd], off + len);
		}
		else
			protect(fd, fd_path[fd], off, off + len);	/* punch/zero range */
	}
	return real_fallocate(fd, mode, off, len);
}

int
fallocate64(int fd, int mode, off_t off, off_t len)
{
	return fallocate(fd, mode, off, len);
}

int
posix_fallocate(int fd, off_t off, off_t len)
{
	if (tracked(fd))
	{
		struct stat st;

		if (fstat(fd, &st) == 0 && off + len > st.st_size)
			protect_resize(fd, fd_path[fd], off + len);
	}
	return real_posix_fallocate(fd, off, len);
}

int
posix_fallocate64(int fd, off_t off, off_t len)
{
	return posix_fallocate(fd, off, len);
}

/*
 * The journal is reset only after the real fsync returns: a kill in between
 * is a kill during fsync, so losing those writes is still correct.
 */
int
fsync(int fd)
{
	int			r = real_fsync(fd);

	if (r == 0 && tracked(fd))
		synced_fd(fd);
	return r;
}

int
fdatasync(int fd)
{
	int			r = real_fdatasync(fd);

	if (r == 0 && tracked(fd))
		synced_fd(fd);
	return r;
}

static void
reset_all(void)
{
	DIR		   *d = opendir(jdir);
	struct dirent *de;

	if (!d)
		return;
	while ((de = readdir(d)))
		if (strncmp(de->d_name, UNDOFS_PREFIX, strlen(UNDOFS_PREFIX)) == 0)
			journal_reset(strtoull(de->d_name + strlen(UNDOFS_PREFIX), NULL, 10));
	closedir(d);
}

void
sync(void)
{
	real_sync();
	if (enabled())
		reset_all();
}

int
syncfs(int fd)
{
	int			r = real_syncfs(fd);

	if (r == 0 && enabled())
		reset_all();
	return r;
}

/* Metadata is never undone, so a file's last link going away ends its journal. */
static int
do_renameat2(int odir, const char *oldp, int ndir, const char *newp,
			 unsigned flags)
{
	char		nabs[PATH_MAX];
	struct stat nst;
	int			replaced;
	int			r;

	replaced = resolve(ndir, newp, nabs) && lstat(nabs, &nst) == 0 &&
		S_ISREG(nst.st_mode) && nst.st_nlink == 1;
	r = real_renameat2(odir, oldp, ndir, newp, flags);
	if (r == 0 && replaced && !(flags & RENAME_EXCHANGE))
	{
		struct stat ost;

		/* renaming a hard link onto its own inode keeps the inode */
		if (lstat(nabs, &ost) != 0 || ost.st_ino != nst.st_ino)
			journal_drop(nst.st_ino);
	}
	return r;
}

int
rename(const char *o, const char *n)
{
	return do_renameat2(AT_FDCWD, o, AT_FDCWD, n, 0);
}

int
renameat(int od, const char *o, int nd, const char *n)
{
	return do_renameat2(od, o, nd, n, 0);
}

int
renameat2(int od, const char *o, int nd, const char *n, unsigned flags)
{
	return do_renameat2(od, o, nd, n, flags);
}

static int
do_unlinkat(int dirfd, const char *path, int flags)
{
	char		abs[PATH_MAX];
	struct stat st;
	int			last;
	int			r;

	last = !(flags & AT_REMOVEDIR) && resolve(dirfd, path, abs) &&
		lstat(abs, &st) == 0 && S_ISREG(st.st_mode) && st.st_nlink == 1;
	r = real_unlinkat(dirfd, path, flags);
	if (r == 0 && last)
		journal_drop(st.st_ino);
	return r;
}

int
unlink(const char *path)
{
	return do_unlinkat(AT_FDCWD, path, 0);
}

int
unlinkat(int dirfd, const char *path, int flags)
{
	return do_unlinkat(dirfd, path, flags);
}

int
remove(const char *path)
{
	struct stat st;

	if (lstat(path, &st) == 0 && S_ISDIR(st.st_mode))
		return do_unlinkat(AT_FDCWD, path, AT_REMOVEDIR);
	return do_unlinkat(AT_FDCWD, path, 0);
}
