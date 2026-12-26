/*
 * WAL segment and timeline history file names, from PostgreSQL's
 * src/include/access/xlog_internal.h at REL_18_7. Copyright and licence:
 * COPYRIGHT.
 *
 * Between the VERBATIM marks nothing is changed. What stands in for the rest
 * of PostgreSQL: the types (libc.h), snprintf and sscanf for the one format
 * each is called with, and wal_segment_size, which the timeline does not
 * depend on.
 */
#include "libc.h"

typedef uint32 TimeLineID;
typedef uint64 XLogSegNo;
#define UINT64CONST(x) UINT64_C(x)
#define XLOG_FNAME_LEN	   24
#define XLogSegmentsPerXLogId(wal_segsz_bytes)	\
	(UINT64CONST(0x100000000) / (wal_segsz_bytes))

/* "%08X.history", with its terminator. */
#define snprintf(dst, size, format, tli) \
	do { \
		size_t		pgproof_i; \
		pgproof_put_hex8(dst, tli); \
		for (pgproof_i = 0; pgproof_i < sizeof(".history"); pgproof_i++) \
			(dst)[8 + pgproof_i] = ".history"[pgproof_i]; \
	} while (0)

/* "%08X%08X%08X" */
#define sscanf(src, format, tli, log, seg) \
	(*(tli) = pgproof_get_hex8(src), \
	 *(log) = pgproof_get_hex8((src) + 8), \
	 *(seg) = pgproof_get_hex8((src) + 16))

/* VERBATIM src/include/access/xlog_internal.h */
static inline bool
IsXLogFileName(const char *fname)
{
	return (strlen(fname) == XLOG_FNAME_LEN && \
			strspn(fname, "0123456789ABCDEF") == XLOG_FNAME_LEN);
}

static inline void
XLogFromFileName(const char *fname, TimeLineID *tli, XLogSegNo *logSegNo, int wal_segsz_bytes)
{
	uint32		log;
	uint32		seg;

	sscanf(fname, "%08X%08X%08X", tli, &log, &seg);
	*logSegNo = (uint64) log * XLogSegmentsPerXLogId(wal_segsz_bytes) + seg;
}

static inline void
TLHistoryFileName(char *fname, TimeLineID tli)
{
	snprintf(fname, MAXFNAMELEN, "%08X.history", tli);
}

static inline bool
IsTLHistoryFileName(const char *fname)
{
	return (strlen(fname) == 8 + strlen(".history") &&
			strspn(fname, "0123456789ABCDEF") == 8 &&
			strcmp(fname + 8, ".history") == 0);
}

/* END VERBATIM */

/* The timeline a WAL segment's name carries, or -1 when it is not one. */
int64_t
pgproof_segment_timeline(const char *name)
{
	TimeLineID	tli;
	XLogSegNo	segno;

	if (!IsXLogFileName(name))
		return -1;
	XLogFromFileName(name, &tli, &segno, 16 * 1024 * 1024);
	return (int64_t) tli;
}

/*
 * The timeline a history file's name carries, or -1 when it is not one. As
 * PostgreSQL reads it wherever it has accepted the name: strtoul(name, NULL, 16).
 */
int64_t
pgproof_history_timeline(const char *name)
{
	if (!IsTLHistoryFileName(name))
		return -1;
	return (int64_t) pgproof_get_hex8(name);
}

/*
 * Write a history file's name and return its length. Kani cannot declare a C
 * function that returns void.
 */
int
pgproof_history_file_name(char *name, uint32_t timeline)
{
	TLHistoryFileName(name, timeline);
	return (int) strlen(name);
}
