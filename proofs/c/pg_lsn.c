/*
 * pg_lsn_in_internal, from PostgreSQL's src/backend/utils/adt/pg_lsn.c at
 * REL_18_7. Copyright and licence: COPYRIGHT.
 *
 * Between the VERBATIM marks nothing is changed. What stands in for the rest
 * of PostgreSQL: the types and Assert (libc.h), the two constants below, which
 * are its own, and strtoul, whose shim says why it is exact here.
 */
#include "libc.h"

typedef uint64 XLogRecPtr;
#define InvalidXLogRecPtr	0
#define MAXPG_LSNCOMPONENT	8
#define strtoul(s, end, base) pgproof_strtoul16(s)

/* VERBATIM src/backend/utils/adt/pg_lsn.c */
XLogRecPtr
pg_lsn_in_internal(const char *str, bool *have_error)
{
	int			len1,
				len2;
	uint32		id,
				off;
	XLogRecPtr	result;

	Assert(have_error != NULL);
	*have_error = false;

	/* Sanity check input format. */
	len1 = strspn(str, "0123456789abcdefABCDEF");
	if (len1 < 1 || len1 > MAXPG_LSNCOMPONENT || str[len1] != '/')
	{
		*have_error = true;
		return InvalidXLogRecPtr;
	}
	len2 = strspn(str + len1 + 1, "0123456789abcdefABCDEF");
	if (len2 < 1 || len2 > MAXPG_LSNCOMPONENT || str[len1 + 1 + len2] != '\0')
	{
		*have_error = true;
		return InvalidXLogRecPtr;
	}

	/* Decode result. */
	id = (uint32) strtoul(str, NULL, 16);
	off = (uint32) strtoul(str + len1 + 1, NULL, 16);
	result = ((uint64) id << 32) | off;

	return result;
}
/* END VERBATIM */

uint64_t
pgproof_lsn_in(const char *text, int *have_error)
{
	bool		error = false;
	XLogRecPtr	lsn = pg_lsn_in_internal(text, &error);

	*have_error = error;
	return lsn;
}
