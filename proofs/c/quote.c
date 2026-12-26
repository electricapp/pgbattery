/*
 * Identifier and literal quoting, from PostgreSQL's
 * src/backend/utils/adt/ruleutils.c, src/backend/utils/adt/quote.c and
 * src/include/c.h at REL_18_7. Copyright and licence: COPYRIGHT.
 *
 * Between the VERBATIM marks nothing is changed. What stands in for the rest
 * of PostgreSQL:
 *   - quote_all_identifiers is on, as SET quote_all_identifiers makes it:
 *     pgbattery quotes every identifier. The keyword lookup is then never
 *     reached.
 *   - palloc hands out one static buffer, large enough for the longest input
 *     a proof passes.
 */
#include "libc.h"

typedef struct ScanKeywordList ScanKeywordList;
static const bool quote_all_identifiers = true;
#define ScanKeywordLookup(ident, keywords) (-1)
#define UNRESERVED_KEYWORD 0
static const unsigned char ScanKeywordCategories[1] = {0};

static char pgproof_heap[64];
#define palloc(size) pgproof_heap

/* VERBATIM src/include/c.h */
#define SQL_STR_DOUBLE(ch, escape_backslash)	\
	((ch) == '\'' || ((ch) == '\\' && (escape_backslash)))

#define ESCAPE_STRING_SYNTAX	'E'
/* END VERBATIM */

/* VERBATIM src/backend/utils/adt/ruleutils.c */
const char *
quote_identifier(const char *ident)
{
	/*
	 * Can avoid quoting if ident starts with a lowercase letter or underscore
	 * and contains only lowercase letters, digits, and underscores, *and* is
	 * not any SQL keyword.  Otherwise, supply quotes.
	 */
	int			nquotes = 0;
	bool		safe;
	const char *ptr;
	char	   *result;
	char	   *optr;

	/*
	 * would like to use <ctype.h> macros here, but they might yield unwanted
	 * locale-specific results...
	 */
	safe = ((ident[0] >= 'a' && ident[0] <= 'z') || ident[0] == '_');

	for (ptr = ident; *ptr; ptr++)
	{
		char		ch = *ptr;

		if ((ch >= 'a' && ch <= 'z') ||
			(ch >= '0' && ch <= '9') ||
			(ch == '_'))
		{
			/* okay */
		}
		else
		{
			safe = false;
			if (ch == '"')
				nquotes++;
		}
	}

	if (quote_all_identifiers)
		safe = false;

	if (safe)
	{
		/*
		 * Check for keyword.  We quote keywords except for unreserved ones.
		 * (In some cases we could avoid quoting a col_name or type_func_name
		 * keyword, but it seems much harder than it's worth to tell that.)
		 *
		 * Note: ScanKeywordLookup() does case-insensitive comparison, but
		 * that's fine, since we already know we have all-lower-case.
		 */
		int			kwnum = ScanKeywordLookup(ident, &ScanKeywords);

		if (kwnum >= 0 && ScanKeywordCategories[kwnum] != UNRESERVED_KEYWORD)
			safe = false;
	}

	if (safe)
		return ident;			/* no change needed */

	result = (char *) palloc(strlen(ident) + nquotes + 2 + 1);

	optr = result;
	*optr++ = '"';
	for (ptr = ident; *ptr; ptr++)
	{
		char		ch = *ptr;

		if (ch == '"')
			*optr++ = '"';
		*optr++ = ch;
	}
	*optr++ = '"';
	*optr = '\0';

	return result;
}
/* END VERBATIM */

/* VERBATIM src/backend/utils/adt/quote.c */
static size_t
quote_literal_internal(char *dst, const char *src, size_t len)
{
	const char *s;
	char	   *savedst = dst;

	for (s = src; s < src + len; s++)
	{
		if (*s == '\\')
		{
			*dst++ = ESCAPE_STRING_SYNTAX;
			break;
		}
	}

	*dst++ = '\'';
	while (len-- > 0)
	{
		if (SQL_STR_DOUBLE(*src, true))
			*dst++ = *src;
		*dst++ = *src++;
	}
	*dst++ = '\'';

	return dst - savedst;
}
/* END VERBATIM */

const char *
pgproof_quote_identifier(const char *ident)
{
	return quote_identifier(ident);
}

/* The literal for `value`, terminated. */
const char *
pgproof_quote_literal(const char *value)
{
	size_t		len = quote_literal_internal(pgproof_heap, value, strlen(value));

	pgproof_heap[len] = '\0';
	return pgproof_heap;
}
