/*
 * How a backend reads a startup packet's parameters, from PostgreSQL's
 * src/backend/tcop/backend_startup.c (the parameter scan of
 * ProcessStartupPacket), src/backend/utils/adt/bool.c and
 * src/port/pgstrcasecmp.c at REL_18_7. Copyright and licence: COPYRIGHT.
 *
 * Between the VERBATIM marks nothing is changed. What stands in for the rest
 * of PostgreSQL:
 *   - Port: the fields the scan writes. pstrdup and pg_clean_ascii return
 *     their argument and lappend its list, since nothing here reads what
 *     they store.
 *   - ereport: both call sites are FATAL, which ends the backend, so it
 *     returns from the scan with the refusal recorded.
 *   - isupper and tolower: the C locale's answer for a high-bit byte. A
 *     locale can only fold bytes no boolean or parameter name contains.
 */
#include "libc.h"

typedef uint32 ProtocolVersion;
typedef void List;
#define NIL ((List *) 0)

typedef struct Port
{
	char	   *database_name;
	char	   *user_name;
	char	   *cmdline_options;
	char	   *application_name;
	List	   *guc_options;
} Port;

#define pstrdup(s) (s)
#define pg_clean_ascii(s, flags) (s)
#define lappend(list, datum) (list)
#define strncmp(a, b, n) pgproof_strncmp(a, b, n)
#define IS_HIGHBIT_SET(ch) ((unsigned char) (ch) & 0x80)
#define isupper(ch) 0
#define tolower(ch) (ch)
#define ereport(level, rest) do { pgproof_refused = true; return; } while (0)

static bool am_walsender;
static bool am_db_walsender;
static bool pgproof_refused;

static int
pgproof_strncmp(const char *a, const char *b, size_t n)
{
	size_t		i;

	for (i = 0; i < n; i++)
	{
		if (a[i] != b[i] || a[i] == '\0')
			return (int) (unsigned char) a[i] - (int) (unsigned char) b[i];
	}
	return 0;
}

/* VERBATIM src/port/pgstrcasecmp.c */
int
pg_strncasecmp(const char *s1, const char *s2, size_t n)
{
	while (n-- > 0)
	{
		unsigned char ch1 = (unsigned char) *s1++;
		unsigned char ch2 = (unsigned char) *s2++;

		if (ch1 != ch2)
		{
			if (ch1 >= 'A' && ch1 <= 'Z')
				ch1 += 'a' - 'A';
			else if (IS_HIGHBIT_SET(ch1) && isupper(ch1))
				ch1 = tolower(ch1);

			if (ch2 >= 'A' && ch2 <= 'Z')
				ch2 += 'a' - 'A';
			else if (IS_HIGHBIT_SET(ch2) && isupper(ch2))
				ch2 = tolower(ch2);

			if (ch1 != ch2)
				return (int) ch1 - (int) ch2;
		}
		if (ch1 == 0)
			break;
	}
	return 0;
}
/* END VERBATIM */

bool		parse_bool_with_len(const char *value, size_t len, bool *result);

/* VERBATIM src/backend/utils/adt/bool.c */
bool
parse_bool(const char *value, bool *result)
{
	return parse_bool_with_len(value, strlen(value), result);
}

bool
parse_bool_with_len(const char *value, size_t len, bool *result)
{
	/* Check the most-used possibilities first. */
	switch (*value)
	{
		case 't':
		case 'T':
			if (pg_strncasecmp(value, "true", len) == 0)
			{
				if (result)
					*result = true;
				return true;
			}
			break;
		case 'f':
		case 'F':
			if (pg_strncasecmp(value, "false", len) == 0)
			{
				if (result)
					*result = false;
				return true;
			}
			break;
		case 'y':
		case 'Y':
			if (pg_strncasecmp(value, "yes", len) == 0)
			{
				if (result)
					*result = true;
				return true;
			}
			break;
		case 'n':
		case 'N':
			if (pg_strncasecmp(value, "no", len) == 0)
			{
				if (result)
					*result = false;
				return true;
			}
			break;
		case 'o':
		case 'O':
			/* 'o' is not unique enough */
			if (pg_strncasecmp(value, "on", (len > 2 ? len : 2)) == 0)
			{
				if (result)
					*result = true;
				return true;
			}
			else if (pg_strncasecmp(value, "off", (len > 2 ? len : 2)) == 0)
			{
				if (result)
					*result = false;
				return true;
			}
			break;
		case '1':
			if (len == 1)
			{
				if (result)
					*result = true;
				return true;
			}
			break;
		case '0':
			if (len == 1)
			{
				if (result)
					*result = false;
				return true;
			}
			break;
		default:
			break;
	}

	if (result)
		*result = false;		/* suppress compiler warning */
	return false;
}
/* END VERBATIM */

static void
scan_startup_parameters(Port *port, char *buf, int32 len)
/* VERBATIM src/backend/tcop/backend_startup.c */
	{
		int32		offset = sizeof(ProtocolVersion);
		List	   *unrecognized_protocol_options = NIL;

		/*
		 * Scan packet body for name/option pairs.  We can assume any string
		 * beginning within the packet body is null-terminated, thanks to
		 * zeroing extra byte above.
		 */
		port->guc_options = NIL;

		while (offset < len)
		{
			char	   *nameptr = buf + offset;
			int32		valoffset;
			char	   *valptr;

			if (*nameptr == '\0')
				break;			/* found packet terminator */
			valoffset = offset + strlen(nameptr) + 1;
			if (valoffset >= len)
				break;			/* missing value, will complain below */
			valptr = buf + valoffset;

			if (strcmp(nameptr, "database") == 0)
				port->database_name = pstrdup(valptr);
			else if (strcmp(nameptr, "user") == 0)
				port->user_name = pstrdup(valptr);
			else if (strcmp(nameptr, "options") == 0)
				port->cmdline_options = pstrdup(valptr);
			else if (strcmp(nameptr, "replication") == 0)
			{
				/*
				 * Due to backward compatibility concerns the replication
				 * parameter is a hybrid beast which allows the value to be
				 * either boolean or the string 'database'. The latter
				 * connects to a specific database which is e.g. required for
				 * logical decoding while.
				 */
				if (strcmp(valptr, "database") == 0)
				{
					am_walsender = true;
					am_db_walsender = true;
				}
				else if (!parse_bool(valptr, &am_walsender))
					ereport(FATAL,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("invalid value for parameter \"%s\": \"%s\"",
									"replication",
									valptr),
							 errhint("Valid values are: \"false\", 0, \"true\", 1, \"database\".")));
			}
			else if (strncmp(nameptr, "_pq_.", 5) == 0)
			{
				/*
				 * Any option beginning with _pq_. is reserved for use as a
				 * protocol-level option, but at present no such options are
				 * defined.
				 */
				unrecognized_protocol_options =
					lappend(unrecognized_protocol_options, pstrdup(nameptr));
			}
			else
			{
				/* Assume it's a generic GUC option */
				port->guc_options = lappend(port->guc_options,
											pstrdup(nameptr));
				port->guc_options = lappend(port->guc_options,
											pstrdup(valptr));

				/*
				 * Copy application_name to port if we come across it.  This
				 * is done so we can log the application_name in the
				 * connection authorization message.  Note that the GUC would
				 * be used but we haven't gone through GUC setup yet.
				 */
				if (strcmp(nameptr, "application_name") == 0)
				{
					port->application_name = pg_clean_ascii(valptr, 0);
				}
			}
			offset = valoffset + strlen(valptr) + 1;
		}

		/*
		 * If we didn't find a packet terminator exactly at the end of the
		 * given packet length, complain.
		 */
		if (offset != len - 1)
			ereport(FATAL,
					(errcode(ERRCODE_PROTOCOL_VIOLATION),
					 errmsg("invalid startup packet layout: expected terminator as last byte")));
/* END VERBATIM */
	}

/*
 * Whether PostgreSQL starts a walsender for the packet body `buf` of `len`
 * bytes, which begins at the protocol version and which the caller has
 * terminated with buf[len] = '\0', as PostgreSQL does.
 */
int
pgproof_starts_walsender(char *buf, int32_t len)
{
	Port		port = {0};

	am_walsender = false;
	am_db_walsender = false;
	pgproof_refused = false;
	scan_startup_parameters(&port, buf, len);
	return am_walsender && !pgproof_refused;
}
