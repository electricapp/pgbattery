/*
 * What the vendored PostgreSQL functions call from libc and postgres.h.
 *
 * CBMC has no body for strspn, strtoul or the printf family, so each is
 * written out here for the arguments its call sites pass. These are ours, not
 * PostgreSQL's.
 */
#ifndef PGPROOF_LIBC_H
#define PGPROOF_LIBC_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef uint32_t uint32;
typedef uint64_t uint64;
typedef int32_t int32;

#define Assert(condition) ((void) 0)

static size_t
pgproof_strlen(const char *s)
{
	size_t		n = 0;

	while (s[n] != '\0')
		n++;
	return n;
}

static int
pgproof_strcmp(const char *a, const char *b)
{
	size_t		i = 0;

	while (a[i] != '\0' && a[i] == b[i])
		i++;
	return (int) (unsigned char) a[i] - (int) (unsigned char) b[i];
}

static int
pgproof_hex_value(char c)
{
	if (c >= '0' && c <= '9')
		return c - '0';
	if (c >= 'A' && c <= 'F')
		return c - 'A' + 10;
	if (c >= 'a' && c <= 'f')
		return c - 'a' + 10;
	return -1;
}

/*
 * strspn for the two sets its callers pass, told apart by whether lower case
 * counts: "0123456789ABCDEF" is 16 long, the one with "abcdef" 22.
 */
static size_t
pgproof_strspn(const char *s, size_t accepted)
{
	size_t		n = 0;

	while (pgproof_hex_value(s[n]) >= 0 &&
		   (accepted > 16 || !(s[n] >= 'a' && s[n] <= 'f')))
		n++;
	return n;
}

/*
 * strtoul(s, NULL, 16) where strspn has already found one to eight hex digits
 * at s: no sign, prefix, whitespace or overflow can occur.
 */
static unsigned long
pgproof_strtoul16(const char *s)
{
	unsigned long value = 0;
	size_t		i;

	for (i = 0; i < 8 && pgproof_hex_value(s[i]) >= 0; i++)
		value = (value << 4) | (unsigned long) pgproof_hex_value(s[i]);
	return value;
}

/* snprintf of one "%08X". */
static void
pgproof_put_hex8(char *dst, uint32 value)
{
	int			i;

	for (i = 0; i < 8; i++)
		dst[i] = "0123456789ABCDEF"[(value >> (28 - 4 * i)) & 0xF];
}

/* sscanf of one "%08X" where IsXLogFileName has found eight digits. */
static uint32
pgproof_get_hex8(const char *src)
{
	uint32		value = 0;
	int			i;

	for (i = 0; i < 8; i++)
		value = (value << 4) | (uint32) pgproof_hex_value(src[i]);
	return value;
}

#define strlen(s) pgproof_strlen(s)
#define strcmp(a, b) pgproof_strcmp(a, b)
#define strspn(s, set) pgproof_strspn(s, sizeof(set) - 1)

#endif
