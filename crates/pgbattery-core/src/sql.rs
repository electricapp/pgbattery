//! Values and names written into SQL text, quoted as `PostgreSQL` quotes them.

use std::iter::once;

#[cfg(kani)]
mod proofs;

/// `value` as a string literal, as `quote_literal` writes it: the same string
/// whatever `standard_conforming_strings` says.
#[must_use]
pub fn quote_literal(value: &str) -> String {
    literal(value).collect()
}

/// `name` as a quoted identifier, as `quote_ident` writes one that needs it.
#[must_use]
pub fn quote_identifier(name: &str) -> String {
    quoted(name, '"', false).collect()
}

fn literal(value: &str) -> impl Iterator<Item = char> {
    let escapes = value.bytes().any(|byte| byte == b'\\');
    let marker = escapes.then_some('E');
    marker.into_iter().chain(quoted(value, '\'', escapes))
}

/// `text` between two of `quote`, with every `quote` in it doubled, and every
/// backslash too if it `escapes`.
fn quoted(text: &str, quote: char, escapes: bool) -> impl Iterator<Item = char> {
    let doubled = move |c| c == quote || (escapes && c == '\\');
    let inside = text
        .chars()
        .flat_map(move |c| doubled(c).then_some(c).into_iter().chain(once(c)));
    once(quote).chain(inside).chain(once(quote))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_cannot_end_its_literal() {
        assert_eq!(quote_literal("app"), "'app'");
        assert_eq!(quote_literal("o'brien"), "'o''brien'");
        // Without the E, a server with standard_conforming_strings off reads
        // the backslash as escaping the quote that closes the literal.
        assert_eq!(quote_literal("a\\"), "E'a\\\\'");
        assert_eq!(quote_literal("\\'; DROP"), "E'\\\\''; DROP'");
    }

    #[test]
    fn a_name_cannot_end_its_quotes() {
        assert_eq!(quote_identifier("app"), "\"app\"");
        assert_eq!(quote_identifier("we\"ird"), "\"we\"\"ird\"");
    }
}
