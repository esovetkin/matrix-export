use std::{borrow::Cow, ops::Range};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Local};
use matrix_sdk::ruma::OwnedUserId;

use super::{date::DateRange, project::sanitize};

pub(crate) struct SearchQuery<'a> {
    pub(super) body: BodyExpression<'a>,
    pub(super) filters: Filters,
}

pub(super) struct BodyExpression<'a> {
    pub text: Cow<'a, str>,
    // Removing conjunctions can conceal invalid syntax. Xapian must also
    // validate the original expression with each custom filter as an operand.
    pub validate: Option<String>,
}

#[derive(Default)]
pub(super) struct Filters {
    pub dates: DateRange,
    pub attachments: Option<Vec<String>>,
    pub senders: Vec<SenderFilter>,
    pub rooms: Vec<RoomFilter>,
}

pub(super) enum RoomFilter {
    Id {
        id: String,
        name_fallback: Option<String>,
    },
    Name(String),
}

pub(super) enum SenderFilter {
    Id(OwnedUserId),
    Name(String),
}

impl<'a> SearchQuery<'a> {
    pub fn parse(text: &'a str) -> Result<Self> {
        Self::parse_with_clock(text, Local::now)
    }

    pub fn parse_at(text: &'a str, now: DateTime<Local>) -> Result<Self> {
        Self::parse_with_clock(text, || now)
    }

    fn parse_with_clock(text: &'a str, clock: impl Fn() -> DateTime<Local>) -> Result<Self> {
        ensure!(
            text.len() <= 4096,
            "search query is too long (limit 4096 bytes)"
        );
        let tokens = lex(text);
        let mut filters = Filters::default();
        let mut depth = 0;
        let mut now = None;
        for token in &tokens {
            match token.kind {
                Kind::Open => depth += 1,
                Kind::Close => depth -= 1,
                Kind::Filter {
                    name,
                    value,
                    signed,
                } => {
                    ensure!(
                        depth == 0 && !signed,
                        "{}: must be a top-level filter",
                        name.text()
                    );
                    filters.add(name, value, || *now.get_or_insert_with(&clock))?;
                }
                _ => {}
            }
        }
        Ok(Self {
            body: body_expression(text, &tokens)?,
            filters,
        })
    }

    pub fn is_unfiltered(&self) -> bool {
        self.body.text.is_empty()
            && self.filters.rooms.is_empty()
            && self.filters.senders.is_empty()
            && self.filters.attachments.is_none()
            && self.filters.dates.is_unbounded()
    }

    pub fn is_room_id_only(&self) -> bool {
        matches!(self.filters.rooms.as_slice(), [RoomFilter::Id { .. }])
            && self.body.text.is_empty()
            && self.filters.dates.is_unbounded()
            && self.filters.senders.is_empty()
            && self.filters.attachments.is_none()
    }
}

impl Filters {
    fn add(
        &mut self,
        name: FilterName,
        value: &str,
        reference: impl FnOnce() -> DateTime<Local>,
    ) -> Result<()> {
        let quoted = value.starts_with('"');
        let value = if quoted {
            Cow::Owned(
                unquote(value).with_context(|| format!("invalid quoted {}: value", name.text()))?,
            )
        } else {
            Cow::Borrowed(value)
        };
        let value = value.trim();
        ensure!(
            name == FilterName::Attachment || !value.is_empty(),
            "{}: needs a value",
            name.text()
        );
        match name {
            FilterName::Attachment => {
                let names = self.attachments.get_or_insert_with(Vec::new);
                if !value.is_empty() {
                    let name = normalize_name(value);
                    ensure!(!name.is_empty(), "attachment: needs a visible name");
                    names.push(name);
                }
            }
            FilterName::Date => self.dates.intersect(DateRange::parse(value, &reference())?),
            FilterName::From => {
                let filter = match OwnedUserId::try_from(value) {
                    Ok(id) => SenderFilter::Id(id),
                    Err(_) => SenderFilter::Name(visible_name(name, value)?),
                };
                self.senders.push(filter);
            }
            FilterName::Room => {
                let filter = if value.starts_with('!') && !value.contains(char::is_whitespace) {
                    RoomFilter::Id {
                        id: value.to_owned(),
                        name_fallback: quoted.then(|| normalize_name(value)),
                    }
                } else {
                    RoomFilter::Name(visible_name(name, value)?)
                };
                self.rooms.push(filter);
            }
        }
        Ok(())
    }
}

pub(super) fn normalize_name(name: &str) -> String {
    sanitize(name)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn visible_name(name: FilterName, value: &str) -> Result<String> {
    let value = normalize_name(value);
    ensure!(!value.is_empty(), "{}: needs a visible value", name.text());
    Ok(value)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FilterName {
    From,
    Date,
    Room,
    Attachment,
}

impl FilterName {
    fn text(self) -> &'static str {
        match self {
            Self::From => "from",
            Self::Date => "date",
            Self::Room => "room",
            Self::Attachment => "attachment",
        }
    }

    fn parse(prefix: &str) -> Option<Self> {
        [Self::From, Self::Date, Self::Room, Self::Attachment]
            .into_iter()
            .find(|name| prefix.eq_ignore_ascii_case(name.text()))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operator {
    And,
    Other,
}

impl Operator {
    fn parse(word: &str) -> Option<Self> {
        if word.eq_ignore_ascii_case("AND") {
            Some(Self::And)
        } else if ["OR", "NOT", "XOR"]
            .iter()
            .any(|op| word.eq_ignore_ascii_case(op))
        {
            Some(Self::Other)
        } else {
            None
        }
    }
}

#[derive(Clone, Copy)]
enum Kind<'a> {
    Open,
    Close,
    Operator(Operator),
    Filter {
        name: FilterName,
        value: &'a str,
        signed: bool,
    },
    Body,
}

impl Kind<'_> {
    fn is_filter(self) -> bool {
        matches!(self, Self::Filter { .. })
    }
}

struct Token<'a> {
    span: Range<usize>,
    kind: Kind<'a>,
}

fn lex(text: &str) -> Vec<Token<'_>> {
    let mut tokens = Vec::new();
    let mut rest = text.trim_start();
    while !rest.is_empty() {
        let start = text.len() - rest.len();
        let head = rest.trim_start_matches(['-', '+']);
        let (kind, len) = if let Some((name, value)) = head
            .split_once(':')
            .and_then(|(prefix, value)| Some((FilterName::parse(prefix)?, value)))
        {
            let value = &value[..word_end(value, true)];
            (
                Kind::Filter {
                    name,
                    value,
                    signed: head != rest,
                },
                rest.len() - head.len() + name.text().len() + 1 + value.len(),
            )
        } else {
            let len = word_end(rest, false);
            let word = &rest[..len];
            let kind = match word {
                "(" => Kind::Open,
                ")" => Kind::Close,
                // Xapian treats an operator immediately followed by '(' as text.
                _ if rest[len..].starts_with('(') => Kind::Body,
                _ => Operator::parse(word).map_or(Kind::Body, Kind::Operator),
            };
            (kind, len)
        };
        tokens.push(Token {
            span: start..start + len,
            kind,
        });
        rest = rest[len..].trim_start();
    }
    tokens
}

fn body_expression<'a>(text: &'a str, tokens: &[Token<'_>]) -> Result<BodyExpression<'a>> {
    if !tokens.iter().any(|token| token.kind.is_filter()) {
        return Ok(BodyExpression {
            text: Cow::Borrowed(text),
            validate: None,
        });
    }
    let mut body = String::with_capacity(text.len());
    let mut validation = String::with_capacity(text.len());
    let mut needs_validation = false;
    let mut end = 0;
    for (i, token) in tokens.iter().enumerate() {
        let gap = &text[end..token.span.start];
        let word = &text[token.span.clone()];
        body.push_str(gap);
        validation.push_str(gap);
        end = token.span.end;
        if token.kind.is_filter() {
            body.push(' ');
            validation.push_str("filter");
            continue;
        }
        validation.push_str(word);
        let adjacent = i.checked_sub(1).is_some_and(|i| tokens[i].kind.is_filter())
            || tokens
                .get(i + 1)
                .is_some_and(|token| token.kind.is_filter());
        match token.kind {
            Kind::Operator(Operator::And) if adjacent => {
                body.push(' ');
                needs_validation = true;
            }
            Kind::Operator(Operator::Other) if adjacent => bail!("combine search filters with AND"),
            _ => body.push_str(word),
        }
    }
    body.push_str(&text[end..]);
    validation.push_str(&text[end..]);
    Ok(BodyExpression {
        text: Cow::Owned(body.trim().to_owned()),
        validate: needs_validation.then_some(validation),
    })
}

fn word_end(text: &str, filter_value: bool) -> usize {
    if !filter_value && text.starts_with(['(', ')']) {
        return 1;
    }
    let mut quoted = false;
    let mut chars = text.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' | '“' | '”' if !filter_value || c == '"' => {
                if !filter_value && !quoted && Operator::parse(&text[..i]).is_some() {
                    return i;
                }
                quoted = !quoted;
            }
            '\\' if quoted && filter_value => {
                chars.next();
            }
            c if !quoted && (c.is_whitespace() || c == '(' || c == ')') => return i,
            _ => {}
        }
    }
    text.len()
}

fn unquote(value: &str) -> Result<String> {
    let mut result = String::new();
    let mut chars = value[1..].chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if chars.next_if_eq(&'"').is_some() => result.push('"'),
            '"' if chars.peek().is_none() => return Ok(result),
            '"' => bail!("unexpected text after closing quote"),
            '\\' if matches!(chars.peek(), Some('"' | '\\')) => result.push(chars.next().unwrap()),
            c => result.push(c),
        }
    }
    bail!("missing closing quote")
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use chrono::TimeZone;

    use super::*;

    #[test]
    fn lexer_preserves_xapian_body_spans_and_explicit_validation() {
        for (input, body, validation) in [
            (
                "  alpha  beta\tOR (delta AND epsilon)  ",
                "  alpha  beta\tOR (delta AND epsilon)  ",
                None,
            ),
            ("α  beta\troom:Team   gamma", "α  beta\t    gamma", None),
            (
                r#"("plan from:alice" OR “room:example”) aNd ROOM:"Project""#,
                r#"("plan from:alice" OR “room:example”)"#,
                Some(r#"("plan from:alice" OR “room:example”) aNd filter"#),
            ),
            (
                r#"room:Project AND"calendar""#,
                r#""calendar""#,
                Some(r#"filter AND"calendar""#),
            ),
            (
                "agenda room:Project NOT(minutes)",
                "agenda   NOT(minutes)",
                None,
            ),
            (
                "room:Project AND (agenda NOT(minutes))",
                "(agenda NOT(minutes))",
                Some("filter AND (agenda NOT(minutes))"),
            ),
            (
                "ROOM:project AND and From:alice",
                "",
                Some("filter AND and filter"),
            ),
        ] {
            let parsed = SearchQuery::parse(input).unwrap();
            assert_eq!(parsed.body.text, body, "{input}");
            assert_eq!(parsed.body.validate.as_deref(), validation, "{input}");
        }
        let body = SearchQuery::parse(r#"“from:alice” AND "room:other""#).unwrap();
        assert!(matches!(body.body.text, Cow::Borrowed(_)));
        assert!(body.filters.rooms.is_empty() && body.filters.senders.is_empty());
    }

    #[test]
    fn typed_filters_preserve_exact_ids_quoted_fallback_and_names() {
        let parsed = SearchQuery::parse(
            r#"FrOm:@Alice:example.test from:"AlIce \"A\"" ROOM:!exact:example.test room:"!Alerts" room:"Team   Name" attachment: ATTACHMENT:"Quarterly ""Plan""""#,
        )
        .unwrap();
        assert!(parsed.body.text.is_empty());
        assert!(matches!(
            parsed.filters.senders.as_slice(),
            [SenderFilter::Id(id), SenderFilter::Name(name)]
                if id.as_str() == "@Alice:example.test" && name == "alice \"a\""
        ));
        assert!(matches!(
            parsed.filters.rooms.as_slice(),
            [
                RoomFilter::Id { id, name_fallback: None },
                RoomFilter::Id { id: fallback, name_fallback: Some(name) },
                RoomFilter::Name(label),
            ] if id == "!exact:example.test" && fallback == "!Alerts" && name == "!alerts" && label == "team name"
        ));
        assert_eq!(
            parsed.filters.attachments,
            Some(vec!["quarterly \"plan\"".into()])
        );
        assert!(
            SearchQuery::parse("attachment:")
                .unwrap()
                .filters
                .attachments
                .unwrap()
                .is_empty()
        );
        assert!(
            SearchQuery::parse(r#"room:"!Alerts""#)
                .unwrap()
                .is_room_id_only()
        );
        assert!(
            !SearchQuery::parse(r#"room:"!Alerts" attachment:"#)
                .unwrap()
                .is_room_id_only()
        );
    }

    #[test]
    fn custom_filters_reject_invalid_composition_without_parsing_the_body_language() {
        for input in [
            "(from:alice)",
            "-room:project",
            "+attachment:",
            "room:project OR body",
            "body XOR room:project",
            r#"room:project NOT"body""#,
            "from:",
            "room:\"\"",
            r#"from:"unterminated"#,
            r#"room:"closed"extra"#,
            "date:incorrect",
            "date:2026-09..2026-08",
        ] {
            assert!(SearchQuery::parse(input).is_err(), "{input}");
        }
        // Ordinary body syntax is validated by Xapian, even when room/date
        // constraints are unsatisfiable.
        assert!(SearchQuery::parse("alpha AND (beta OR) room:absent").is_ok());
        assert!(
            SearchQuery::parse("room:absent AND")
                .unwrap()
                .body
                .validate
                .is_some()
        );
    }

    #[test]
    fn date_filters_resolve_against_one_reference_and_intersect_as_milliseconds() {
        let now = Local
            .with_ymd_and_hms(2026, 8, 20, 17, 42, 55)
            .single()
            .unwrap();
        let calls = Cell::new(0);
        let parsed = SearchQuery::parse_with_clock(r#"date:yesterday date:today"#, || {
            calls.set(calls.get() + 1);
            now
        })
        .unwrap();
        assert_eq!(calls.get(), 1);
        assert!(parsed.filters.dates.is_empty());
        let parsed = SearchQuery::parse_at("date:@10..@12 date:@11..", now).unwrap();
        assert_eq!(
            parsed.filters.dates,
            DateRange {
                start: Some(11000),
                end: Some(13000)
            }
        );
        assert_eq!(
            SearchQuery::parse_at("date:1970-01-01T00:00:00.0009Z", now)
                .unwrap()
                .filters
                .dates,
            DateRange {
                start: Some(1),
                end: Some(1)
            }
        );
    }
}
