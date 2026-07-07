//! Parsing of the structured `key=value;...` log lines produced by [`crate::gen`].
//!
//! The parser is intentionally strict about the fields it cares about and
//! lenient about ordering, which is how most real log ingest paths behave.

use std::fmt;

/// Severity level of a log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    /// Canonical uppercase spelling, matching the on-wire form.
    pub fn as_str(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
        }
    }

    fn parse(raw: &str) -> Result<Self, ParseError> {
        match raw {
            "DEBUG" => Ok(Level::Debug),
            "INFO" => Ok(Level::Info),
            "WARN" => Ok(Level::Warn),
            "ERROR" => Ok(Level::Error),
            other => Err(ParseError::BadLevel(other.to_string())),
        }
    }
}

/// A fully parsed log record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    pub timestamp: u64,
    pub level: Level,
    pub service: String,
    pub code: u16,
    pub reported_latency: u32,
    pub message: String,
}

/// Failure modes for [`parse`].
#[derive(Debug, PartialEq, Eq)]
pub enum ParseError {
    MissingField(&'static str),
    BadInt(&'static str),
    BadLevel(String),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::MissingField(k) => write!(f, "missing required field `{k}`"),
            ParseError::BadInt(k) => write!(f, "field `{k}` is not a valid integer"),
            ParseError::BadLevel(v) => write!(f, "unknown level `{v}`"),
        }
    }
}

impl std::error::Error for ParseError {}

/// Parse one `key=value;key=value;...` line into a [`LogRecord`].
///
/// Unknown keys are ignored; the required keys are `ts`, `level`, `service`,
/// `code` and `msg`. `latency` is optional and defaults to zero.
pub fn parse(line: &str) -> Result<LogRecord, ParseError> {
    let mut timestamp = None;
    let mut level = None;
    let mut service = None;
    let mut code = None;
    let mut reported_latency = 0u32;
    let mut message = None;

    for field in line.split(';') {
        let field = field.trim();
        if field.is_empty() {
            continue;
        }
        let Some((key, value)) = field.split_once('=') else {
            continue;
        };
        match key {
            "ts" => {
                timestamp = Some(value.parse().map_err(|_| ParseError::BadInt("ts"))?);
            }
            "level" => {
                level = Some(Level::parse(value)?);
            }
            "service" => {
                service = Some(value.to_string());
            }
            "code" => {
                code = Some(value.parse().map_err(|_| ParseError::BadInt("code"))?);
            }
            "latency" => {
                reported_latency = value.parse().map_err(|_| ParseError::BadInt("latency"))?;
            }
            "msg" => {
                message = Some(value.to_string());
            }
            _ => {}
        }
    }

    Ok(LogRecord {
        timestamp: timestamp.ok_or(ParseError::MissingField("ts"))?,
        level: level.ok_or(ParseError::MissingField("level"))?,
        service: service.ok_or(ParseError::MissingField("service"))?,
        code: code.ok_or(ParseError::MissingField("code"))?,
        reported_latency,
        message: message.ok_or(ParseError::MissingField("msg"))?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_full_line() {
        let line = "ts=42;level=WARN;service=svc-3;code=503;latency=88;msg=retry backoff";
        let rec = parse(line).expect("should parse");
        assert_eq!(
            rec,
            LogRecord {
                timestamp: 42,
                level: Level::Warn,
                service: "svc-3".to_string(),
                code: 503,
                reported_latency: 88,
                message: "retry backoff".to_string(),
            }
        );
    }

    #[test]
    fn latency_defaults_to_zero() {
        let line = "ts=1;level=INFO;service=svc-0;code=200;msg=ok";
        let rec = parse(line).expect("should parse");
        assert_eq!(rec.reported_latency, 0);
    }

    #[test]
    fn field_order_is_irrelevant() {
        let line = "msg=late;code=200;service=svc-9;level=DEBUG;ts=7";
        let rec = parse(line).expect("should parse");
        assert_eq!(rec.timestamp, 7);
        assert_eq!(rec.level, Level::Debug);
        assert_eq!(rec.service, "svc-9");
    }

    #[test]
    fn missing_required_field_is_an_error() {
        let line = "ts=1;service=svc-0;code=200;msg=ok";
        assert_eq!(parse(line), Err(ParseError::MissingField("level")));
    }

    #[test]
    fn bad_integer_is_an_error() {
        let line = "ts=notanumber;level=INFO;service=svc-0;code=200;msg=ok";
        assert_eq!(parse(line), Err(ParseError::BadInt("ts")));
    }

    #[test]
    fn unknown_level_is_an_error() {
        let line = "ts=1;level=TRACE;service=svc-0;code=200;msg=ok";
        assert_eq!(parse(line), Err(ParseError::BadLevel("TRACE".to_string())));
    }
}
