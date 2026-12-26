//! Regular expressions for filters, in linear time.

use std::sync::Arc;

use pyo3::prelude::*;

use crate::errors::senorita_error;

/// Memory a compiled pattern may use.
const REGEX_SIZE_LIMIT: usize = 1 << 20;

/// A regular expression that always matches in linear time (no ReDoS).
///
/// Rust's `regex` syntax: no backreferences and no look-around, which is what
/// makes linear time possible. Flags: `i` (ignore case), `m` (multi-line),
/// `s` (dot matches newline), `x` (ignore whitespace and allow comments).
#[pyclass(frozen, name = "Regex", module = "senorita._core")]
pub struct PyRegex {
    /// Shared with the matcher of the filter: a clone of the `Regex` would start
    /// with an empty cache and fill it again.
    pub(crate) inner: Arc<regex::Regex>,
    pattern: String,
    flags: String,
}

#[pymethods]
impl PyRegex {
    #[new]
    #[pyo3(signature = (pattern, flags = "", max_length = 4096))]
    fn new(pattern: &str, flags: &str, max_length: usize) -> PyResult<Self> {
        if pattern.len() > max_length {
            return Err(senorita_error(
                "ResourceLimitExceeded",
                format!("regex pattern longer than max_regex_length ({max_length} bytes)"),
            ));
        }
        let mut builder = regex::RegexBuilder::new(pattern);
        builder.size_limit(REGEX_SIZE_LIMIT);
        for flag in flags.chars() {
            match flag {
                'i' => builder.case_insensitive(true),
                'm' => builder.multi_line(true),
                's' => builder.dot_matches_new_line(true),
                'x' => builder.ignore_whitespace(true),
                _ => {
                    return Err(senorita_error(
                        "ValidationError",
                        "unknown regex option; use i, m, s or x".to_string(),
                    ));
                }
            };
        }
        let inner = builder.build().map_err(|e| {
            // The pattern may be a user's input, and errors get logged, so
            // only say what is wrong with it. A syntax error quotes it first;
            // its last line is the reason.
            let reason = match &e {
                regex::Error::CompiledTooBig(_) => "pattern too complex".to_string(),
                other => other
                    .to_string()
                    .rsplit_once("\nerror: ")
                    .map_or_else(|| "syntax error".to_string(), |(_, why)| why.to_string()),
            };
            senorita_error(
                "ValidationError",
                format!(
                    "invalid or unsupported regex: {reason}. Senorita matches in linear time, \
                     so backreferences and look-around are not supported"
                ),
            )
        })?;
        Ok(Self {
            inner: Arc::new(inner),
            pattern: pattern.to_owned(),
            flags: flags.to_owned(),
        })
    }

    /// True if the pattern matches anywhere in `text`.
    fn is_match(&self, text: &str) -> bool {
        self.inner.is_match(text)
    }

    #[getter]
    fn pattern(&self) -> &str {
        &self.pattern
    }

    #[getter]
    fn flags(&self) -> &str {
        &self.flags
    }

    fn __repr__(&self) -> String {
        "Regex(...)".to_string() // the pattern may be a user's input
    }
}
