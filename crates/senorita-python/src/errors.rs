//! The exceptions of `senorita.errors`, for the code of the extension.

use pyo3::prelude::*;

/// Build a `senorita.errors.<class>(message)` exception.
pub(crate) fn senorita_error(class: &str, message: String) -> PyErr {
    Python::attach(|py| {
        match py
            .import("senorita.errors")
            .and_then(|m| m.getattr(class))
            .and_then(|cls| cls.call1((message,)))
        {
            Ok(exc) => PyErr::from_value(exc),
            Err(e) => e,
        }
    })
}
