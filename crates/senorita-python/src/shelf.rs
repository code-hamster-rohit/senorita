//! What a Python object works with, for one call at a time.

use std::ops::{Deref, DerefMut};
use std::sync::{Mutex, PoisonError};

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;

/// Who works with it takes it out, so that nobody ever waits for the lock: a second call,
/// from another thread or from code that the first one runs, gets an error.
pub(crate) struct Shelf<T>(Mutex<Option<Box<T>>>);

/// What was on the shelf, and goes back there in the end.
pub(crate) struct Lent<'a, T> {
    shelf: &'a Shelf<T>,
    /// It is there until the end.
    item: Option<Box<T>>,
}

impl<T> Shelf<T> {
    pub(crate) fn new(item: T) -> Self {
        Self(Mutex::new(Some(Box::new(item))))
    }

    pub(crate) fn lend(&self) -> PyResult<Lent<'_, T>> {
        let item = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        if item.is_none() {
            return Err(PyRuntimeError::new_err("it is in use"));
        }
        Ok(Lent { shelf: self, item })
    }
}

impl<T> Deref for Lent<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.item.as_ref().expect("it is there until the end")
    }
}

impl<T> DerefMut for Lent<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.item.as_mut().expect("it is there until the end")
    }
}

impl<T> Drop for Lent<'_, T> {
    fn drop(&mut self) {
        let mut shelf = self.shelf.0.lock().unwrap_or_else(PoisonError::into_inner);
        *shelf = self.item.take();
    }
}
