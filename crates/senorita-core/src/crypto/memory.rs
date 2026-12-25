//! Secrets in memory, and data that only this Windows account can decrypt.
//!
//! This is the only module of the crate with `unsafe` code: it calls Windows.
#![allow(unsafe_code)]

use std::alloc::{Layout, handle_alloc_error};
use std::io;
use std::mem::MaybeUninit;
use std::ops::{Deref, DerefMut};
use std::ptr::{self, NonNull};
use std::slice;

use windows_sys::Win32::Foundation::LocalFree;
use windows_sys::Win32::Security::Cryptography::{
    CRYPT_INTEGER_BLOB, CRYPTPROTECT_UI_FORBIDDEN, CryptProtectData, CryptUnprotectData,
};
use windows_sys::Win32::System::Memory::{
    MEM_COMMIT, MEM_RELEASE, MEM_RESERVE, PAGE_READWRITE, VirtualAlloc, VirtualFree, VirtualLock,
};
use zeroize::{Zeroize, Zeroizing};

/// A value in memory pages of its own. Windows keeps them out of the page
/// file if it can (a process may lock only so many), and they are wiped when
/// the value is dropped.
pub struct Guarded<T> {
    value: NonNull<T>,
}

impl<T> Guarded<T> {
    pub fn new(value: T) -> Self {
        let layout = Layout::new::<T>();
        assert!(layout.size() > 0 && layout.align() <= 4096);
        // SAFETY: the memory is new, writable, big enough for a `T`, and
        // aligned to a page, so `write` is valid. Nothing else refers to it.
        unsafe {
            let memory = VirtualAlloc(
                ptr::null(),
                layout.size(),
                MEM_COMMIT | MEM_RESERVE,
                PAGE_READWRITE,
            );
            let Some(value_at) = NonNull::new(memory.cast::<T>()) else {
                handle_alloc_error(layout);
            };
            // If this fails, the secret could reach the page file: no reason to stop.
            VirtualLock(memory, layout.size());
            value_at.as_ptr().write(value);
            Self { value: value_at }
        }
    }
}

impl<T> Deref for Guarded<T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: `new` wrote a valid `T` there, and it stays until `drop`.
        unsafe { self.value.as_ref() }
    }
}

impl<T> DerefMut for Guarded<T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: as in `deref`, and `&mut self` makes the access exclusive.
        unsafe { self.value.as_mut() }
    }
}

impl<T> Drop for Guarded<T> {
    fn drop(&mut self) {
        // SAFETY: the value is valid, and dropped once. After that its bytes
        // are plain memory of this allocation, which is then given back; the
        // pointer is not used again.
        unsafe {
            let start = self.value.as_ptr();
            ptr::drop_in_place(start);
            slice::from_raw_parts_mut(start.cast::<MaybeUninit<u8>>(), size_of::<T>()).zeroize();
            VirtualFree(start.cast(), 0, MEM_RELEASE);
        }
    }
}

// SAFETY: a `Guarded<T>` owns its `T`, like a `Box<T>`.
unsafe impl<T: Send> Send for Guarded<T> {}
// SAFETY: as above; `&Guarded<T>` only gives out `&T`.
unsafe impl<T: Sync> Sync for Guarded<T> {}

/// Encrypt `data` so that only the Windows account running this process, on
/// this machine, can decrypt it (DPAPI). `purpose` is needed again for that.
pub fn protect(data: &[u8], purpose: &[u8]) -> io::Result<Vec<u8>> {
    dpapi(data, purpose, false).map(|mut out| std::mem::take(&mut *out))
}

/// Undo [`protect`]. Fails for any other account or machine.
pub fn unprotect(data: &[u8], purpose: &[u8]) -> io::Result<Zeroizing<Vec<u8>>> {
    dpapi(data, purpose, true)
}

fn dpapi(data: &[u8], purpose: &[u8], decrypt: bool) -> io::Result<Zeroizing<Vec<u8>>> {
    let blob = |bytes: &[u8]| -> io::Result<CRYPT_INTEGER_BLOB> {
        Ok(CRYPT_INTEGER_BLOB {
            cbData: u32::try_from(bytes.len()).map_err(io::Error::other)?,
            pbData: bytes.as_ptr().cast_mut(), // only read
        })
    };
    let (input, entropy) = (blob(data)?, blob(purpose)?);
    let mut output = CRYPT_INTEGER_BLOB {
        cbData: 0,
        pbData: ptr::null_mut(),
    };
    // SAFETY: the blobs point to `data` and `purpose`, which outlive the call
    // and are not written to. The parameters left null are optional. On
    // success `output` describes memory that Windows allocated with
    // `LocalAlloc`: it is copied, wiped and freed here, once.
    unsafe {
        let done = if decrypt {
            CryptUnprotectData(
                &raw const input,
                ptr::null_mut(),
                &raw const entropy,
                ptr::null(),
                ptr::null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &raw mut output,
            )
        } else {
            CryptProtectData(
                &raw const input,
                ptr::null(),
                &raw const entropy,
                ptr::null(),
                ptr::null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &raw mut output,
            )
        };
        if done == 0 {
            return Err(io::Error::last_os_error());
        }
        if output.pbData.is_null() {
            return Ok(Zeroizing::new(Vec::new())); // nothing, of length 0
        }
        let bytes = slice::from_raw_parts_mut(output.pbData, output.cbData as usize);
        let copy = Zeroizing::new(bytes.to_vec());
        bytes.zeroize();
        LocalFree(output.pbData.cast());
        Ok(copy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guarded_values_are_used_like_any_other_and_dropped_once() {
        struct Counted<'a>(&'a std::cell::Cell<u32>, [u64; 1000]);
        impl Drop for Counted<'_> {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }
        let drops = std::cell::Cell::new(0);
        let mut value = Guarded::new(Counted(&drops, [7; 1000]));
        value.1[999] = 8;
        assert_eq!((value.1[0], value.1[999], drops.get()), (7, 8, 0));
        drop(value);
        assert_eq!(drops.get(), 1);
    }

    #[test]
    fn dpapi_round_trip() {
        let sealed = protect(b"a key", b"cluster 1").unwrap();
        assert!(!sealed.windows(5).any(|w| w == b"a key"));
        assert_eq!(
            unprotect(&sealed, b"cluster 1").unwrap().as_slice(),
            b"a key"
        );
        assert!(unprotect(&sealed, b"cluster 2").is_err());
        let mut changed = sealed;
        let last = changed.len() - 1;
        changed[last] ^= 1;
        assert!(unprotect(&changed, b"cluster 1").is_err());
        assert!(unprotect(b"", b"cluster 1").is_err());
    }
}
