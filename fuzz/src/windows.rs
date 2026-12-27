//! What libFuzzer needs on Windows, and what nobody else gives it when no
//! sanitizer's runtime is linked (M7 design, step 6, "What the first builds
//! showed"): the ends of the coverage sections, and failures that it can see.

// The C runtime, Windows and the allocator are called directly, below.
#![allow(unsafe_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::backtrace::Backtrace;

// The compiler puts the coverage counters of each function into `.SCOV$CM`
// and the table of their addresses into `.SCOVP$M`. Each object then hands
// libFuzzer everything between two symbols that a sanitizer's runtime defines
// (compiler-rt, sanitizer_coverage_win_sections.cpp); without one, the linker
// finds them here. It orders the pieces of a section by what follows the `$`,
// so `A` comes before the compiler's `M`, and `Z` after it. The first symbol
// of a section stands 8 bytes before its contents, and the end of the
// counters is a single byte, so that no padding counts as counters.
//
// In assembly: the instrumentation renames its references to a symbol that
// the module it instruments defines itself.
std::arch::global_asm!(
    ".section .SCOV$CA,\"dw\"",
    ".globl __start___sancov_cntrs",
    ".balign 8",
    "__start___sancov_cntrs:",
    ".quad 0",
    ".section .SCOV$CZ,\"dw\"",
    ".globl __stop___sancov_cntrs",
    "__stop___sancov_cntrs:",
    ".byte 0",
    ".section .SCOVP$A,\"dr\"",
    ".globl __start___sancov_pcs",
    ".balign 8",
    "__start___sancov_pcs:",
    ".quad 0",
    ".section .SCOVP$Z,\"dr\"",
    ".globl __stop___sancov_pcs",
    ".balign 8",
    "__stop___sancov_pcs:",
    ".quad 0",
    ".text",
);

unsafe extern "C" {
    /// The C runtime's abort: it raises `SIGABRT`, which libFuzzer handles.
    fn abort() -> !;
}

unsafe extern "system" {
    fn SetThreadStackGuarantee(size: *mut u32) -> i32;
}

/// How much stack the handler of a stack overflow keeps, for writing the input.
const HANDLER_STACK: u32 = 64 * 1024;

/// Every target calls this once, before its first input.
///
/// A finding is worth nothing without its input, and libFuzzer writes the
/// input only for a failure that it sees. libfuzzer-sys ends a panic with
/// `std::process::abort`, which on Windows ends the process at once, past
/// every handler. Here a panic says where it is and ends with the C runtime's
/// `abort` instead, before anything unwinds.
pub fn init() {
    std::panic::set_hook(Box::new(|info| {
        eprintln!("{info}\n{}", Backtrace::force_capture());
        // SAFETY: `abort` takes nothing, and does not return.
        unsafe { abort() }
    }));
    let mut size = HANDLER_STACK;
    // SAFETY: the pointer is to a u32 that lives through the call.
    let kept = unsafe { SetThreadStackGuarantee(&mut size) };
    assert!(kept != 0, "no stack kept for the handler of an overflow");
}

/// The most memory that one allocation may ask for. No input of a target
/// needs this much, so a length that a file gives was believed.
const MAX_ALLOCATION: usize = 256 * 1024 * 1024;

/// The system's allocator, with [`MAX_ALLOCATION`]. An allocation that fails
/// ends the process as `std::process::abort` does, so libFuzzer never sees it;
/// one that is too large is a panic here ([`init`]).
struct Limited;

#[global_allocator]
static ALLOCATOR: Limited = Limited;

fn check(size: usize) {
    assert!(size <= MAX_ALLOCATION, "one allocation of {size} bytes");
}

// SAFETY: the system's allocator does everything. `check` does not unwind: a
// panic ends the process.
unsafe impl GlobalAlloc for Limited {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        check(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        check(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        check(size);
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}
