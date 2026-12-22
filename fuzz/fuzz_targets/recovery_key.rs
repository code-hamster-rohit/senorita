//! Target 7 of the M7 design, step 6: see `senorita_fuzz::engine::recovery_key`.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(init: senorita_fuzz::init(), |data: &[u8]| senorita_fuzz::engine::recovery_key(data));
