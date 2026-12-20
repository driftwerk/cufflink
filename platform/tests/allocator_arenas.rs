#![cfg(all(target_os = "linux", target_env = "gnu"))]

use cufflink_platform::wasm_runtime::budget;
use std::ffi::CStr;
use std::sync::{Arc, Barrier};

const THREADS: usize = 32;

fn arenas() -> usize {
    let mut buffer: *mut libc::c_char = std::ptr::null_mut();
    let mut size: libc::size_t = 0;
    // SAFETY: open_memstream writes the buffer and size it is given, which outlive the stream;
    // the buffer is read once fclose has flushed it, then freed as open_memstream requires.
    unsafe {
        let stream = libc::open_memstream(&mut buffer, &mut size);
        assert!(!stream.is_null(), "open_memstream");
        assert_eq!(libc::malloc_info(0, stream), 0, "malloc_info");
        assert_eq!(libc::fclose(stream), 0, "fclose");
        let report = CStr::from_ptr(buffer).to_string_lossy().into_owned();
        libc::free(buffer.cast());
        report.matches("<heap nr=").count()
    }
}

#[test]
fn threads_that_allocate_at_once_share_two_arenas() {
    assert!(
        std::env::var_os("MALLOC_ARENA_MAX").is_none()
            && !std::env::var("GLIBC_TUNABLES")
                .is_ok_and(|tunables| tunables.contains("glibc.malloc.arena_max")),
        "run without MALLOC_ARENA_MAX or an arena_max tunable, which glibc reads at exec"
    );
    let before = arenas();
    let runtime = budget::runtime().expect("runtime");
    let barrier = Arc::new(Barrier::new(THREADS));
    let sizes = runtime.block_on(async {
        futures_util::future::join_all((0..THREADS).map(|_| {
            let barrier = Arc::clone(&barrier);
            tokio::task::spawn_blocking(move || {
                barrier.wait();
                std::hint::black_box(vec![1u8; 4096]).len()
            })
        }))
        .await
    });
    assert!(sizes
        .into_iter()
        .all(|size| size.is_ok_and(|size| size == 4096)));
    let arenas = arenas();
    assert!(arenas <= before.max(2), "{arenas} arenas, {before} before");
}
