//! Correctness + failure/panic drop accounting for the borrowed fallible
//! filter collect forced onto the write-then-compact core
//! (`FilterCollectMode::Wtc`): the by-ref try leaf writes survivors into the
//! n-slot buffer behind `WtcLeafGuard`, an `Err` leaf self-cleans and stores
//! no meta, and the driver's meta walk drops exactly the survivors of leaves
//! that completed. The infallible twin is
//! `scope_integration.rs::test_pipe_ref_filter_wtc_*`, the owned fallible twin
//! `range_filter_wtc_panic.rs`.

use std::{
    panic,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use youpipe::{FilterCollectMode, pipe_ref};

/// Both compaction regimes — the driver-sequential in-place sweep and the
/// parallel wave into a separate survivor-sized buffer
/// (`WTC_PARALLEL_COMPACT_MIN_BYTES` = 256 KiB) — must reproduce the
/// sequential chain. `Ctp` cannot re-run a fallible chain, so it degrades to
/// the merge tree and must agree too.
#[test]
fn test_pipe_ref_try_filter_wtc_output_matches() {
    let data: Vec<usize> = (0..900usize).map(|i| i.wrapping_mul(7)).collect();
    let keep = |x: &usize| !(*x).is_multiple_of(3);

    // 0.5 KiB of survivors: below the parallel gate, the in-place sweep runs.
    for mode in [
        FilterCollectMode::Wtc,
        FilterCollectMode::Merge,
        FilterCollectMode::Ctp,
    ] {
        let got: Result<Vec<usize>, &'static str> = pipe_ref(&data)
            .with_filter_collect(mode)
            .try_map(|&x: &usize| {
                if x % 11 == 0 {
                    Err("eleven")
                } else {
                    Ok(x)
                }
            })
            .filter(keep)
            .map(|x: usize| x)
            .try_collect();
        // Every mode short-circuits on the same first `Err`.
        assert_eq!(got.unwrap_err(), "eleven");

        let clean: Result<Vec<usize>, &'static str> = pipe_ref(&data)
            .with_filter_collect(mode)
            .try_map(|&x: &usize| Ok(x))
            .filter(keep)
            .map(|x: usize| x)
            .try_collect();
        let want: Vec<usize> = data.iter().filter(|x| keep(x)).copied().collect();
        assert_eq!(clean, Ok(want));
    }

    // ~300 KiB of survivor payload: the parallel copy wave runs into a
    // separate exactly-sized destination buffer.
    let wide: Result<Vec<[u64; 64]>, &'static str> = pipe_ref(&data)
        .with_filter_collect(FilterCollectMode::Wtc)
        .try_map(|&x: &usize| Ok(x))
        .filter(keep)
        .map(|x: usize| [x as u64; 64])
        .try_collect();
    let want_wide: Vec<[u64; 64]> = data
        .iter()
        .filter(|x| keep(x))
        .map(|&x| [x as u64; 64])
        .collect();
    assert_eq!(wide, Ok(want_wide));

    assert_eq!(
        data,
        (0..900usize).map(|i| i.wrapping_mul(7)).collect::<Vec<_>>(),
        "borrowed input untouched"
    );
}

struct DropCounter {
    drops: Arc<AtomicUsize>,
}

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::Relaxed);
    }
}

/// Drive one `Wtc` fallible collect that fails or panics at construction call
/// index `fail_at`; every constructed output must drop exactly once.
fn assert_accounting(fail_at: usize, panics: bool) -> usize {
    let n: usize = if cfg!(miri) {
        500
    } else {
        20_000
    };
    let data: Vec<usize> = (0..n).collect();
    let drops = Arc::new(AtomicUsize::new(0));
    let constructed = Arc::new(AtomicUsize::new(0));
    let (d, c) = (drops.clone(), constructed.clone());
    let calls = Arc::new(AtomicUsize::new(0));

    let r = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        // miri reports one available CPU, which would take the serial fallback
        // and never run the wtc tree.
        let pipeline = || pipe_ref(&data).with_compute_workers(2);
        let out: Result<Vec<DropCounter>, &'static str> = pipeline()
            .with_filter_collect(FilterCollectMode::Wtc)
            .filter(|x: &&usize| !(**x).is_multiple_of(3))
            .try_map(|_: &usize| {
                if calls.fetch_add(1, Ordering::Relaxed) == fail_at {
                    assert!(!panics, "boom");
                    return Err("failed");
                }
                c.fetch_add(1, Ordering::Relaxed);
                Ok(DropCounter { drops: d.clone() })
            })
            .try_collect();
        // Unreachable on the panic path; otherwise `out`'s drop keeps the
        // accounting below valid.
        if let Ok(v) = out {
            drop(v);
        }
    }));

    assert_eq!(r.is_err(), panics, "only the panic path unwinds");
    assert_eq!(
        drops.load(Ordering::Relaxed),
        constructed.load(Ordering::Relaxed),
        "every constructed output must be dropped exactly once (no leak, no double drop) [{} at \
         call {fail_at}]",
        if panics {
            "panic"
        } else {
            "error"
        }
    );
    assert_eq!(data, (0..n).collect::<Vec<_>>(), "borrowed input untouched");
    constructed.load(Ordering::Relaxed)
}

/// `Err` short-circuit: the failing leaf self-cleans through its guard, the
/// walk drops the completed leaves' survivors.
#[test]
fn test_pipe_ref_try_filter_wtc_err_drop_accounting() {
    // Keys on the call index, so scale with the per-test item count (miri
    // runs the small one).
    for fail_at in [0, 1, 250] {
        assert_accounting(fail_at, false);
    }
}

/// Panic: the panicking leaf unwinds through the same guard, the walk drops
/// the completed leaves' survivors.
#[test]
fn test_pipe_ref_try_filter_wtc_panic_drop_accounting() {
    for fail_at in [0, 1, 250] {
        assert_accounting(fail_at, true);
    }
}
