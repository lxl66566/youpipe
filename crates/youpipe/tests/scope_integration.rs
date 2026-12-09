use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[test]
fn test_scope_basic() {
    let multiplier = 3i32;
    let result = youpipe::scope(|s| {
        s.pipe([1, 2, 3, 4, 5])
            .map(|x: i32| x * multiplier)
            .collect()
    });
    assert_eq!(result, vec![3, 6, 9, 12, 15]);
}

#[test]
fn test_scope_par_via_collect() {
    // The new ScopedPipe uses the recursive work-stealing core, so
    // large inputs parallelise automatically without an explicit `par_map`.
    let offset = 100i32;
    let result = youpipe::scope(|s| s.pipe(0..50i32).map(|x: i32| x + offset).collect());
    let expected: Vec<i32> = (100..150).collect();
    assert_eq!(result, expected);
}

#[test]
fn test_scope_chained_map() {
    let a = 10i32;
    let b = 5i32;
    let result = youpipe::scope(|s| {
        s.pipe(0..10i32)
            .map(|x: i32| x * a)
            .map(|x: i32| x + b)
            .collect()
    });
    let expected: Vec<i32> = (0..10).map(|x| x * 10 + 5).collect();
    assert_eq!(result, expected);
}

#[test]
fn test_scope_empty() {
    let result = youpipe::scope(|s| s.pipe(Vec::<i32>::new()).map(|x: i32| x * 2).collect());
    assert_eq!(result, [] as [i32; 0]);
}

#[test]
fn test_scope_mutate_external() {
    let data: Vec<i32> = vec![10, 20, 30];
    let doubled: Vec<i32> =
        youpipe::scope(|s| s.pipe(0..3usize).map(|i: usize| data[i] * 2).collect());
    assert_eq!(doubled, vec![20, 40, 60]);
}

#[test]
fn test_scope_large() {
    let factor = 2u64;
    let result = youpipe::scope(|s| s.pipe(0..1000u64).map(|x: u64| x * factor).collect());
    let mut r = result;
    r.sort_unstable();
    assert_eq!(r.len(), 1000);
    assert_eq!(r[0], 0);
    assert_eq!(r[999], 1998);
}

/// The headline scope feature: borrow a *non-Copy, non-`'static`* value from
/// outside the scope and use it inside the parallel closures. The previous
/// `T: 'static` bound made this impossible.
#[test]
fn test_scope_truly_non_static_borrow() {
    let cached: Vec<String> = (0..5).map(|i| format!("val{i}^2={}", i * i)).collect();
    let expected: Vec<usize> = cached.iter().map(String::len).collect();
    let result: Vec<usize> = youpipe::scope(|s| {
        s.pipe(0..cached.len())
            .map(|i: usize| cached[i].len())
            .collect()
    });
    assert_eq!(result, expected);
}

/// Multiple pipelines in the same `scope` sharing a stack-local lookup table —
/// the practical pattern `scope` unlocks. Without scope you'd need to `Arc`
/// the table or `clone()` it per pipeline.
#[test]
fn test_scope_shared_lookup_across_pipelines() {
    let table: Vec<u64> = (0..1000u64)
        .map(|i| i.wrapping_mul(2_654_435_761))
        .collect();
    let (hits, sum) = youpipe::scope(|s| {
        let hits: usize = s
            .pipe(0..table.len())
            .map(|i: usize| usize::from(table[i].is_multiple_of(2)))
            .collect()
            .into_iter()
            .sum();
        let sum: u64 = s
            .pipe(0..table.len())
            .map(|i: usize| table[i])
            .collect()
            .into_iter()
            .sum();
        (hits, sum)
    });
    let expected_sum: u64 = (0..1000u64).map(|i| i.wrapping_mul(2_654_435_761)).sum();
    let expected_hits: usize = (0..1000u64)
        .map(|i| i.wrapping_mul(2_654_435_761))
        .filter(|v| v % 2 == 0)
        .count();
    assert_eq!(hits, expected_hits);
    assert_eq!(sum, expected_sum);
}

// ── ScopedPipe::for_each — side-effect terminal without an output buffer ──

#[test]
fn test_scope_for_each_borrows_local() {
    // The headline pattern: for_each borrows stack-local state for its side
    // effect, with no output Vec allocated.
    let table: Vec<i32> = (0..50).collect();
    let sum = Arc::new(std::sync::atomic::AtomicI32::new(0));
    let s = sum.clone();
    youpipe::scope(|scope| {
        scope.pipe(0..table.len()).for_each(move |i: usize| {
            s.fetch_add(table[i], Ordering::Relaxed);
        });
    });
    assert_eq!(sum.load(Ordering::Relaxed), (0..50).sum::<i32>());
}

#[test]
fn test_scope_for_each_chained() {
    let factor = 3i32;
    let offset = 100i32;
    let collected = Arc::new(std::sync::Mutex::new(Vec::new()));
    let c = collected.clone();
    youpipe::scope(|scope| {
        scope
            .pipe(0..20i32)
            .map(|x: i32| x * factor)
            .map(|x: i32| x + offset)
            .for_each(move |x: i32| c.lock().unwrap().push(x));
    });
    let mut got = Arc::try_unwrap(collected).unwrap().into_inner().unwrap();
    got.sort_unstable();
    assert_eq!(got, (0..20).map(|x| x * 3 + 100).collect::<Vec<_>>());
}

#[test]
fn test_scope_for_each_filter() {
    let counter = Arc::new(AtomicUsize::new(0));
    let c = counter.clone();
    youpipe::scope(|scope| {
        scope
            .pipe(0..1000i32)
            .filter(|x: &i32| x % 5 == 0)
            .for_each(move |_| {
                c.fetch_add(1, Ordering::Relaxed);
            });
    });
    assert_eq!(
        counter.load(Ordering::Relaxed),
        (0..1000).filter(|x| x % 5 == 0).count()
    );
}

#[test]
fn test_scope_for_each_empty() {
    let called = AtomicBool::new(false);
    youpipe::scope(|scope| {
        scope
            .pipe(Vec::<i32>::new())
            .for_each(|_: i32| called.store(true, Ordering::Relaxed));
    });
    assert!(!called.load(Ordering::Relaxed));
}

#[test]
#[cfg_attr(miri, ignore)] // 80k items too slow under miri; the parallel
// for_each path is miri-validated by smaller tests.
fn test_scope_for_each_parallel_large() {
    // Large enough to force the parallel par_for_each path.
    let n: usize = 80_000;
    let counter = Arc::new(AtomicUsize::new(0));
    let c = counter.clone();
    youpipe::scope(|scope| {
        scope.pipe(0..n).for_each(move |_: usize| {
            c.fetch_add(1, Ordering::Relaxed);
        });
    });
    assert_eq!(counter.load(Ordering::Relaxed), n);
}

// ── ScopedPipe::pipe(&[T]) — borrow a slice without cloning T ──
// `s.pipe(&slice)` yields `ScopedPipe<_, &T, &T>` via `&[T]: IntoIterator`,
// the youpipe counterpart of rayon's `slice.par_iter()`.

#[test]
fn test_scope_pipe_borrows_slice() {
    // The rayon-par_iter counterpart: iterate a borrowed slice, no clone of T.
    let files: Vec<String> = (0..50).map(|i| format!("row-{i}")).collect();
    let total_len = Arc::new(AtomicUsize::new(0));
    let t = total_len.clone();
    youpipe::scope(|scope| {
        scope.pipe(&files).for_each(move |s: &String| {
            t.fetch_add(s.len(), Ordering::Relaxed);
        });
    });
    assert_eq!(
        total_len.load(Ordering::Relaxed),
        files.iter().map(String::len).sum::<usize>()
    );
}

#[test]
fn test_scope_pipe_borrow_chained_map_filter() {
    let data: Vec<i32> = (0..100).collect();
    let collected = Arc::new(std::sync::Mutex::new(Vec::new()));
    let c = collected.clone();
    youpipe::scope(|scope| {
        scope
            .pipe(&data)
            .filter(|x: &&i32| **x % 3 == 0)
            .map(|x: &i32| *x * 10)
            .for_each(move |x: i32| c.lock().unwrap().push(x));
    });
    let mut got = Arc::try_unwrap(collected).unwrap().into_inner().unwrap();
    got.sort_unstable();
    assert_eq!(
        got,
        (0..100)
            .filter(|x| x % 3 == 0)
            .map(|x| x * 10)
            .collect::<Vec<_>>()
    );
}

#[test]
#[cfg_attr(miri, ignore)] // 100k items too slow under miri; borrow path is
// identical to the owned for_each path (already
// miri-validated), only `T = &U`.
fn test_scope_pipe_borrow_parallel_large() {
    // Large slice → parallel par_for_each path with borrowed items.
    let data: Vec<u64> = (0..100_000).collect();
    let sum = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let s = sum.clone();
    youpipe::scope(|scope| {
        scope.pipe(&data).for_each(move |v: &u64| {
            s.fetch_add(*v, Ordering::Relaxed);
        });
    });
    assert_eq!(sum.load(Ordering::Relaxed), (0..100_000u64).sum::<u64>());
}

#[test]
fn test_scope_pipe_borrow_empty() {
    let data: Vec<i32> = vec![];
    let called = AtomicBool::new(false);
    youpipe::scope(|scope| {
        scope
            .pipe(&data)
            .for_each(|_: &i32| called.store(true, Ordering::Relaxed));
    });
    assert!(!called.load(Ordering::Relaxed));
}

#[test]
fn test_scope_pipe_borrow_no_clone_of_non_copy() {
    // Prove no clone happens: the borrowed refs point at the original slice
    // memory. We compare addresses (as `usize`, since raw pointers are
    // `!Send + !Sync` and cannot live inside a `Sync` closure). If the slice
    // were cloned, the observed addresses would not match the originals.
    let data: Vec<String> = (0..10).map(|i| format!("v{i}")).collect();
    let data_ptrs: Vec<usize> = data.iter().map(|s| s.as_ptr() as usize).collect();

    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let o = observed.clone();
    youpipe::scope(|scope| {
        scope.pipe(&data).for_each(move |s: &String| {
            o.lock().unwrap().push(s.as_ptr() as usize);
        });
    });

    let mut got = Arc::try_unwrap(observed).unwrap().into_inner().unwrap();
    got.sort_unstable();
    let mut want = data_ptrs.clone();
    want.sort_unstable();
    assert_eq!(got, want, "pipe(&slice) must borrow — addresses must match");
}

#[test]
#[cfg_attr(miri, ignore)] // 50k-item panic test too slow under miri; the
// owned for_each panic path is miri-validated by
// the smaller pipeline_integration equivalent.
fn test_scope_for_each_panic_propagates_parallel() {
    struct DropCounter {
        counter: Arc<AtomicUsize>,
        val: i32,
    }
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    let counter = Arc::new(AtomicUsize::new(0));
    let c = counter.clone();
    let items: Vec<DropCounter> = (0..50_000)
        .map(|i| DropCounter {
            counter: c.clone(),
            val: i,
        })
        .collect();
    let total = items.len();

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        youpipe::scope(|scope| {
            scope.pipe(items).for_each(|d: DropCounter| {
                assert!(d.val != 25_000, "scoped for_each boom");
            });
        });
    }));
    assert!(result.is_err());
    assert_eq!(
        counter.load(Ordering::Relaxed),
        total,
        "every scoped input item must be dropped exactly once on panic"
    );
}

// ── ScopedTryPipe (fallible chains that borrow 'env data) ──

#[test]
fn test_scoped_try_map_ok() {
    let factor = 3i32;
    let r: Result<Vec<i32>, &str> = youpipe::scope(|s| {
        s.pipe(0..1_000)
            .try_map(|x: i32| Ok(x * factor)) // borrows `factor`
            .try_collect()
    });
    assert_eq!(r.unwrap(), (0..1_000).map(|x| x * 3).collect::<Vec<_>>());
}

#[test]
fn test_scoped_try_map_err_short_circuits() {
    let limit = 500i32;
    let r: Result<Vec<i32>, String> = youpipe::scope(|s| {
        s.pipe(0..1_000)
            .try_map(|x: i32| {
                if x > limit {
                    Err(format!("{x} over {limit}")) // borrows `limit`
                } else {
                    Ok(x)
                }
            })
            .try_collect()
    });
    // Parallel short-circuit: WHICH failing item wins is racy, only that the
    // error is one of the over-limit items (and not a success).
    let err = r.unwrap_err();
    let n: i32 = err
        .split_once(" over ")
        .and_then(|(n, _)| n.parse().ok())
        .expect("error carries the failing item");
    assert!((501..1_000).contains(&n), "unexpected error: {err}");
}

#[test]
fn test_scoped_try_chain_map_filter_map_err() {
    let table: Vec<i32> = (0..500).collect();
    let r: Result<Vec<i32>, &str> = youpipe::scope(|s| {
        s.pipe(0..table.len())
            .map(|i: usize| table[i] * 2) // borrows `table`
            .filter(|x: &i32| *x % 3 == 0)
            .try_map(|x: i32| {
                if x < 0 {
                    Err("neg")
                } else {
                    Ok(x + 1)
                }
            })
            .map_err(|e| e)
            .try_collect()
    });
    let expected: Vec<i32> = (0..500)
        .map(|x| x * 2)
        .filter(|x| x % 3 == 0)
        .map(|x| x + 1)
        .collect();
    assert_eq!(r.unwrap(), expected);
}

#[test]
fn test_scoped_try_map_borrowed_slice_input() {
    // The full headline combo: zero-clone slice input + fallible chain that
    // borrows scope-local data — impossible before ScopedTryPipe.
    let files: Vec<String> = (0..200).map(|i| format!("f{i}")).collect();
    let prefix = "f1";
    let r: Result<Vec<usize>, &str> = youpipe::scope(|s| {
        s.pipe(&files)
            .try_map(|f: &String| {
                if f.starts_with(prefix) && f.len() > 2 {
                    Err("colliding prefix")
                } else {
                    Ok(f.len())
                }
            })
            .try_collect()
    });
    // "f1" itself has len 2 (not > 2), "f10".."f199" collide.
    assert_eq!(r.unwrap_err(), "colliding prefix");
}

#[test]
fn test_scoped_try_empty_input() {
    let r: Result<Vec<i32>, &str> = youpipe::scope(|s| {
        s.pipe(Vec::<i32>::new())
            .try_map(|x| Ok(x * 2))
            .try_collect()
    });
    assert_eq!(r.unwrap(), Vec::<i32>::new());
}

#[test]
fn test_scoped_try_with_workload_custom() {
    let offset = 7i32;
    let r: Result<Vec<i32>, &str> = youpipe::scope(|s| {
        s.pipe(0..2_000)
            .with_workload(youpipe::Workload::Custom(
                std::num::NonZeroUsize::new(16).unwrap(),
            ))
            .try_map(|x: i32| Ok(x + offset))
            .try_collect()
    });
    assert_eq!(r.unwrap(), (0..2_000).map(|x| x + 7).collect::<Vec<_>>());
}

/// Scoped reduce/fold: borrow a stack-local table inside the fold closures —
/// the `scope` headline applied to the aggregation terminals.
#[test]
fn test_scope_reduce_and_fold_borrow() {
    use youpipe::scope;
    let table: Vec<u64> = (0..1000u64).map(|i| i.wrapping_mul(7)).collect();
    let sum = scope(|s| {
        s.pipe(0..table.len())
            .map(|i: usize| table[i])
            .reduce(u64::wrapping_add)
    });
    assert_eq!(
        sum,
        Some(table.iter().copied().fold(0u64, u64::wrapping_add))
    );

    let digit_sum = scope(|s| {
        s.pipe(0..table.len())
            .map(|i: usize| table[i] % 10)
            .fold(0u64, |a, x| a + x, |a, b| a + b)
    });
    assert_eq!(digit_sum, table.iter().map(|x| x % 10).sum::<u64>());

    // Scoped fallible variants.
    let r = scope(|s| {
        s.pipe(0..100u64)
            .try_map(|x| -> Result<u64, &str> { Ok(x + 1) })
            .try_reduce(|a, b| a + b)
    });
    assert_eq!(r, Ok(Some((1..=100u64).sum())));
    let r = scope(|s| {
        s.pipe(0..100u64)
            .try_map(|x| -> Result<u64, &str> { Ok(x + 1) })
            .try_fold(0u64, |a, x| a + x % 10, |a, b| a + b)
    });
    assert_eq!(r, Ok((1..=100u64).map(|x| x % 10).sum::<u64>()));
}

// ── `pipe_ref` write-then-compact filter collect ──
//
// `FilterCollectMode::Wtc` is the by-ref default at or above 100K items
// (`FILTER_COLLECT_AUTO_WTC_MIN_N`): one stage pass writes survivors
// leaf-contiguously into an n-slot buffer, then `wtc_compact` moves every
// segment down. Unlike the merge tree, the survivors live in one shared
// buffer, so a panic must be dropped exactly once by the driver's meta walk.
// The owned twin's accounting test is `tests/range_filter_wtc_panic.rs`; the
// borrowed tree has its own driver (`halt_unwinding` + `WtcLeafMeta` walk).

/// Both compaction regimes — the driver-sequential in-place sweep and the
/// parallel wave into a separate survivor-sized buffer
/// (`WTC_PARALLEL_COMPACT_MIN_BYTES` = 256 KiB) — must reproduce the
/// sequential chain and leave the borrowed input untouched.
#[test]
fn test_pipe_ref_filter_wtc_output_matches() {
    let data: Vec<usize> = (0..900usize).map(|i| i.wrapping_mul(7)).collect();
    let keep = |i: &&usize| !(**i).is_multiple_of(3);

    // 0.46 KiB of input slots / 7 KB of survivors: below the parallel gate,
    // the in-place sequential sweep runs.
    let narrow: Vec<usize> = youpipe::pipe_ref(&data)
        .with_filter_collect(youpipe::FilterCollectMode::Wtc)
        .filter(keep)
        .map(|x: &usize| *x)
        .collect();
    let want: Vec<usize> = data.iter().filter(|i| **i % 3 != 0).copied().collect();
    assert_eq!(narrow, want);

    // 512-byte payload × ~600 survivors = ~300 KB: the parallel copy wave
    // runs into a separate exactly-sized destination buffer.
    let wide: Vec<[u64; 64]> = youpipe::pipe_ref(&data)
        .with_filter_collect(youpipe::FilterCollectMode::Wtc)
        .filter(keep)
        .map(|x: &usize| [*x as u64; 64])
        .collect();
    let want: Vec<[u64; 64]> = data
        .iter()
        .filter(|i| **i % 3 != 0)
        .map(|&x| [x as u64; 64])
        .collect();
    assert_eq!(wide, want);

    assert_eq!(
        data,
        (0..900usize).map(|i| i.wrapping_mul(7)).collect::<Vec<_>>()
    );
}

/// Panic drop accounting: every survivor the stage pass wrote must drop
/// exactly once when a later leaf panics — the driver's meta walk drops the
/// completed leaves' segments, the panicking leaf's own guard drops its
/// written prefix.
#[test]
fn test_pipe_ref_filter_wtc_panic_drop_accounting() {
    struct DropCounter {
        drops: Arc<AtomicUsize>,
    }
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    let n: usize = if cfg!(miri) {
        500
    } else {
        20_000
    };
    let data: Vec<usize> = (0..n).collect();

    for panic_call in [0, n / 5, n / 2] {
        let drops = Arc::new(AtomicUsize::new(0));
        let constructed = Arc::new(AtomicUsize::new(0));
        let (d, c) = (drops.clone(), constructed.clone());
        let nc = Arc::new(AtomicUsize::new(0));

        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let pipeline =
                || youpipe::pipe_ref(&data).filter(|i: &&usize| !(**i).is_multiple_of(3));
            // miri: one available CPU would take the serial fallback and
            // never run the wtc tree.
            #[cfg(miri)]
            let pipeline = || pipeline().with_compute_workers(2);
            let out: Vec<DropCounter> = pipeline()
                .with_filter_collect(youpipe::FilterCollectMode::Wtc)
                .map(move |_: &usize| {
                    let nth = nc.fetch_add(1, Ordering::Relaxed);
                    assert!(nth != panic_call, "boom");
                    c.fetch_add(1, Ordering::Relaxed);
                    DropCounter { drops: d.clone() }
                })
                .collect();
            // Unreachable when the panic fired; otherwise `out`'s drop keeps
            // the accounting below valid.
            drop(out);
        }));
        assert!(
            r.is_err(),
            "a construction index below the survivor count is always reached"
        );
        assert_eq!(
            drops.load(Ordering::Relaxed),
            constructed.load(Ordering::Relaxed),
            "every constructed output must be dropped exactly once (no leak, no double drop) \
             [panic at call {panic_call}]"
        );
    }
    assert_eq!(data, (0..n).collect::<Vec<_>>(), "borrowed input untouched");
}
