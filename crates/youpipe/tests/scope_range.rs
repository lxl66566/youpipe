//! `s.pipe_range(range)` — the scoped generated-index entry. The generated
//! cores are the owned `pipe_range` ones (dispatch + leaves) under the scoped
//! `'env` bounds, so the results must equal the materialized `s.pipe(range)`
//! chain bit for bit, and closures must still borrow the enclosing frame.

use std::sync::{
    Arc,
    atomic::{AtomicI32, AtomicUsize, Ordering},
};

use youpipe::scope;

/// Stage/terminal equivalence against the materialized form on a non-zero
/// base range (the generator's `base` offset must ride through every core).
#[test]
fn test_scope_range_matches_materialized() {
    let factor = 3u64;
    let (gen_out, mat_out) = scope(|s| {
        let gen_out = s
            .pipe_range(37..10_037)
            .map(|i: usize| (i as u64) * factor)
            .filter(|x: &u64| x.is_multiple_of(5))
            .collect();
        let mat_out = s
            .pipe(37..10_037)
            .map(|i: usize| (i as u64) * factor)
            .filter(|x: &u64| x.is_multiple_of(5))
            .collect();
        (gen_out, mat_out)
    });
    assert_eq!(gen_out, mat_out);
    assert_eq!(
        gen_out.len(),
        (37..10_037).filter(|i| (i * 3) % 5 == 0).count()
    );
}

#[test]
fn test_scope_range_terminals_match_materialized() {
    let (gen_out, mat_out) = scope(|s| {
        let g = (
            s.pipe_range(0..5_000).map(|i: usize| i as u64).sum(),
            s.pipe_range(0..5_000)
                .map(|i: usize| i as u64)
                .reduce(u64::wrapping_add),
            s.pipe_range(0..5_000).map(|i: usize| i as u64).fold(
                0u64,
                |a, x| a + x % 7,
                |a, b| a + b,
            ),
            s.pipe_range(0..5_000)
                .filter(|x: &usize| x.is_multiple_of(2))
                .count(),
        );
        let m = (
            s.pipe(0..5_000).map(|i: usize| i as u64).sum(),
            s.pipe(0..5_000)
                .map(|i: usize| i as u64)
                .reduce(u64::wrapping_add),
            s.pipe(0..5_000)
                .map(|i: usize| i as u64)
                .fold(0u64, |a, x| a + x % 7, |a, b| a + b),
            s.pipe(0..5_000)
                .filter(|x: &usize| x.is_multiple_of(2))
                .count(),
        );
        (g, m)
    });
    assert_eq!(gen_out, mat_out);
}

/// The scope headline applied to the generated entry: closures borrow
/// stack-local data, and `for_each` observes exactly the post-filter items.
#[test]
fn test_scope_range_borrows_local() {
    let table: Vec<i32> = (0..200).map(|i| i * 11).collect();
    let offset = 1_000i32;
    let sum = Arc::new(AtomicI32::new(0));
    let hits = Arc::new(AtomicUsize::new(0));
    let (s, h) = (sum.clone(), hits.clone());
    scope(|scope| {
        scope
            .pipe_range(0..table.len())
            .map(|i: usize| table[i] + offset)
            .filter(|x: &i32| *x % 2 == 0)
            .for_each(move |x: i32| {
                s.fetch_add(x, Ordering::Relaxed);
                h.fetch_add(1, Ordering::Relaxed);
            });
    });
    let want: Vec<i32> = (0..200)
        .map(|i| i * 11 + 1_000)
        .filter(|x| x % 2 == 0)
        .collect();
    assert_eq!(sum.load(Ordering::Relaxed), want.iter().sum::<i32>());
    assert_eq!(hits.load(Ordering::Relaxed), want.len());
}

#[test]
fn test_scope_range_empty() {
    let called = AtomicUsize::new(0);
    let (collected, reduced, total, count) = scope(|s| {
        (
            s.pipe_range(5..5).map(|i: usize| i).collect(),
            s.pipe_range(5..5).map(|i: usize| i).reduce(|a, b| a + b),
            s.pipe_range(5..5).map(|i: usize| i as u64).sum(),
            s.pipe_range(5..5).map(|i: usize| i).count(),
        )
    });
    scope(|s| {
        s.pipe_range(5..5).for_each(|_: usize| {
            called.fetch_add(1, Ordering::Relaxed);
        });
    });
    assert_eq!(collected, Vec::<usize>::new());
    assert_eq!(reduced, None);
    assert_eq!(total, 0);
    assert_eq!(count, 0);
    assert_eq!(called.load(Ordering::Relaxed), 0);
}

/// The fallible transition materializes the indices (no generation core for
/// the fallible terminals) but keeps the `'env` borrow of the scope frame.
#[test]
fn test_scope_range_try_map_borrows_local() {
    let limit = 400usize;
    let mult = 2usize;
    let r: Result<Vec<usize>, &str> = scope(|s| {
        s.pipe_range(0..1_000)
            .try_map(|i: usize| {
                if i >= limit {
                    Err("out of range")
                } else {
                    Ok(i * mult)
                }
            })
            .try_collect()
    });
    assert_eq!(r.unwrap_err(), "out of range");

    let ok: Result<Vec<usize>, &str> = scope(|s| {
        s.pipe_range(10..20)
            .try_map(|i: usize| Ok(i * mult))
            .try_collect()
    });
    assert_eq!(ok.unwrap(), (10..20).map(|i| i * 2).collect::<Vec<_>>());
}

#[test]
fn test_scope_range_tuning_setters() {
    let offset = 5usize;
    let r: Vec<usize> = scope(|s| {
        s.pipe_range(0..2_000)
            .with_compute_workers(2)
            .with_workload(youpipe::Workload::Custom(
                std::num::NonZeroUsize::new(8).unwrap(),
            ))
            .map(|i: usize| i + offset)
            .collect()
    });
    assert_eq!(r, (0..2_000).map(|i| i + 5).collect::<Vec<_>>());
}
