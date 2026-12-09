# Borrowing data

youpipe closures can borrow stack-local data concurrently — no `Arc`, no clones — through `pipe_ref` for slices or `scope` for everything else.

## Which one to use

| Situation | Tool |
| --- | --- |
| Input is a slice (`&[T]`), closures read items as `&T` | `pipe_ref(&slice)` |
| Closures capture other stack-local data (lookup table, config) | `pipe_ref` if the input is a slice, otherwise `scope` |
| Input is a range and closures capture non-`'static` data | `scope(\|s\| s.pipe_range(range)...)` |
| Input is a non-range iterator and closures capture non-`'static` data | `scope(\|s\| s.pipe(items)...)` |

## `pipe_ref`: borrowed slices without `scope`

`pipe_ref(&slice)` brands every closure with the input's lifetime, so
closures may also capture surrounding stack locals — the terminal blocks
until all workers finish, which is what makes the borrow sound:

```rust
use youpipe::pipe_ref;

let rows: Vec<String> = (0..100).map(|i| format!("row-{i}")).collect();
let prefix = "row-"; // borrowed by every worker — no clone, no Arc
let suffixes: Vec<Option<usize>> = pipe_ref(&rows)
    .map(|s: &String| s.strip_prefix(prefix).map(str::len))
    .collect();
```

## `scope`: non-`'static` closures on any input

`scope(|s| ...)` opens a context whose builders accept closures borrowing the
enclosing frame — use it when the input is *not* a slice (ranges, iterators)
or you prefer the explicit scope:

```rust
use youpipe::scope;

// `table` and `factor` live on this stack frame; every worker borrows them.
let table: Vec<String> = (0..100).map(|i| format!("row-{i}")).collect();
let factor = 7;
let r: Vec<usize> = scope(|s| {
    s.pipe_range(0..table.len())
        .map(|i: usize| table[i].len() * factor)
        .collect()
});
```

`s.pipe(items)` remains the entry for any other iterator (it materializes the
items into a `Vec` first).

Passing `&table` (any `&[T]`) to `s.pipe` makes items flow as `&T`: the input
allocation is one `Vec<&T>` of pointers, never a clone of `T`. Either form of
`s.pipe` fills its input buffer on the calling thread before the parallel
phase — the materialization the owned engine removes for index ranges.

## `pipe_range`: generated indices without an input buffer

`s.pipe_range(range)` is the scoped twin of the owned `pipe_range`:
the item at index `i` is `range.start + i`, generated inside the parallel
leaves, so no input `Vec` is allocated or serially filled. Use it whenever the
input is an index range and the closures need to borrow the enclosing frame:

```rust
use youpipe::scope;

// `table` and `factor` live on this stack frame; every worker borrows them.
let table: Vec<u64> = (0..100u64).map(|i| i * 3).collect();
let factor = 2u64;
let r: Vec<u64> = scope(|s| {
    s.pipe_range(0..table.len())
        .map(|i: usize| table[i] * factor)
        .collect()
});
assert_eq!(r.len(), 100);
```

Unlike the pointer `Vec` of `s.pipe(&slice)`, this pays no input allocation at
all (also no `T` clone); on 1M/4M items it removes 75–79 % of a
`s.pipe(0..n)` call (see [sync-fused](../dev/benchmarks/sync-fused.md) input
materialization). The full terminal set is available (`.collect`, `.for_each`,
`.reduce`/`.fold` and the `sum`/`count`/`min`/`max` conveniences);
`.try_map(...)` transitions into the fallible scoped builder and materializes
the indices, exactly like the owned `pipe_range`. There is no `pipe_ref`-shaped
variant: a range carries no input data to borrow, and `'env` already lets every
closure read surrounding stack locals.

## Fallible and side-effect variants

Both forms support the full terminal set: `.filter`, `.try_map(...).try_collect()`,
`.for_each`, `.collect`, `.reduce`/`.fold` (plus the `sum`/`count`/`min`/`max`
conveniences and `try_reduce`/`try_fold` on fallible chains), and the config
knobs from [tuning](../advanced/tuning.md) (`with_workload`,
`with_compute_pool`, `with_oversubscribe`).
