mod borrowed;
mod fused;
mod slots;
mod stream;
mod traits;

pub(crate) use self::fused::{
    ExecOptions, exec_setters, fused_collect_range_scoped, fused_collect_scoped,
    fused_fold_range_scoped, fused_fold_scoped, fused_for_each_range_scoped, fused_for_each_scoped,
    fused_reduce_range_scoped, fused_reduce_scoped, fused_try_collect_scoped,
    fused_try_fold_scoped, fused_try_reduce_scoped,
};
// Lifecycle helpers shared with the graph engine (same panic-slot policy
// and channel-capacity floor as the stream engine — one implementation so
// the two cannot drift). The parking-lease admission lives in
// `builder::admission`; `cancel_active` in `handoff::worker`.
pub(crate) use self::stream::{
    PanicSlot, floored_channel_capacity, record_panic, resume_stored_panic,
};
// Reducer wrappers for the scoped aggregation terminals (see builder/mod.rs).
pub(crate) use self::traits::{CountReducer, OptionReducer, SumReducer};
pub use self::{
    borrowed::{PipeRef, TryPipeRef, pipe_ref},
    fused::{Pipe, RangePipe, TryPipe, pipe, pipe_range},
    stream::{
        AsyncStageOptions, FenceOptions, Grouped, Ordered, StreamPipe, StreamStart,
        SyncStageOptions, Unordered, stream,
    },
    traits::{
        Filter, FusedStage, FusedTryStage, Identity, InfallibleChain, MapErr, StageMarker, SyncMap,
        TryMap,
    },
};
