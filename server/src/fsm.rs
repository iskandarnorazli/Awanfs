//! Explicit state machines (`STATE_MACHINES.md`).
//!
//! Anything in the server that has states and rules for moving between them gets one pure
//! function here: `step(state, event) -> Result<new state, Refusal>`. No I/O, no clock, no
//! locks: the caller reads the state, calls the function under the lock that guards it, and
//! stores the result. Handlers do not decide transitions themselves, so the rules are in one
//! place, and the tests below can try every state against every event.
//!
//! Adding a machine: write the state and event types, the function, a test that covers every
//! (state, event) pair, and a row in `STATE_MACHINES.md`. `scripts/check_state_machines.py`
//! fails CI when a row names a function or test that is not there.

use crate::bucket_config::ConfigKind;
use crate::versions::Versioning;

/// Why a transition was refused: the S3 error code and HTTP status the caller answers with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub status: u16,
    /// Which rule refused, so two refusals with the same S3 code stay distinct (and a test
    /// can tell one rule from another).
    pub why: &'static str,
}

const fn refuse(code: &'static str, status: u16) -> Refusal {
    Refusal { code, status, why: code }
}

const fn refuse_because(code: &'static str, status: u16, why: &'static str) -> Refusal {
    Refusal { code, status, why }
}

pub const INVALID_BUCKET_STATE: Refusal = refuse("InvalidBucketState", 409);
pub const MALFORMED_XML: Refusal = refuse("MalformedXML", 400);
pub const ACCESS_DENIED: Refusal = refuse("AccessDenied", 403);
pub const INVALID_ARGUMENT: Refusal = refuse("InvalidArgument", 400);
pub const NO_SUCH_BUCKET: Refusal = refuse("NoSuchBucket", 404);
pub const BUCKET_ALREADY_OWNED_BY_YOU: Refusal = refuse("BucketAlreadyOwnedByYou", 409);
pub const BUCKET_ALREADY_EXISTS: Refusal = refuse("BucketAlreadyExists", 409);
pub const BUCKET_NOT_EMPTY: Refusal = refuse("BucketNotEmpty", 409);
pub const INVALID_BUCKET_NAME: Refusal = refuse("InvalidBucketName", 400);
pub const KEY_TOO_LONG: Refusal = refuse("KeyTooLongError", 400);
pub const NO_SUCH_KEY: Refusal = refuse("NoSuchKey", 404);
pub const NO_SUCH_VERSION: Refusal = refuse("NoSuchVersion", 404);
pub const METHOD_NOT_ALLOWED_DELETE_MARKER: Refusal =
    refuse_because("MethodNotAllowed", 405, "target is a delete marker");

/// Bucket versioning (`PUT ?versioning`).
///
/// `Unset -> Enabled | Suspended`, `Enabled <-> Suspended`. Nothing returns to `Unset`: a
/// bucket that has had versions keeps them. A bucket with object lock stays `Enabled`.
pub fn versioning_step(current: Versioning, requested: Versioning, object_lock: bool) -> Result<Versioning, Refusal> {
    match (current, requested, object_lock) {
        (_, Versioning::Unset, _) => Err(MALFORMED_XML),
        (_, Versioning::Suspended, true) => Err(INVALID_BUCKET_STATE),
        (_, Versioning::Enabled, _) => Ok(Versioning::Enabled),
        (_, Versioning::Suspended, false) => Ok(Versioning::Suspended),
    }
}

/// Object lock retention mode of one object version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionMode {
    Governance,
    Compliance,
}

/// What protects one object version from deletion (#120). Times are seconds since the epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct Lock {
    pub retention: Option<(RetentionMode, u64)>,
    pub legal_hold: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockEvent {
    /// `PUT ?retention` with a mode and a retain-until time.
    PutRetention { mode: RetentionMode, until: u64, bypass_governance: bool },
    /// `PUT ?retention` with an empty document: remove the retention.
    ClearRetention { bypass_governance: bool },
    /// `PUT ?legal-hold`.
    PutLegalHold { on: bool },
}

impl Lock {
    /// The retention still in force at `now`, if any.
    /// When `clock_frozen` is true, COMPLIANCE retention is never released by wall-clock expiry (#800).
    pub fn active_with_clock(&self, now: u64, clock_frozen: bool) -> Option<(RetentionMode, u64)> {
        self.retention.filter(|&(mode, until)| {
            until > now || (clock_frozen && mode == RetentionMode::Compliance)
        })
    }

    /// The retention still in force at `now`, if any.
    pub fn active(&self, now: u64) -> Option<(RetentionMode, u64)> {
        self.active_with_clock(now, false)
    }

    /// Whether this version may be deleted or overwritten at `now`, respecting clock freeze (#800).
    ///
    /// A legal hold forbids it. Compliance retention forbids it until it expires (and while
    /// `clock_frozen` is true, compliance retention is never released). Governance retention
    /// forbids it unless the caller may bypass governance and asked to.
    pub fn may_delete_with_clock(
        &self,
        now: u64,
        bypass_governance: bool,
        clock_frozen: bool,
    ) -> Result<(), Refusal> {
        if self.legal_hold {
            return Err(ACCESS_DENIED);
        }
        match self.active_with_clock(now, clock_frozen) {
            None => Ok(()),
            Some((RetentionMode::Governance, _)) if bypass_governance => Ok(()),
            Some(_) => Err(ACCESS_DENIED),
        }
    }

    /// Whether this version may be deleted or overwritten at `now`.
    ///
    /// A legal hold forbids it. Compliance retention forbids it until it expires. Governance
    /// retention forbids it unless the caller may bypass governance and asked to.
    pub fn may_delete(&self, now: u64, bypass_governance: bool) -> Result<(), Refusal> {
        self.may_delete_with_clock(now, bypass_governance, false)
    }
}

/// Object lock transitions for one version at time `now`, respecting clock freeze (#800).
///
/// - A retain-until time must be in the future.
/// - Compliance in force (including any compliance retention while `clock_frozen` is true): only
///   the same mode with an equal or later time is accepted. Nobody can shorten it, change its
///   mode or remove it.
/// - Governance in force: the same mode with an equal or later time is accepted from anyone
///   who may set retention. Shortening it, changing its mode or removing it needs the bypass.
/// - No retention in force (none, or expired): any retention is accepted.
/// - A legal hold is independent of retention and is switched freely.
pub fn lock_step_with_clock(
    current: Lock,
    event: LockEvent,
    now: u64,
    clock_frozen: bool,
) -> Result<Lock, Refusal> {
    match event {
        LockEvent::PutLegalHold { on } => Ok(Lock { legal_hold: on, ..current }),
        LockEvent::PutRetention { mode, until, bypass_governance } => {
            if until <= now {
                return Err(INVALID_ARGUMENT);
            }
            let allowed = match current.active_with_clock(now, clock_frozen) {
                None => true,
                Some((RetentionMode::Compliance, held)) => mode == RetentionMode::Compliance && until >= held,
                Some((RetentionMode::Governance, held)) => bypass_governance || (mode == RetentionMode::Governance && until >= held),
            };
            if allowed {
                Ok(Lock { retention: Some((mode, until)), ..current })
            } else {
                Err(ACCESS_DENIED)
            }
        }
        LockEvent::ClearRetention { bypass_governance } => match current.active_with_clock(now, clock_frozen) {
            None => Ok(Lock { retention: None, ..current }),
            Some((RetentionMode::Governance, _)) if bypass_governance => Ok(Lock { retention: None, ..current }),
            Some(_) => Err(ACCESS_DENIED),
        },
    }
}

/// Object lock transitions for one version at time `now`.
pub fn lock_step(current: Lock, event: LockEvent, now: u64) -> Result<Lock, Refusal> {
    lock_step_with_clock(current, event, now, false)
}

/// Forward wall-clock jump threshold: 900 seconds (15 minutes, #800).
pub const CLOCK_JUMP_THRESHOLD_NS: u64 = 900 * 1_000_000_000;

/// State of the forward wall-clock jump guard (`clock.rs`, #800).
///
/// While `Frozen`, lifecycle expiration and Object Lock COMPLIANCE retention release are suspended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockGuardState {
    Normal,
    Frozen,
}

/// Events for [`clock_guard_step`] (#800).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockGuardEvent {
    /// Observed wall-clock delta vs monotonic elapsed delta since the anchor.
    Sample { wall_delta_ns: u64, mono_delta_ns: u64 },
    /// Explicit operator reset / clean re-anchor.
    Reset,
}

/// Pure transition function for the forward wall-clock jump guard (#800).
///
/// - `Normal` + `Sample`: enters `Frozen` iff `wall_delta_ns.saturating_sub(mono_delta_ns) > CLOCK_JUMP_THRESHOLD_NS`.
/// - `Frozen` + `Sample`: returns to `Normal` iff `wall_delta_ns.saturating_sub(mono_delta_ns) <= CLOCK_JUMP_THRESHOLD_NS`.
/// - Any state + `Reset`: returns to `Normal`.
pub fn clock_guard_step(state: ClockGuardState, event: ClockGuardEvent) -> ClockGuardState {
    match (state, event) {
        (ClockGuardState::Normal, ClockGuardEvent::Sample { wall_delta_ns, mono_delta_ns }) => {
            if wall_delta_ns.saturating_sub(mono_delta_ns) > CLOCK_JUMP_THRESHOLD_NS {
                ClockGuardState::Frozen
            } else {
                ClockGuardState::Normal
            }
        }
        (ClockGuardState::Frozen, ClockGuardEvent::Sample { wall_delta_ns, mono_delta_ns }) => {
            if wall_delta_ns.saturating_sub(mono_delta_ns) <= CLOCK_JUMP_THRESHOLD_NS {
                ClockGuardState::Normal
            } else {
                ClockGuardState::Frozen
            }
        }
        (_, ClockGuardEvent::Reset) => ClockGuardState::Normal,
    }
}

pub const BODY_TOO_LONG: Refusal = refuse_because("IncompleteBody", 400, "more bytes than the declared length");
pub const BODY_TOO_SHORT: Refusal = refuse_because("IncompleteBody", 400, "fewer bytes than the declared length");
pub const WRITER_FAILED: Refusal = refuse_because("InternalError", 500, "a disk write of this needle failed");
pub const WRITER_COMMITTED: Refusal = refuse_because("InternalError", 500, "the needle's header is already written");

/// One needle written as its payload arrives (`volume::NeedleWriter`, #36, #154).
///
/// Its offset is reserved when the writer is made; the payload is written in pieces; the
/// header sector, which makes the needle visible to recovery, is written last, by `Finish`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NeedleState {
    /// Receiving the payload: `written` of `declared` bytes so far.
    Receiving { declared: u64, written: u64 },
    /// A disk write failed. Its header was never written, so recovery steps over it; nothing
    /// more may be written or committed.
    Failed,
    /// The header is written: the needle is complete and journaled.
    Committed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NeedleEvent {
    /// `n` more payload bytes.
    Write(u64),
    /// A write to disk returned an error.
    WriteFailed,
    /// Write the header.
    Finish,
}

/// A writer that has failed or committed takes nothing more. A payload never grows past its
/// declared length, and the header is written only when the payload is all there.
pub fn needle_step(state: NeedleState, event: NeedleEvent) -> Result<NeedleState, Refusal> {
    match (state, event) {
        (NeedleState::Receiving { declared, written }, NeedleEvent::Write(n)) => match written.checked_add(n) {
            Some(total) if total <= declared => Ok(NeedleState::Receiving { declared, written: total }),
            _ => Err(BODY_TOO_LONG),
        },
        (NeedleState::Receiving { .. }, NeedleEvent::WriteFailed) => Ok(NeedleState::Failed),
        (NeedleState::Receiving { declared, written }, NeedleEvent::Finish) => {
            if written == declared {
                Ok(NeedleState::Committed)
            } else {
                Err(BODY_TOO_SHORT)
            }
        }
        (NeedleState::Failed, _) => Err(WRITER_FAILED),
        (NeedleState::Committed, _) => Err(WRITER_COMMITTED),
    }
}

pub const STREAM_ENDED: Refusal = refuse_because("InternalError", 500, "the response stream has ended");

/// One GET response streamed from a volume with positioned reads (`stream_read`, #155).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamState {
    /// The headers are sent; no payload byte has been read yet.
    Opening,
    /// At least one chunk has been sent.
    Streaming,
    /// Every byte was sent, and its checksum (when the whole payload was sent) matched.
    Done,
    /// Cut before the end. The client sees a transfer shorter than its Content-Length.
    Aborted(StreamAbort),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamAbort {
    /// A read from the volume failed.
    ReadError,
    /// The bytes read do not match the needle's payload CRC; the last chunk is not sent.
    ChecksumMismatch,
    /// The client went away; the reader stops and frees its buffers.
    ClientGone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamEvent {
    /// A chunk was read and handed to the response.
    Chunk,
    ReadError,
    ClientGone,
    /// The last byte was read. `checksum_ok` is false when the whole payload was read and
    /// its CRC does not match; a range has no checksum and ends with `true`.
    End { checksum_ok: bool },
}

/// A stream that has ended takes nothing more: no chunk after `Aborted` or `Done`.
pub fn stream_step(state: StreamState, event: StreamEvent) -> Result<StreamState, Refusal> {
    use StreamState::{Aborted, Done, Opening, Streaming};
    match (state, event) {
        (Opening | Streaming, StreamEvent::Chunk) => Ok(Streaming),
        (Opening | Streaming, StreamEvent::ReadError) => Ok(Aborted(StreamAbort::ReadError)),
        (Opening | Streaming, StreamEvent::ClientGone) => Ok(Aborted(StreamAbort::ClientGone)),
        (Opening | Streaming, StreamEvent::End { checksum_ok: true }) => Ok(Done),
        (Opening | Streaming, StreamEvent::End { checksum_ok: false }) => Ok(Aborted(StreamAbort::ChecksumMismatch)),
        (Done | Aborted(_), _) => Err(STREAM_ENDED),
    }
}

pub const TASK_ALREADY_RUNNING: Refusal = refuse_because("TaskBusy", 409, "a tick is already running");
pub const TASK_NOT_RUNNING: Refusal = refuse_because("TaskIdle", 409, "no tick is running");
pub const TASK_STOPPING: Refusal = refuse_because("TaskStopping", 409, "task is stopping");
pub const TASK_STOPPED: Refusal = refuse_because("TaskStopped", 409, "task has stopped");

/// State of one scheduled background task (`scheduler.rs`, #158).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskState {
    Idle,
    Running,
    Stopping,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskEvent {
    Tick,
    Done,
    Stop,
}

/// Transition function for a scheduled background task (#158).
///
/// `Idle -> Running -> Idle`, `Idle -> Stopped`, `Running -> Stopping -> Stopped`.
/// A second `Tick` while `Running` is refused rather than starting a second thread.
pub fn task_step(state: TaskState, event: TaskEvent) -> Result<TaskState, Refusal> {
    use TaskEvent::{Done, Stop, Tick};
    use TaskState::{Idle, Running, Stopped, Stopping};
    match (state, event) {
        (Idle, Tick) => Ok(Running),
        (Idle, Done) => Err(TASK_NOT_RUNNING),
        (Idle, Stop) => Ok(Stopped),
        (Running, Tick) => Err(TASK_ALREADY_RUNNING),
        (Running, Done) => Ok(Idle),
        (Running, Stop) => Ok(Stopping),
        (Stopping, Tick) => Err(TASK_STOPPING),
        (Stopping, Done) => Ok(Stopped),
        (Stopping, Stop) => Err(TASK_STOPPING),
        (Stopped, _) => Err(TASK_STOPPED),
    }
}

#[cfg(test)]
mod task_tests {
    use super::*;

    #[test]
    fn task_every_pair_is_decided() {
        use TaskEvent::{Done, Stop, Tick};
        use TaskState::{Idle, Running, Stopped, Stopping};
        let table = [
            (Idle, Tick, Ok(Running)),
            (Idle, Done, Err(TASK_NOT_RUNNING)),
            (Idle, Stop, Ok(Stopped)),
            (Running, Tick, Err(TASK_ALREADY_RUNNING)),
            (Running, Done, Ok(Idle)),
            (Running, Stop, Ok(Stopping)),
            (Stopping, Tick, Err(TASK_STOPPING)),
            (Stopping, Done, Ok(Stopped)),
            (Stopping, Stop, Err(TASK_STOPPING)),
            (Stopped, Tick, Err(TASK_STOPPED)),
            (Stopped, Done, Err(TASK_STOPPED)),
            (Stopped, Stop, Err(TASK_STOPPED)),
        ];
        for (state, event, want) in table {
            assert_eq!(task_step(state, event), want, "{:?} + {:?}", state, event);
        }
        assert_eq!(table.len(), 4 * 3, "every state against every event");
    }
}

/// Lifecycle of a bucket (#149).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BucketStatus {
    Absent,
    Active,
    Deleted,
}

/// Presence of one configuration kind on a bucket (#149).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigStatus {
    Unset,
    Set,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BucketState {
    pub status: BucketStatus,
    pub owner_id: u32,
    pub configs: u16,
}

impl BucketState {
    pub const fn absent() -> Self {
        Self {
            status: BucketStatus::Absent,
            owner_id: 0,
            configs: 0,
        }
    }

    pub const fn config_status(&self, kind: ConfigKind) -> ConfigStatus {
        if self.configs & kind.bit() != 0 {
            ConfigStatus::Set
        } else {
            ConfigStatus::Unset
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BucketEvent {
    Create { caller_id: u32, is_us_east_1: bool, acl_matches: bool },
    Delete { empty: bool },
    PutConfig(ConfigKind),
    DeleteConfig(ConfigKind),
}

/// Bucket and per-kind configuration transitions (#149).
///
/// - `Absent -> Active` on `Create`, `Active -> Deleted` on `Delete { empty: true }`.
/// - `Create` on `Active` by owner in `us-east-1` is idempotent (`Ok`) when `acl_matches`,
///   else 409 `BucketAlreadyExists` (on ACL mismatch) or 409 `BucketAlreadyOwnedByYou`
///   (non-us-east-1); by another account is always 409 `BucketAlreadyExists`.
/// - `Delete` on non-empty `Active` is 409 `BucketNotEmpty`; on empty `Active` drops all configs.
/// - `PutConfig(kind)` sets `kind` (`Unset -> Set`); `DeleteConfig(kind)` clears `kind` (`Set -> Unset`).
/// - Any `Delete` or config event on `Absent` or `Deleted` is 404 `NoSuchBucket`.
pub fn bucket_step(state: BucketState, event: BucketEvent) -> Result<BucketState, Refusal> {
    match (state.status, event) {
        (BucketStatus::Absent, BucketEvent::Create { caller_id, .. }) => Ok(BucketState {
            status: BucketStatus::Active,
            owner_id: caller_id,
            configs: 0,
        }),
        (BucketStatus::Active, BucketEvent::Create { caller_id, is_us_east_1, acl_matches }) => {
            if caller_id == state.owner_id {
                if !acl_matches {
                    Err(BUCKET_ALREADY_EXISTS)
                } else if is_us_east_1 {
                    Ok(state)
                } else {
                    Err(BUCKET_ALREADY_OWNED_BY_YOU)
                }
            } else {
                Err(BUCKET_ALREADY_EXISTS)
            }
        }
        (BucketStatus::Deleted, BucketEvent::Create { .. }) => Err(INVALID_BUCKET_STATE),
        (BucketStatus::Absent | BucketStatus::Deleted, _) => Err(NO_SUCH_BUCKET),
        (BucketStatus::Active, BucketEvent::Delete { empty: false }) => Err(BUCKET_NOT_EMPTY),
        (BucketStatus::Active, BucketEvent::Delete { empty: true }) => Ok(BucketState {
            status: BucketStatus::Deleted,
            owner_id: state.owner_id,
            configs: 0,
        }),
        (BucketStatus::Active, BucketEvent::PutConfig(kind)) => Ok(BucketState {
            configs: state.configs | kind.bit(),
            ..state
        }),
        (BucketStatus::Active, BucketEvent::DeleteConfig(kind)) => Ok(BucketState {
            configs: state.configs & !kind.bit(),
            ..state
        }),
    }
}


#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadEncryption {
    None,
    SseC,
    SseS3,
    SseKms,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartSseC {
    Absent,
    Matched,
    Mismatched,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadState {
    Open(UploadEncryption),
    Completed,
    Aborted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadEvent {
    UploadPart { sse_c: PartSseC },
    ListParts,
    Complete { sse_c: PartSseC },
    Abort,
}

pub const NO_SUCH_UPLOAD: Refusal = Refusal {
    code: "NoSuchUpload",
    status: 404,
    why: "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.",
};

pub const SSE_C_REQUIRED: Refusal = Refusal {
    code: "InvalidRequest",
    status: 400,
    why: "The upload was created with Customer-Provided Server-Side Encryption; matching SSE-C headers are required.",
};

pub const SSE_C_MISMATCH: Refusal = Refusal {
    code: "InvalidArgument",
    status: 400,
    why: "The provided SSE-C encryption key does not match the upload's encryption parameters.",
};

pub const SSE_C_UNEXPECTED: Refusal = Refusal {
    code: "InvalidArgument",
    status: 400,
    why: "SSE-C encryption headers were provided for an unencrypted multipart upload.",
};

/// Transitions for a multipart upload (`#111`, `#121`):
/// - `Open(None)`: `UploadPart { Absent }` / `ListParts` keep `Open(None)`; `Complete { Absent }` -> `Completed`; `Abort` -> `Aborted`; any SSE-C header on part/complete -> `SSE_C_UNEXPECTED`.
/// - `Open(SseC)`: `UploadPart { Matched }` keeps `Open(SseC)`; `Complete { Matched }` -> `Completed`; `ListParts` keeps `Open(SseC)`; `Abort` -> `Aborted`; `Absent` -> `SSE_C_REQUIRED`; `Mismatched` -> `SSE_C_MISMATCH`.
/// - `Open(SseS3)`: `UploadPart { Absent }` / `ListParts` keep `Open(SseS3)`; `Complete { Absent }` -> `Completed`; `Abort` -> `Aborted`; any SSE-C header on part/complete -> `SSE_C_UNEXPECTED`.
/// - `Open(SseKms)`: same transitions as `Open(SseS3)`.
/// - `Completed`: `Complete` answers the completed result (`Ok(Completed)`); other events -> `NoSuchUpload`.
/// - `Aborted`: all events -> `NoSuchUpload`.
pub fn upload_step(state: UploadState, event: UploadEvent) -> Result<UploadState, Refusal> {
    match (state, event) {
        (
            UploadState::Open(enc @ (UploadEncryption::None | UploadEncryption::SseS3 | UploadEncryption::SseKms)),
            UploadEvent::UploadPart { sse_c: PartSseC::Absent },
        ) => Ok(UploadState::Open(enc)),
        (
            UploadState::Open(UploadEncryption::None | UploadEncryption::SseS3 | UploadEncryption::SseKms),
            UploadEvent::UploadPart { sse_c: PartSseC::Matched | PartSseC::Mismatched }
            | UploadEvent::Complete { sse_c: PartSseC::Matched | PartSseC::Mismatched },
        ) => Err(SSE_C_UNEXPECTED),
        (
            UploadState::Open(UploadEncryption::None | UploadEncryption::SseS3 | UploadEncryption::SseKms),
            UploadEvent::Complete { sse_c: PartSseC::Absent },
        ) => Ok(UploadState::Completed),
        (UploadState::Open(UploadEncryption::SseC), UploadEvent::UploadPart { sse_c: PartSseC::Matched }) => {
            Ok(UploadState::Open(UploadEncryption::SseC))
        }
        (UploadState::Open(UploadEncryption::SseC), UploadEvent::Complete { sse_c: PartSseC::Matched }) => {
            Ok(UploadState::Completed)
        }
        (
            UploadState::Open(UploadEncryption::SseC),
            UploadEvent::UploadPart { sse_c: PartSseC::Absent } | UploadEvent::Complete { sse_c: PartSseC::Absent },
        ) => Err(SSE_C_REQUIRED),
        (
            UploadState::Open(UploadEncryption::SseC),
            UploadEvent::UploadPart { sse_c: PartSseC::Mismatched } | UploadEvent::Complete { sse_c: PartSseC::Mismatched },
        ) => Err(SSE_C_MISMATCH),
        (UploadState::Open(enc), UploadEvent::ListParts) => Ok(UploadState::Open(enc)),
        (UploadState::Open(_), UploadEvent::Abort) => Ok(UploadState::Aborted),
        (UploadState::Completed, UploadEvent::Complete { .. }) => Ok(UploadState::Completed),
        (UploadState::Completed, _) | (UploadState::Aborted, _) => Err(NO_SUCH_UPLOAD),
    }
}

pub const PARTITION_NOT_REPLICA: Refusal =
    refuse_because("AccessDenied", 403, "candidate is not a replica of this partition");
pub const LEASE_ACTIVE: Refusal =
    refuse_because("Conflict", 409, "partition lease is still active");
pub const NOT_PARTITION_LEADER: Refusal =
    refuse_because("AccessDenied", 403, "node is not the current partition leader");
pub const STALE_EPOCH: Refusal =
    refuse_because("Conflict", 409, "request epoch does not match current partition epoch");
pub const LEASE_EXPIRED: Refusal =
    refuse_because("Conflict", 409, "partition lease has already expired");
pub const REPLICATION_SEQ_GAP: Refusal =
    refuse_because("Conflict", 409, "replication sequence number has a gap");
pub const DIVERGED_REPLICA: Refusal =
    refuse_because("DivergedReplica", 409, "replica frame digest disagrees with committed sequence");
pub const DIGEST_MISMATCH: Refusal =
    refuse_because("DigestMismatch", 409, "sealed catch-up state digest mismatch");
pub const INVALID_CATCHUP_TRANSITION: Refusal =
    refuse_because("InvalidState", 409, "invalid sealed catch-up phase transition");
pub const REBALANCE_NOT_CAUGHT_UP: Refusal =
    refuse_because("Conflict", 409, "incoming replica has not caught up before cutover");
pub const REBALANCE_TERMINAL: Refusal =
    refuse_because("Conflict", 409, "partition rebalance move is already terminal");

/// Follower replication fencing and applied-sequence state (`CLUSTERING.md` 4.4, `ClusterReplication.tla`, #799 Step 3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct ReplicaLogState {
    pub max_seen_epoch: u64,
    pub applied_seq: u64,
}

/// Events for [`replica_log_step`] (#799 Step 3, #897).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaLogEvent {
    /// Apply a replicated mutation frame tagged with `(epoch, seq)` (assumes digest verified when `seq <= applied_seq`).
    ApplyFrame { epoch: u64, seq: u64 },
    /// Apply a replicated mutation frame with explicit `frame_digest` verification against retained `.rlog` (#897).
    ApplyFrameChecked { epoch: u64, seq: u64, digest_matches: bool },
    /// Fence the replica at `epoch` (advancing `max_seen_epoch` without applying a mutation).
    AdvanceEpoch { epoch: u64 },
    /// Install a sealed-volume incarnation at `(epoch, seq)` via atomic `data_gen` cutover (#897).
    InstallSealed { epoch: u64, seq: u64 },
}

/// Decision returned by [`replica_log_step`] (#799 Step 3, #897).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaLogDecision {
    /// New mutation frame accepted: caller must apply and persist `next`.
    Applied(ReplicaLogState),
    /// Duplicate `(epoch, seq)` already applied with matching digest: caller acks idempotently without re-applying.
    IdempotentDuplicate(ReplicaLogState),
    /// Epoch fence advanced (or already at `epoch`): caller must persist `next`.
    EpochAdvanced(ReplicaLogState),
    /// Sealed incarnation accepted: caller flips `data_gen` and adopts `next`.
    SealedInstalled(ReplicaLogState),
}

/// Pure follower epoch-fencing and sequence progression transition (`ClusterReplication.tla` `FenceOldEpoch`, #799 Step 3, #897).
///
/// Rules:
/// - `epoch == 0` or `epoch < state.max_seen_epoch` is ALWAYS refused with `STALE_EPOCH`.
/// - `AdvanceEpoch`: when `epoch >= state.max_seen_epoch`, sets `max_seen_epoch = epoch` (preserving `applied_seq`).
/// - `ApplyFrame` / `ApplyFrameChecked`:
///   - `seq == 0` is refused with `INVALID_ARGUMENT`.
///   - `seq <= state.applied_seq`:
///     - If `digest_matches`: `IdempotentDuplicate { max_seen_epoch: epoch, applied_seq: state.applied_seq }`.
///     - Otherwise (`!digest_matches`): `Err(DIVERGED_REPLICA)` (forces sealed-volume catch-up).
///   - `seq == state.applied_seq + 1` -> `Applied { max_seen_epoch: epoch, applied_seq: seq }`.
///   - `seq > state.applied_seq + 1` -> `Err(REPLICATION_SEQ_GAP)`.
/// - `InstallSealed`:
///   - `epoch == 0 || epoch < state.max_seen_epoch` -> `Err(STALE_EPOCH)`.
///   - `epoch == state.max_seen_epoch && seq < state.applied_seq` -> `Err(REPLICATION_SEQ_GAP)`.
///   - Otherwise (`epoch > state.max_seen_epoch || seq >= state.applied_seq`): `SealedInstalled { max_seen_epoch: epoch, applied_seq: seq }`.
pub fn replica_log_step(
    state: ReplicaLogState,
    event: ReplicaLogEvent,
) -> Result<ReplicaLogDecision, Refusal> {
    match event {
        ReplicaLogEvent::AdvanceEpoch { epoch } => {
            if epoch == 0 || epoch < state.max_seen_epoch {
                return Err(STALE_EPOCH);
            }
            Ok(ReplicaLogDecision::EpochAdvanced(ReplicaLogState {
                max_seen_epoch: epoch,
                applied_seq: state.applied_seq,
            }))
        }
        ReplicaLogEvent::ApplyFrame { epoch, seq } => replica_log_step(
            state,
            ReplicaLogEvent::ApplyFrameChecked {
                epoch,
                seq,
                digest_matches: true,
            },
        ),
        ReplicaLogEvent::ApplyFrameChecked {
            epoch,
            seq,
            digest_matches,
        } => {
            if epoch == 0 || epoch < state.max_seen_epoch {
                return Err(STALE_EPOCH);
            }
            if seq == 0 {
                return Err(INVALID_ARGUMENT);
            }
            if seq <= state.applied_seq {
                if digest_matches {
                    return Ok(ReplicaLogDecision::IdempotentDuplicate(ReplicaLogState {
                        max_seen_epoch: epoch,
                        applied_seq: state.applied_seq,
                    }));
                }
                return Err(DIVERGED_REPLICA);
            }
            if seq != state.applied_seq.saturating_add(1) {
                return Err(REPLICATION_SEQ_GAP);
            }
            Ok(ReplicaLogDecision::Applied(ReplicaLogState {
                max_seen_epoch: epoch,
                applied_seq: seq,
            }))
        }
        ReplicaLogEvent::InstallSealed { epoch, seq } => {
            if epoch == 0 || epoch < state.max_seen_epoch {
                return Err(STALE_EPOCH);
            }
            if epoch == state.max_seen_epoch && seq < state.applied_seq {
                return Err(REPLICATION_SEQ_GAP);
            }
            Ok(ReplicaLogDecision::SealedInstalled(ReplicaLogState {
                max_seen_epoch: epoch,
                applied_seq: seq,
            }))
        }
    }
}

/// Sealed-volume streaming catch-up lifecycle (`CLUSTERING.md` 4.5, `RebalanceMove.tla`, #897).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SealedCatchUpPhase {
    #[default]
    Idle,
    DownloadingVolumes,
    VerifyingVolumes,
    ReplayingTail,
    Committed,
    Aborted,
}

/// Events driving [`sealed_catchup_step`] (#897).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SealedCatchUpEvent {
    Start,
    ChunkVerified,
    AllVolumesDownloaded,
    VolumesVerified,
    TailReplayed { digest_matches: bool },
    TransferError,
    CapExceeded,
    Reset,
}

/// Pure transition function for sealed-volume catch-up and atomic `data_gen` cutover (#897).
///
/// Guarantees a replica never reaches [`SealedCatchUpPhase::Committed`] unless all sealed volumes
/// were downloaded, verified against manifest SHA-256 checksums, and replayed with an exact
/// `state_digest` match (`digest_matches == true`).
pub fn sealed_catchup_step(
    phase: SealedCatchUpPhase,
    event: SealedCatchUpEvent,
) -> Result<SealedCatchUpPhase, Refusal> {
    match (phase, event) {
        (SealedCatchUpPhase::Idle, SealedCatchUpEvent::Start) => {
            Ok(SealedCatchUpPhase::DownloadingVolumes)
        }
        (SealedCatchUpPhase::DownloadingVolumes, SealedCatchUpEvent::ChunkVerified) => {
            Ok(SealedCatchUpPhase::DownloadingVolumes)
        }
        (SealedCatchUpPhase::DownloadingVolumes, SealedCatchUpEvent::AllVolumesDownloaded) => {
            Ok(SealedCatchUpPhase::VerifyingVolumes)
        }
        (SealedCatchUpPhase::VerifyingVolumes, SealedCatchUpEvent::VolumesVerified) => {
            Ok(SealedCatchUpPhase::ReplayingTail)
        }
        (
            SealedCatchUpPhase::ReplayingTail,
            SealedCatchUpEvent::TailReplayed {
                digest_matches: true,
            },
        ) => Ok(SealedCatchUpPhase::Committed),
        (
            SealedCatchUpPhase::ReplayingTail,
            SealedCatchUpEvent::TailReplayed {
                digest_matches: false,
            },
        ) => Err(DIGEST_MISMATCH),
        (
            SealedCatchUpPhase::DownloadingVolumes
            | SealedCatchUpPhase::VerifyingVolumes
            | SealedCatchUpPhase::ReplayingTail,
            SealedCatchUpEvent::TransferError | SealedCatchUpEvent::CapExceeded,
        ) => Ok(SealedCatchUpPhase::Aborted),
        (
            SealedCatchUpPhase::Committed | SealedCatchUpPhase::Aborted,
            SealedCatchUpEvent::Reset,
        ) => Ok(SealedCatchUpPhase::Idle),
        _ => Err(INVALID_CATCHUP_TRANSITION),
    }
}

/// Partition leader lease and fencing epoch state (`CLUSTERING.md` 4.4, `ClusterReplication.tla`, #799 Step 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct PartitionLeaseState {
    pub leader: Option<u64>,
    pub epoch: u64,
    pub lease_expires_ms: u64,
}

/// Events for [`partition_lease_step`] (#799 Step 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionLeaseEvent {
    /// A candidate replica requests leadership for `lease_duration_ms` starting at `now_ms`.
    Acquire {
        candidate: u64,
        is_replica: bool,
        now_ms: u64,
        lease_duration_ms: u64,
    },
    /// The current leader renews its active lease at `epoch`.
    Renew {
        leader: u64,
        epoch: u64,
        now_ms: u64,
        lease_duration_ms: u64,
    },
    /// The current leader voluntarily releases leadership (preserving `epoch` for monotonic fencing).
    Release {
        leader: u64,
        epoch: u64,
    },
    /// Graceful lease handover from `from_leader` at `from_epoch` to `to_leader` at `epoch + 1` (#799 Step 5).
    Transfer {
        from_leader: u64,
        from_epoch: u64,
        to_leader: u64,
        to_is_replica: bool,
        now_ms: u64,
        lease_duration_ms: u64,
    },
    /// Clear the active leader when a replica-set reconfiguration removes it, while
    /// preserving `lease_expires_ms` so no other replica can acquire leadership before the
    /// removed leader's lease expires (`AtMostOneActiveLeader`, #873).
    DropLeader,
}

/// Pure partition leader lease and epoch fencing transition (`CLUSTERING.md` 4.4, #799 Step 2).
///
/// Enforces `WaitLeaseExpiryOnFailover` and `AtMostOneActiveLeader`:
/// - `Acquire` succeeds only if `is_replica`, `lease_duration_ms > 0`, and either no leader is held
///   or `now_ms >= state.lease_expires_ms`. On success, `epoch` strictly increments by 1.
/// - `Renew` succeeds only for the exact current `(leader, epoch)` while `now_ms < state.lease_expires_ms`
///   and `lease_duration_ms > 0`; it extends `lease_expires_ms` without decreasing it.
/// - `Release` clears `leader` and `lease_expires_ms` only for the exact current `(leader, epoch)`
///   while preserving `epoch` so the next `Acquire` still increments strictly.
pub fn partition_lease_step(
    state: PartitionLeaseState,
    event: PartitionLeaseEvent,
) -> Result<PartitionLeaseState, Refusal> {
    match event {
        PartitionLeaseEvent::Acquire {
            candidate,
            is_replica,
            now_ms,
            lease_duration_ms,
        } => {
            if !is_replica {
                return Err(PARTITION_NOT_REPLICA);
            }
            if lease_duration_ms == 0 {
                return Err(INVALID_ARGUMENT);
            }
            if now_ms < state.lease_expires_ms {
                return Err(LEASE_ACTIVE);
            }
            let next_epoch = state.epoch.checked_add(1).ok_or(INVALID_ARGUMENT)?;
            Ok(PartitionLeaseState {
                leader: Some(candidate),
                epoch: next_epoch,
                lease_expires_ms: now_ms.saturating_add(lease_duration_ms),
            })
        }
        PartitionLeaseEvent::Renew {
            leader,
            epoch,
            now_ms,
            lease_duration_ms,
        } => {
            if lease_duration_ms == 0 {
                return Err(INVALID_ARGUMENT);
            }
            if state.leader != Some(leader) {
                return Err(NOT_PARTITION_LEADER);
            }
            if epoch != state.epoch {
                return Err(STALE_EPOCH);
            }
            if now_ms >= state.lease_expires_ms {
                return Err(LEASE_EXPIRED);
            }
            Ok(PartitionLeaseState {
                leader: Some(leader),
                epoch: state.epoch,
                lease_expires_ms: state.lease_expires_ms.max(now_ms.saturating_add(lease_duration_ms)),
            })
        }
        PartitionLeaseEvent::Release { leader, epoch } => {
            if state.leader != Some(leader) {
                return Err(NOT_PARTITION_LEADER);
            }
            if epoch != state.epoch {
                return Err(STALE_EPOCH);
            }
            Ok(PartitionLeaseState {
                leader: None,
                epoch: state.epoch,
                lease_expires_ms: 0,
            })
        }
        PartitionLeaseEvent::Transfer {
            from_leader,
            from_epoch,
            to_leader,
            to_is_replica,
            now_ms,
            lease_duration_ms,
        } => {
            if !to_is_replica {
                return Err(PARTITION_NOT_REPLICA);
            }
            if lease_duration_ms == 0 {
                return Err(INVALID_ARGUMENT);
            }
            if state.leader != Some(from_leader) {
                return Err(NOT_PARTITION_LEADER);
            }
            if from_epoch != state.epoch {
                return Err(STALE_EPOCH);
            }
            let next_epoch = state.epoch.checked_add(1).ok_or(INVALID_ARGUMENT)?;
            Ok(PartitionLeaseState {
                leader: Some(to_leader),
                epoch: next_epoch,
                lease_expires_ms: now_ms.saturating_add(lease_duration_ms),
            })
        }
        PartitionLeaseEvent::DropLeader => Ok(PartitionLeaseState {
            leader: None,
            epoch: state.epoch,
            lease_expires_ms: state.lease_expires_ms,
        }),
    }
}

/// Two-phase partition rebalance move lifecycle (`CLUSTERING.md` 4.5, 9; #799 Step 5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RebalanceMovePhase {
    Planned,
    CatchingUp,
    CaughtUp,
    Committed,
    Aborted,
}

/// Events for [`rebalance_move_step`] (#799 Step 5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RebalanceMoveEvent {
    StartCatchUp,
    CatchUpVerified,
    CommitCutover,
    Abort,
}

/// Pure two-phase partition move transition (`CLUSTERING.md` 4.5, 9; #799 Step 5).
///
/// Enforces the zero-data-loss invariant: `CommitCutover` is only accepted from
/// [`RebalanceMovePhase::CaughtUp`] after incoming replicas have been verified at the
/// leader's `applied_seq` and state digest.
pub fn rebalance_move_step(
    state: RebalanceMovePhase,
    event: RebalanceMoveEvent,
) -> Result<RebalanceMovePhase, Refusal> {
    match (state, event) {
        (RebalanceMovePhase::Planned, RebalanceMoveEvent::StartCatchUp) => {
            Ok(RebalanceMovePhase::CatchingUp)
        }
        (RebalanceMovePhase::CatchingUp, RebalanceMoveEvent::CatchUpVerified) => {
            Ok(RebalanceMovePhase::CaughtUp)
        }
        (RebalanceMovePhase::CaughtUp, RebalanceMoveEvent::CommitCutover) => {
            Ok(RebalanceMovePhase::Committed)
        }
        (
            RebalanceMovePhase::Planned
            | RebalanceMovePhase::CatchingUp
            | RebalanceMovePhase::CaughtUp,
            RebalanceMoveEvent::Abort,
        ) => Ok(RebalanceMovePhase::Aborted),
        (RebalanceMovePhase::Planned | RebalanceMovePhase::CatchingUp, RebalanceMoveEvent::CommitCutover) => {
            Err(REBALANCE_NOT_CAUGHT_UP)
        }
        (RebalanceMovePhase::Committed | RebalanceMovePhase::Aborted, _) => {
            Err(REBALANCE_TERMINAL)
        }
        (RebalanceMovePhase::Planned, RebalanceMoveEvent::CatchUpVerified)
        | (RebalanceMovePhase::CatchingUp, RebalanceMoveEvent::StartCatchUp)
        | (RebalanceMovePhase::CaughtUp, RebalanceMoveEvent::StartCatchUp)
        | (RebalanceMovePhase::CaughtUp, RebalanceMoveEvent::CatchUpVerified) => {
            Err(INVALID_ARGUMENT)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replica_log_every_pair_is_decided() {
        let states = [
            ReplicaLogState { max_seen_epoch: 0, applied_seq: 0 },
            ReplicaLogState { max_seen_epoch: 2, applied_seq: 0 },
            ReplicaLogState { max_seen_epoch: 2, applied_seq: 5 },
        ];
        let events = [
            ReplicaLogEvent::AdvanceEpoch { epoch: 0 },
            ReplicaLogEvent::AdvanceEpoch { epoch: 1 },
            ReplicaLogEvent::AdvanceEpoch { epoch: 2 },
            ReplicaLogEvent::AdvanceEpoch { epoch: 3 },
            ReplicaLogEvent::ApplyFrame { epoch: 0, seq: 1 },
            ReplicaLogEvent::ApplyFrame { epoch: 1, seq: 1 },
            ReplicaLogEvent::ApplyFrame { epoch: 2, seq: 0 },
            ReplicaLogEvent::ApplyFrame { epoch: 2, seq: 1 },
            ReplicaLogEvent::ApplyFrame { epoch: 2, seq: 5 },
            ReplicaLogEvent::ApplyFrame { epoch: 2, seq: 6 },
            ReplicaLogEvent::ApplyFrame { epoch: 2, seq: 7 },
            ReplicaLogEvent::ApplyFrame { epoch: 3, seq: 0 },
            ReplicaLogEvent::ApplyFrame { epoch: 3, seq: 1 },
            ReplicaLogEvent::ApplyFrame { epoch: 3, seq: 6 },
            ReplicaLogEvent::ApplyFrameChecked { epoch: 2, seq: 5, digest_matches: true },
            ReplicaLogEvent::ApplyFrameChecked { epoch: 2, seq: 5, digest_matches: false },
            ReplicaLogEvent::ApplyFrameChecked { epoch: 3, seq: 5, digest_matches: true },
            ReplicaLogEvent::ApplyFrameChecked { epoch: 3, seq: 5, digest_matches: false },
            ReplicaLogEvent::InstallSealed { epoch: 0, seq: 0 },
            ReplicaLogEvent::InstallSealed { epoch: 1, seq: 3 },
            ReplicaLogEvent::InstallSealed { epoch: 2, seq: 3 },
            ReplicaLogEvent::InstallSealed { epoch: 2, seq: 5 },
            ReplicaLogEvent::InstallSealed { epoch: 2, seq: 8 },
            ReplicaLogEvent::InstallSealed { epoch: 3, seq: 3 },
            ReplicaLogEvent::InstallSealed { epoch: 3, seq: 8 },
        ];

        for state in states {
            for event in events {
                let res = replica_log_step(state, event);
                match event {
                    ReplicaLogEvent::AdvanceEpoch { epoch } => {
                        if epoch == 0 || epoch < state.max_seen_epoch {
                            assert_eq!(res, Err(STALE_EPOCH));
                        } else {
                            assert_eq!(
                                res,
                                Ok(ReplicaLogDecision::EpochAdvanced(ReplicaLogState {
                                    max_seen_epoch: epoch,
                                    applied_seq: state.applied_seq,
                                }))
                            );
                        }
                    }
                    ReplicaLogEvent::ApplyFrame { epoch, seq } => {
                        if epoch == 0 || epoch < state.max_seen_epoch {
                            assert_eq!(res, Err(STALE_EPOCH));
                        } else if seq == 0 {
                            assert_eq!(res, Err(INVALID_ARGUMENT));
                        } else if seq <= state.applied_seq {
                            assert_eq!(
                                res,
                                Ok(ReplicaLogDecision::IdempotentDuplicate(ReplicaLogState {
                                    max_seen_epoch: epoch,
                                    applied_seq: state.applied_seq,
                                }))
                            );
                        } else if seq == state.applied_seq + 1 {
                            assert_eq!(
                                res,
                                Ok(ReplicaLogDecision::Applied(ReplicaLogState {
                                    max_seen_epoch: epoch,
                                    applied_seq: seq,
                                }))
                            );
                        } else {
                            assert_eq!(res, Err(REPLICATION_SEQ_GAP));
                        }
                    }
                    ReplicaLogEvent::ApplyFrameChecked {
                        epoch,
                        seq,
                        digest_matches,
                    } => {
                        if epoch == 0 || epoch < state.max_seen_epoch {
                            assert_eq!(res, Err(STALE_EPOCH));
                        } else if seq == 0 {
                            assert_eq!(res, Err(INVALID_ARGUMENT));
                        } else if seq <= state.applied_seq {
                            if digest_matches {
                                assert_eq!(
                                    res,
                                    Ok(ReplicaLogDecision::IdempotentDuplicate(ReplicaLogState {
                                        max_seen_epoch: epoch,
                                        applied_seq: state.applied_seq,
                                    }))
                                );
                            } else {
                                assert_eq!(res, Err(DIVERGED_REPLICA));
                            }
                        } else if seq == state.applied_seq + 1 {
                            assert_eq!(
                                res,
                                Ok(ReplicaLogDecision::Applied(ReplicaLogState {
                                    max_seen_epoch: epoch,
                                    applied_seq: seq,
                                }))
                            );
                        } else {
                            assert_eq!(res, Err(REPLICATION_SEQ_GAP));
                        }
                    }
                    ReplicaLogEvent::InstallSealed { epoch, seq } => {
                        if epoch == 0 || epoch < state.max_seen_epoch {
                            assert_eq!(res, Err(STALE_EPOCH));
                        } else if epoch == state.max_seen_epoch && seq < state.applied_seq {
                            assert_eq!(res, Err(REPLICATION_SEQ_GAP));
                        } else {
                            assert_eq!(
                                res,
                                Ok(ReplicaLogDecision::SealedInstalled(ReplicaLogState {
                                    max_seen_epoch: epoch,
                                    applied_seq: seq,
                                }))
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn replica_log_diverged_digest_never_returns_duplicate() {
        let state = ReplicaLogState { max_seen_epoch: 2, applied_seq: 5 };
        // Same epoch with mismatched digest must NEVER be silently acked as IdempotentDuplicate.
        assert_eq!(
            replica_log_step(
                state,
                ReplicaLogEvent::ApplyFrameChecked {
                    epoch: 2,
                    seq: 5,
                    digest_matches: false,
                },
            ),
            Err(DIVERGED_REPLICA)
        );
        // Higher epoch with mismatched digest also forces sealed catch-up.
        assert_eq!(
            replica_log_step(
                state,
                ReplicaLogEvent::ApplyFrameChecked {
                    epoch: 3,
                    seq: 4,
                    digest_matches: false,
                },
            ),
            Err(DIVERGED_REPLICA)
        );
        // Strictly higher epoch InstallSealed can reset diverged applied_seq downward while preserving monotonic epoch.
        assert_eq!(
            replica_log_step(state, ReplicaLogEvent::InstallSealed { epoch: 3, seq: 3 }),
            Ok(ReplicaLogDecision::SealedInstalled(ReplicaLogState {
                max_seen_epoch: 3,
                applied_seq: 3,
            }))
        );
        // Same epoch InstallSealed cannot regress applied_seq.
        assert_eq!(
            replica_log_step(state, ReplicaLogEvent::InstallSealed { epoch: 2, seq: 3 }),
            Err(REPLICATION_SEQ_GAP)
        );
    }

    #[test]
    fn sealed_catchup_every_pair_is_decided() {
        let phases = [
            SealedCatchUpPhase::Idle,
            SealedCatchUpPhase::DownloadingVolumes,
            SealedCatchUpPhase::VerifyingVolumes,
            SealedCatchUpPhase::ReplayingTail,
            SealedCatchUpPhase::Committed,
            SealedCatchUpPhase::Aborted,
        ];
        let events = [
            SealedCatchUpEvent::Start,
            SealedCatchUpEvent::ChunkVerified,
            SealedCatchUpEvent::AllVolumesDownloaded,
            SealedCatchUpEvent::VolumesVerified,
            SealedCatchUpEvent::TailReplayed { digest_matches: true },
            SealedCatchUpEvent::TailReplayed { digest_matches: false },
            SealedCatchUpEvent::TransferError,
            SealedCatchUpEvent::CapExceeded,
            SealedCatchUpEvent::Reset,
        ];

        for phase in phases {
            for event in events {
                let res = sealed_catchup_step(phase, event);
                match (phase, event) {
                    (SealedCatchUpPhase::Idle, SealedCatchUpEvent::Start) => {
                        assert_eq!(res, Ok(SealedCatchUpPhase::DownloadingVolumes));
                    }
                    (SealedCatchUpPhase::DownloadingVolumes, SealedCatchUpEvent::ChunkVerified) => {
                        assert_eq!(res, Ok(SealedCatchUpPhase::DownloadingVolumes));
                    }
                    (
                        SealedCatchUpPhase::DownloadingVolumes,
                        SealedCatchUpEvent::AllVolumesDownloaded,
                    ) => {
                        assert_eq!(res, Ok(SealedCatchUpPhase::VerifyingVolumes));
                    }
                    (SealedCatchUpPhase::VerifyingVolumes, SealedCatchUpEvent::VolumesVerified) => {
                        assert_eq!(res, Ok(SealedCatchUpPhase::ReplayingTail));
                    }
                    (
                        SealedCatchUpPhase::ReplayingTail,
                        SealedCatchUpEvent::TailReplayed {
                            digest_matches: true,
                        },
                    ) => {
                        assert_eq!(res, Ok(SealedCatchUpPhase::Committed));
                    }
                    (
                        SealedCatchUpPhase::ReplayingTail,
                        SealedCatchUpEvent::TailReplayed {
                            digest_matches: false,
                        },
                    ) => {
                        assert_eq!(res, Err(DIGEST_MISMATCH));
                    }
                    (
                        SealedCatchUpPhase::DownloadingVolumes
                        | SealedCatchUpPhase::VerifyingVolumes
                        | SealedCatchUpPhase::ReplayingTail,
                        SealedCatchUpEvent::TransferError | SealedCatchUpEvent::CapExceeded,
                    ) => {
                        assert_eq!(res, Ok(SealedCatchUpPhase::Aborted));
                    }
                    (
                        SealedCatchUpPhase::Committed | SealedCatchUpPhase::Aborted,
                        SealedCatchUpEvent::Reset,
                    ) => {
                        assert_eq!(res, Ok(SealedCatchUpPhase::Idle));
                    }
                    _ => {
                        assert_eq!(res, Err(INVALID_CATCHUP_TRANSITION));
                    }
                }
            }
        }
    }

    #[test]
    fn sealed_catchup_never_commits_without_digest_match() {
        let p = sealed_catchup_step(SealedCatchUpPhase::Idle, SealedCatchUpEvent::Start).unwrap();
        let p = sealed_catchup_step(p, SealedCatchUpEvent::ChunkVerified).unwrap();
        let p = sealed_catchup_step(p, SealedCatchUpEvent::AllVolumesDownloaded).unwrap();
        let p = sealed_catchup_step(p, SealedCatchUpEvent::VolumesVerified).unwrap();
        assert_eq!(p, SealedCatchUpPhase::ReplayingTail);
        assert_eq!(
            sealed_catchup_step(p, SealedCatchUpEvent::TailReplayed { digest_matches: false }),
            Err(DIGEST_MISMATCH)
        );
        // Caller aborts on digest mismatch, then resets cleanly.
        let aborted = sealed_catchup_step(p, SealedCatchUpEvent::TransferError).unwrap();
        assert_eq!(aborted, SealedCatchUpPhase::Aborted);
        assert_eq!(
            sealed_catchup_step(aborted, SealedCatchUpEvent::Reset),
            Ok(SealedCatchUpPhase::Idle)
        );
    }

    #[test]
    fn replica_log_stale_epoch_is_always_fenced() {
        let s0 = ReplicaLogState::default();
        let ReplicaLogDecision::Applied(s1) =
            replica_log_step(s0, ReplicaLogEvent::ApplyFrame { epoch: 1, seq: 1 })
                .expect("epoch 1 seq 1")
        else {
            panic!("expected Applied");
        };
        assert_eq!(s1, ReplicaLogState { max_seen_epoch: 1, applied_seq: 1 });

        let ReplicaLogDecision::EpochAdvanced(s2) =
            replica_log_step(s1, ReplicaLogEvent::AdvanceEpoch { epoch: 2 })
                .expect("advance to epoch 2")
        else {
            panic!("expected EpochAdvanced");
        };
        assert_eq!(s2, ReplicaLogState { max_seen_epoch: 2, applied_seq: 1 });

        // Stale epoch 1 frame MUST be refused.
        assert_eq!(
            replica_log_step(s2, ReplicaLogEvent::ApplyFrame { epoch: 1, seq: 2 }),
            Err(STALE_EPOCH)
        );
        // Duplicate at epoch 2 after applying seq 2 is idempotent.
        let ReplicaLogDecision::Applied(s3) =
            replica_log_step(s2, ReplicaLogEvent::ApplyFrame { epoch: 2, seq: 2 })
                .expect("epoch 2 seq 2")
        else {
            panic!("expected Applied");
        };
        assert_eq!(
            replica_log_step(s3, ReplicaLogEvent::ApplyFrame { epoch: 2, seq: 2 }),
            Ok(ReplicaLogDecision::IdempotentDuplicate(s3))
        );
    }

    #[test]
    fn partition_lease_every_pair_is_decided() {
        let no_leader = PartitionLeaseState { leader: None, epoch: 0, lease_expires_ms: 0 };
        let released = PartitionLeaseState { leader: None, epoch: 3, lease_expires_ms: 0 };
        let dropped_active = PartitionLeaseState { leader: None, epoch: 3, lease_expires_ms: 5_000 };
        let active = PartitionLeaseState { leader: Some(1), epoch: 3, lease_expires_ms: 5_000 };
        let states = [no_leader, released, dropped_active, active];

        let events = [
            PartitionLeaseEvent::Acquire { candidate: 2, is_replica: false, now_ms: 6_000, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::Acquire { candidate: 2, is_replica: true, now_ms: 6_000, lease_duration_ms: 0 },
            PartitionLeaseEvent::Acquire { candidate: 2, is_replica: true, now_ms: 4_999, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::Acquire { candidate: 2, is_replica: true, now_ms: 5_000, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::Renew { leader: 1, epoch: 3, now_ms: 2_000, lease_duration_ms: 0 },
            PartitionLeaseEvent::Renew { leader: 2, epoch: 3, now_ms: 2_000, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::Renew { leader: 1, epoch: 2, now_ms: 2_000, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::Renew { leader: 1, epoch: 3, now_ms: 5_000, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::Renew { leader: 1, epoch: 3, now_ms: 3_000, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::Release { leader: 2, epoch: 3 },
            PartitionLeaseEvent::Release { leader: 1, epoch: 2 },
            PartitionLeaseEvent::Release { leader: 1, epoch: 3 },
            PartitionLeaseEvent::Transfer { from_leader: 1, from_epoch: 3, to_leader: 2, to_is_replica: false, now_ms: 3_000, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::Transfer { from_leader: 1, from_epoch: 3, to_leader: 2, to_is_replica: true, now_ms: 3_000, lease_duration_ms: 0 },
            PartitionLeaseEvent::Transfer { from_leader: 2, from_epoch: 3, to_leader: 3, to_is_replica: true, now_ms: 3_000, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::Transfer { from_leader: 1, from_epoch: 2, to_leader: 2, to_is_replica: true, now_ms: 3_000, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::Transfer { from_leader: 1, from_epoch: 3, to_leader: 2, to_is_replica: true, now_ms: 3_000, lease_duration_ms: 3_000 },
            PartitionLeaseEvent::DropLeader,
        ];

        for state in states {
            for event in events {
                let res = partition_lease_step(state, event);
                match (state.leader, event) {
                    (_, PartitionLeaseEvent::Acquire { is_replica: false, .. }) => {
                        assert_eq!(res, Err(PARTITION_NOT_REPLICA));
                    }
                    (_, PartitionLeaseEvent::Acquire { lease_duration_ms: 0, .. })
                    | (_, PartitionLeaseEvent::Renew { lease_duration_ms: 0, .. }) => {
                        assert_eq!(res, Err(INVALID_ARGUMENT));
                    }
                    (_, PartitionLeaseEvent::Acquire { now_ms, .. }) if now_ms < state.lease_expires_ms => {
                        assert_eq!(res, Err(LEASE_ACTIVE));
                    }
                    (_, PartitionLeaseEvent::Acquire { candidate, now_ms, lease_duration_ms, .. }) => {
                        assert_eq!(
                            res,
                            Ok(PartitionLeaseState {
                                leader: Some(candidate),
                                epoch: state.epoch + 1,
                                lease_expires_ms: now_ms + lease_duration_ms,
                            })
                        );
                    }
                    (leader, PartitionLeaseEvent::Renew { leader: req_leader, .. })
                        if leader != Some(req_leader) =>
                    {
                        assert_eq!(res, Err(NOT_PARTITION_LEADER));
                    }
                    (_, PartitionLeaseEvent::Renew { epoch, .. }) if epoch != state.epoch => {
                        assert_eq!(res, Err(STALE_EPOCH));
                    }
                    (_, PartitionLeaseEvent::Renew { now_ms, .. }) if now_ms >= state.lease_expires_ms => {
                        assert_eq!(res, Err(LEASE_EXPIRED));
                    }
                    (_, PartitionLeaseEvent::Renew { leader, now_ms, lease_duration_ms, .. }) => {
                        assert_eq!(
                            res,
                            Ok(PartitionLeaseState {
                                leader: Some(leader),
                                epoch: state.epoch,
                                lease_expires_ms: state.lease_expires_ms.max(now_ms + lease_duration_ms),
                            })
                        );
                    }
                    (leader, PartitionLeaseEvent::Release { leader: req_leader, .. })
                        if leader != Some(req_leader) =>
                    {
                        assert_eq!(res, Err(NOT_PARTITION_LEADER));
                    }
                    (_, PartitionLeaseEvent::Release { epoch, .. }) if epoch != state.epoch => {
                        assert_eq!(res, Err(STALE_EPOCH));
                    }
                    (_, PartitionLeaseEvent::Release { .. }) => {
                        assert_eq!(
                            res,
                            Ok(PartitionLeaseState {
                                leader: None,
                                epoch: state.epoch,
                                lease_expires_ms: 0,
                            })
                        );
                    }
                    (_, PartitionLeaseEvent::Transfer { to_is_replica: false, .. }) => {
                        assert_eq!(res, Err(PARTITION_NOT_REPLICA));
                    }
                    (_, PartitionLeaseEvent::Transfer { lease_duration_ms: 0, .. }) => {
                        assert_eq!(res, Err(INVALID_ARGUMENT));
                    }
                    (leader, PartitionLeaseEvent::Transfer { from_leader, .. })
                        if leader != Some(from_leader) =>
                    {
                        assert_eq!(res, Err(NOT_PARTITION_LEADER));
                    }
                    (_, PartitionLeaseEvent::Transfer { from_epoch, .. })
                        if from_epoch != state.epoch =>
                    {
                        assert_eq!(res, Err(STALE_EPOCH));
                    }
                    (_, PartitionLeaseEvent::Transfer { to_leader, now_ms, lease_duration_ms, .. }) => {
                        assert_eq!(
                            res,
                            Ok(PartitionLeaseState {
                                leader: Some(to_leader),
                                epoch: state.epoch + 1,
                                lease_expires_ms: now_ms + lease_duration_ms,
                            })
                        );
                    }
                    (_, PartitionLeaseEvent::DropLeader) => {
                        assert_eq!(
                            res,
                            Ok(PartitionLeaseState {
                                leader: None,
                                epoch: state.epoch,
                                lease_expires_ms: state.lease_expires_ms,
                            })
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn rebalance_move_every_pair_is_decided() {
        let states = [
            RebalanceMovePhase::Planned,
            RebalanceMovePhase::CatchingUp,
            RebalanceMovePhase::CaughtUp,
            RebalanceMovePhase::Committed,
            RebalanceMovePhase::Aborted,
        ];
        let events = [
            RebalanceMoveEvent::StartCatchUp,
            RebalanceMoveEvent::CatchUpVerified,
            RebalanceMoveEvent::CommitCutover,
            RebalanceMoveEvent::Abort,
        ];

        for state in states {
            for event in events {
                let res = rebalance_move_step(state, event);
                match (state, event) {
                    (RebalanceMovePhase::Planned, RebalanceMoveEvent::StartCatchUp) => {
                        assert_eq!(res, Ok(RebalanceMovePhase::CatchingUp));
                    }
                    (RebalanceMovePhase::CatchingUp, RebalanceMoveEvent::CatchUpVerified) => {
                        assert_eq!(res, Ok(RebalanceMovePhase::CaughtUp));
                    }
                    (RebalanceMovePhase::CaughtUp, RebalanceMoveEvent::CommitCutover) => {
                        assert_eq!(res, Ok(RebalanceMovePhase::Committed));
                    }
                    (
                        RebalanceMovePhase::Planned
                        | RebalanceMovePhase::CatchingUp
                        | RebalanceMovePhase::CaughtUp,
                        RebalanceMoveEvent::Abort,
                    ) => {
                        assert_eq!(res, Ok(RebalanceMovePhase::Aborted));
                    }
                    (
                        RebalanceMovePhase::Planned | RebalanceMovePhase::CatchingUp,
                        RebalanceMoveEvent::CommitCutover,
                    ) => {
                        assert_eq!(res, Err(REBALANCE_NOT_CAUGHT_UP));
                    }
                    (RebalanceMovePhase::Committed | RebalanceMovePhase::Aborted, _) => {
                        assert_eq!(res, Err(REBALANCE_TERMINAL));
                    }
                    _ => {
                        assert_eq!(res, Err(INVALID_ARGUMENT));
                    }
                }
            }
        }
    }

    #[test]
    fn rebalance_move_refuses_cutover_before_catchup() {
        assert_eq!(
            rebalance_move_step(RebalanceMovePhase::Planned, RebalanceMoveEvent::CommitCutover),
            Err(REBALANCE_NOT_CAUGHT_UP)
        );
        let catching = rebalance_move_step(
            RebalanceMovePhase::Planned,
            RebalanceMoveEvent::StartCatchUp,
        )
        .expect("start catchup");
        assert_eq!(
            rebalance_move_step(catching, RebalanceMoveEvent::CommitCutover),
            Err(REBALANCE_NOT_CAUGHT_UP)
        );
        let caught_up = rebalance_move_step(catching, RebalanceMoveEvent::CatchUpVerified)
            .expect("verify catchup");
        assert_eq!(
            rebalance_move_step(caught_up, RebalanceMoveEvent::CommitCutover),
            Ok(RebalanceMovePhase::Committed)
        );
    }

    #[test]
    fn partition_lease_unexpired_blocks_handover() {
        let s0 = PartitionLeaseState::default();
        let s1 = partition_lease_step(
            s0,
            PartitionLeaseEvent::Acquire {
                candidate: 1,
                is_replica: true,
                now_ms: 1_000,
                lease_duration_ms: 3_000,
            },
        )
        .expect("initial acquire must succeed");
        assert_eq!(s1, PartitionLeaseState { leader: Some(1), epoch: 1, lease_expires_ms: 4_000 });

        // Negative control: candidate 2 (or even 1) cannot acquire before 4_000ms.
        for candidate in [1, 2] {
            for t in [1_000, 2_500, 3_999] {
                assert_eq!(
                    partition_lease_step(
                        s1,
                        PartitionLeaseEvent::Acquire {
                            candidate,
                            is_replica: true,
                            now_ms: t,
                            lease_duration_ms: 3_000,
                        },
                    ),
                    Err(LEASE_ACTIVE)
                );
            }
        }

        // At exact expiry (4_000ms), handover succeeds with strictly monotonic epoch 2.
        let s2 = partition_lease_step(
            s1,
            PartitionLeaseEvent::Acquire {
                candidate: 2,
                is_replica: true,
                now_ms: 4_000,
                lease_duration_ms: 3_000,
            },
        )
        .expect("acquire at lease expiry must succeed");
        assert_eq!(s2, PartitionLeaseState { leader: Some(2), epoch: 2, lease_expires_ms: 7_000 });

        // Planned release preserves epoch 2 so the next leader gets epoch 3.
        let s3 = partition_lease_step(s2, PartitionLeaseEvent::Release { leader: 2, epoch: 2 })
            .expect("release must succeed");
        assert_eq!(s3, PartitionLeaseState { leader: None, epoch: 2, lease_expires_ms: 0 });
        let s4 = partition_lease_step(
            s3,
            PartitionLeaseEvent::Acquire {
                candidate: 3,
                is_replica: true,
                now_ms: 4_500,
                lease_duration_ms: 3_000,
            },
        )
        .expect("acquire after release must succeed");
        assert_eq!(s4, PartitionLeaseState { leader: Some(3), epoch: 3, lease_expires_ms: 7_500 });
    }

    #[test]
    fn stream_every_pair_is_decided() {
        use StreamAbort::{ChecksumMismatch, ClientGone, ReadError};
        use StreamState::{Aborted, Done, Opening, Streaming};
        let chunk = StreamEvent::Chunk;
        let read_err = StreamEvent::ReadError;
        let gone = StreamEvent::ClientGone;
        let ok = StreamEvent::End { checksum_ok: true };
        let bad = StreamEvent::End { checksum_ok: false };
        let ended = [Done, Aborted(ReadError), Aborted(ChecksumMismatch), Aborted(ClientGone)];
        let mut table = vec![
            (Opening, chunk, Ok(Streaming)),
            (Streaming, chunk, Ok(Streaming)),
            (Opening, read_err, Ok(Aborted(ReadError))),
            (Streaming, read_err, Ok(Aborted(ReadError))),
            (Opening, gone, Ok(Aborted(ClientGone))),
            (Streaming, gone, Ok(Aborted(ClientGone))),
            (Opening, ok, Ok(Done)),
            (Streaming, ok, Ok(Done)),
            (Opening, bad, Ok(Aborted(ChecksumMismatch))),
            (Streaming, bad, Ok(Aborted(ChecksumMismatch))),
        ];
        for s in ended {
            for e in [chunk, read_err, gone, ok, bad] {
                table.push((s, e, Err(STREAM_ENDED)));
            }
        }
        for (state, event, want) in &table {
            assert_eq!(stream_step(*state, *event), *want, "{:?} + {:?}", state, event);
        }
        assert_eq!(table.len(), 6 * 5, "every state against every event");
    }
    use RetentionMode::{Compliance, Governance};

    const STATUSES: [Versioning; 3] = [Versioning::Unset, Versioning::Enabled, Versioning::Suspended];

    #[test]
    fn versioning_every_pair_is_decided() {
        use Versioning::{Enabled, Suspended, Unset};
        // (current, requested, object lock) -> result. Every combination appears once.
        let table = [
            (Unset, Unset, false, Err(MALFORMED_XML)),
            (Unset, Enabled, false, Ok(Enabled)),
            (Unset, Suspended, false, Ok(Suspended)),
            (Enabled, Unset, false, Err(MALFORMED_XML)),
            (Enabled, Enabled, false, Ok(Enabled)),
            (Enabled, Suspended, false, Ok(Suspended)),
            (Suspended, Unset, false, Err(MALFORMED_XML)),
            (Suspended, Enabled, false, Ok(Enabled)),
            (Suspended, Suspended, false, Ok(Suspended)),
            (Unset, Unset, true, Err(MALFORMED_XML)),
            (Unset, Enabled, true, Ok(Enabled)),
            (Unset, Suspended, true, Err(INVALID_BUCKET_STATE)),
            (Enabled, Unset, true, Err(MALFORMED_XML)),
            (Enabled, Enabled, true, Ok(Enabled)),
            (Enabled, Suspended, true, Err(INVALID_BUCKET_STATE)),
            (Suspended, Unset, true, Err(MALFORMED_XML)),
            (Suspended, Enabled, true, Ok(Enabled)),
            (Suspended, Suspended, true, Err(INVALID_BUCKET_STATE)),
        ];
        let mut seen = Vec::new();
        for (cur, req, lock, want) in table {
            assert_eq!(versioning_step(cur, req, lock), want, "{:?} -> {:?}, lock {}", cur, req, lock);
            assert!(!seen.contains(&(cur, req, lock)), "listed twice");
            seen.push((cur, req, lock));
        }
        assert_eq!(seen.len(), STATUSES.len() * STATUSES.len() * 2, "a combination is missing from the table");
    }

    #[test]
    fn versioning_never_returns_to_unset() {
        for cur in STATUSES {
            for req in STATUSES {
                for lock in [false, true] {
                    if let Ok(next) = versioning_step(cur, req, lock) {
                        assert_ne!(next, Versioning::Unset);
                    }
                }
            }
        }
    }

    /// Every lock state, event and time in a small domain that still has a time before,
    /// between and after each retain-until value.
    fn lock_domain() -> (Vec<Lock>, Vec<LockEvent>, [u64; 3]) {
        let mut states = Vec::new();
        for hold in [false, true] {
            states.push(Lock { retention: None, legal_hold: hold });
            for mode in [Governance, Compliance] {
                for until in [5, 10] {
                    states.push(Lock { retention: Some((mode, until)), legal_hold: hold });
                }
            }
        }
        let mut events = vec![LockEvent::PutLegalHold { on: true }, LockEvent::PutLegalHold { on: false }];
        for bypass in [false, true] {
            events.push(LockEvent::ClearRetention { bypass_governance: bypass });
            for mode in [Governance, Compliance] {
                for until in [4, 8, 10, 11, 20] {
                    events.push(LockEvent::PutRetention { mode, until, bypass_governance: bypass });
                }
            }
        }
        (states, events, [3, 7, 12])
    }

    #[test]
    fn compliance_in_force_is_never_weakened() {
        let (states, events, times) = lock_domain();
        let mut checked = 0;
        for s in &states {
            for &now in &times {
                let Some((Compliance, held)) = s.active(now) else { continue };
                assert_eq!(s.may_delete(now, true), Err(ACCESS_DENIED));
                for &e in &events {
                    let next = lock_step(*s, e, now).unwrap_or(*s);
                    match next.active(now) {
                        Some((Compliance, until)) => assert!(until >= held, "{:?} + {:?} at {} shortened it", s, e, now),
                        other => panic!("{:?} + {:?} at {} left {:?}", s, e, now, other),
                    }
                    checked += 1;
                }
            }
        }
        assert!(checked > 100, "the domain no longer reaches this rule: {}", checked);
    }

    #[test]
    fn governance_in_force_needs_the_bypass_to_weaken() {
        let (states, events, times) = lock_domain();
        let mut checked = 0;
        for s in &states {
            for &now in &times {
                let Some((Governance, held)) = s.active(now) else { continue };
                assert_eq!(s.may_delete(now, false), Err(ACCESS_DENIED));
                for &e in &events {
                    let bypass = matches!(e, LockEvent::PutRetention { bypass_governance: true, .. } | LockEvent::ClearRetention { bypass_governance: true });
                    if bypass {
                        continue;
                    }
                    let next = lock_step(*s, e, now).unwrap_or(*s);
                    match next.active(now) {
                        Some((Governance, until)) => assert!(until >= held, "{:?} + {:?} at {} shortened it", s, e, now),
                        other => panic!("{:?} + {:?} at {} left {:?} without the bypass", s, e, now, other),
                    }
                    checked += 1;
                }
            }
        }
        assert!(checked > 50, "the domain no longer reaches this rule: {}", checked);
    }

    #[test]
    fn a_legal_hold_forbids_delete_whatever_else_holds() {
        let (states, _, times) = lock_domain();
        for s in states.iter().filter(|s| s.legal_hold) {
            for &now in &times {
                for bypass in [false, true] {
                    assert_eq!(s.may_delete(now, bypass), Err(ACCESS_DENIED));
                }
            }
        }
    }

    #[test]
    fn with_nothing_in_force_any_future_retention_is_accepted_and_delete_is_allowed() {
        let (states, events, times) = lock_domain();
        for s in &states {
            for &now in &times {
                if s.active(now).is_some() {
                    continue;
                }
                if !s.legal_hold {
                    assert_eq!(s.may_delete(now, false), Ok(()));
                }
                for &e in &events {
                    if let LockEvent::PutRetention { mode, until, .. } = e {
                        let got = lock_step(*s, e, now);
                        if until > now {
                            assert_eq!(got, Ok(Lock { retention: Some((mode, until)), legal_hold: s.legal_hold }));
                        } else {
                            assert_eq!(got, Err(INVALID_ARGUMENT));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_retain_until_time_in_the_past_is_always_refused() {
        let (states, _, _) = lock_domain();
        for s in &states {
            for mode in [Governance, Compliance] {
                for bypass in [false, true] {
                    let e = LockEvent::PutRetention { mode, until: 7, bypass_governance: bypass };
                    assert_eq!(lock_step(*s, e, 7), Err(INVALID_ARGUMENT));
                    assert_eq!(lock_step(*s, e, 9), Err(INVALID_ARGUMENT));
                }
            }
        }
    }

    #[test]
    fn the_cases_the_s3_tests_name() {
        let gov = Lock { retention: Some((Governance, 10)), legal_hold: false };
        let comp = Lock { retention: Some((Compliance, 10)), legal_hold: false };
        // test_object_lock_changing_mode_from_governance_without_bypass
        assert_eq!(lock_step(gov, LockEvent::PutRetention { mode: Compliance, until: 10, bypass_governance: false }, 3), Err(ACCESS_DENIED));
        // ..._with_bypass
        assert_eq!(lock_step(gov, LockEvent::PutRetention { mode: Compliance, until: 10, bypass_governance: true }, 3).unwrap().retention, Some((Compliance, 10)));
        // test_object_lock_changing_mode_from_compliance
        assert_eq!(lock_step(comp, LockEvent::PutRetention { mode: Governance, until: 10, bypass_governance: true }, 3), Err(ACCESS_DENIED));
        // test_object_lock_put_obj_retention_increase_period / _shorten_period / _shorten_period_bypass
        assert!(lock_step(gov, LockEvent::PutRetention { mode: Governance, until: 20, bypass_governance: false }, 3).is_ok());
        assert_eq!(lock_step(gov, LockEvent::PutRetention { mode: Governance, until: 8, bypass_governance: false }, 3), Err(ACCESS_DENIED));
        assert!(lock_step(gov, LockEvent::PutRetention { mode: Governance, until: 8, bypass_governance: true }, 3).is_ok());
        // test_object_lock_delete_object_with_retention: denied, then allowed with the bypass
        assert_eq!(gov.may_delete(3, false), Err(ACCESS_DENIED));
        assert_eq!(gov.may_delete(3, true), Ok(()));
        // after it expires anyone may delete
        assert_eq!(comp.may_delete(10, false), Ok(()));
        // a legal hold does not touch the retention, and the reverse
        let held = lock_step(gov, LockEvent::PutLegalHold { on: true }, 3).unwrap();
        assert_eq!(held, Lock { retention: gov.retention, legal_hold: true });
        assert_eq!(lock_step(held, LockEvent::PutLegalHold { on: false }, 3).unwrap(), gov);
    }

    #[test]
    fn clock_guard_every_pair_is_decided() {
        use ClockGuardEvent::{Reset, Sample};
        use ClockGuardState::{Frozen, Normal};
        let sec = 1_000_000_000u64;
        let table = [
            // Normal + Sample: skew <= 900s stays Normal; skew > 900s enters Frozen.
            (Normal, Sample { wall_delta_ns: 0, mono_delta_ns: 0 }, Normal),
            (Normal, Sample { wall_delta_ns: 100 * sec, mono_delta_ns: 100 * sec }, Normal),
            (Normal, Sample { wall_delta_ns: 900 * sec, mono_delta_ns: 0 }, Normal),
            (Normal, Sample { wall_delta_ns: 950 * sec, mono_delta_ns: 50 * sec }, Normal),
            (Normal, Sample { wall_delta_ns: 900 * sec + 1, mono_delta_ns: 0 }, Frozen),
            (Normal, Sample { wall_delta_ns: 1200 * sec, mono_delta_ns: 60 * sec }, Frozen),
            // Backward wall clock (wall_delta < mono_delta) never triggers forward jump.
            (Normal, Sample { wall_delta_ns: 10 * sec, mono_delta_ns: 1000 * sec }, Normal),
            // Normal + Reset -> Normal.
            (Normal, Reset, Normal),
            // Frozen + Sample: stays Frozen while skew > 900s; recovers to Normal once <= 900s.
            (Frozen, Sample { wall_delta_ns: 900 * sec + 1, mono_delta_ns: 0 }, Frozen),
            (Frozen, Sample { wall_delta_ns: 2000 * sec, mono_delta_ns: 1000 * sec }, Frozen),
            (Frozen, Sample { wall_delta_ns: 900 * sec, mono_delta_ns: 0 }, Normal),
            (Frozen, Sample { wall_delta_ns: 1000 * sec, mono_delta_ns: 100 * sec }, Normal),
            (Frozen, Sample { wall_delta_ns: 0, mono_delta_ns: 100 * sec }, Normal),
            // Frozen + Reset -> Normal.
            (Frozen, Reset, Normal),
        ];
        for (state, event, want) in table {
            assert_eq!(clock_guard_step(state, event), want, "{:?} + {:?}", state, event);
        }
        // Every (state, event kind) pair appears at least once.
        let kind = |e: &ClockGuardEvent| match e { Sample { .. } => 0, Reset => 1 };
        for s in [Normal, Frozen] {
            for k in 0..2 {
                assert!(
                    table.iter().any(|(st, ev, _)| *st == s && kind(ev) == k),
                    "missing ({:?}, event kind {})",
                    s,
                    k
                );
            }
        }
    }

    #[test]
    fn compliance_is_frozen_when_clock_jump_guard_is_active() {
        let comp = Lock { retention: Some((Compliance, 10)), legal_hold: false };
        let gov = Lock { retention: Some((Governance, 10)), legal_hold: false };

        // Past retain_until (now = 20 > 10): normally expired, so delete and clear succeed.
        assert_eq!(comp.may_delete_with_clock(20, true, false), Ok(()));
        assert_eq!(
            lock_step_with_clock(comp, LockEvent::ClearRetention { bypass_governance: true }, 20, false),
            Ok(Lock { retention: None, legal_hold: false })
        );

        // Under clock_frozen = true: COMPLIANCE stays active and cannot be deleted, cleared, or downgraded.
        assert_eq!(comp.active_with_clock(20, true), Some((Compliance, 10)));
        assert_eq!(comp.may_delete_with_clock(20, false, true), Err(ACCESS_DENIED));
        assert_eq!(comp.may_delete_with_clock(20, true, true), Err(ACCESS_DENIED));
        assert_eq!(
            lock_step_with_clock(comp, LockEvent::ClearRetention { bypass_governance: true }, 20, true),
            Err(ACCESS_DENIED)
        );
        assert_eq!(
            lock_step_with_clock(
                comp,
                LockEvent::PutRetention { mode: Governance, until: 30, bypass_governance: true },
                20,
                true
            ),
            Err(ACCESS_DENIED)
        );
        // Extending COMPLIANCE further into the future is still allowed.
        assert_eq!(
            lock_step_with_clock(
                comp,
                LockEvent::PutRetention { mode: Compliance, until: 30, bypass_governance: false },
                20,
                true
            ),
            Ok(Lock { retention: Some((Compliance, 30)), legal_hold: false })
        );
        // GOVERNANCE past retain_until is not frozen by COMPLIANCE freeze.
        assert_eq!(gov.may_delete_with_clock(20, false, true), Ok(()));
    }

    #[test]
    fn the_needle_refusals_are_distinct() {
        let all = [BODY_TOO_LONG, BODY_TOO_SHORT, WRITER_FAILED, WRITER_COMMITTED];
        for (i, a) in all.iter().enumerate() {
            for b in &all[i + 1..] {
                assert_ne!(a, b);
            }
        }
    }

    #[test]
    fn needle_every_pair_is_decided() {
        use NeedleEvent::{Finish, Write, WriteFailed};
        use NeedleState::{Committed, Failed, Receiving};
        let r = |written| Receiving { declared: 10, written };
        // (state, event) -> result. Every state kind against every event kind, with the byte
        // counts at, below and past the declared length.
        let table = [
            (r(0), Write(0), Ok(r(0))),
            (r(0), Write(4), Ok(r(4))),
            (r(4), Write(6), Ok(r(10))),
            (r(4), Write(7), Err(BODY_TOO_LONG)),
            (r(10), Write(1), Err(BODY_TOO_LONG)),
            (r(4), Write(u64::MAX), Err(BODY_TOO_LONG)),
            (r(4), WriteFailed, Ok(Failed)),
            (r(10), WriteFailed, Ok(Failed)),
            (r(10), Finish, Ok(Committed)),
            (r(9), Finish, Err(BODY_TOO_SHORT)),
            (r(0), Finish, Err(BODY_TOO_SHORT)),
            (Failed, Write(1), Err(WRITER_FAILED)),
            (Failed, WriteFailed, Err(WRITER_FAILED)),
            (Failed, Finish, Err(WRITER_FAILED)),
            (Committed, Write(1), Err(WRITER_COMMITTED)),
            (Committed, WriteFailed, Err(WRITER_COMMITTED)),
            (Committed, Finish, Err(WRITER_COMMITTED)),
        ];
        for (state, event, want) in table {
            assert_eq!(needle_step(state, event), want, "{:?} + {:?}", state, event);
        }
        // Each (state kind, event kind) pair appears at least once.
        let kind = |s: &NeedleState| match s { Receiving { .. } => 0, Failed => 1, Committed => 2 };
        let ev = |e: &NeedleEvent| match e { Write(_) => 0, WriteFailed => 1, Finish => 2 };
        for k in 0..3 {
            for e in 0..3 {
                assert!(table.iter().any(|(s, x, _)| kind(s) == k && ev(x) == e), "state kind {} with event kind {} is not in the table", k, e);
            }
        }
    }

    #[test]
    fn a_needle_is_committed_only_with_exactly_its_declared_bytes() {
        // Any sequence of writes, in a small domain: committed iff the writes add up exactly.
        for declared in 0..6u64 {
            for a in 0..7u64 {
                for b in 0..7u64 {
                    let mut st = NeedleState::Receiving { declared, written: 0 };
                    let mut refused = false;
                    for n in [a, b] {
                        match needle_step(st, NeedleEvent::Write(n)) {
                            Ok(next) => st = next,
                            Err(e) => {
                                assert!(!refused || e == WRITER_FAILED, "{:?}", e);
                                assert!(refused || e == BODY_TOO_LONG, "{:?}", e);
                                // The writer stops at its first refusal (NeedleWriter::write).
                                st = NeedleState::Failed;
                                refused = true;
                            }
                        }
                    }
                    let done = needle_step(st, NeedleEvent::Finish);
                    let sent = if refused { None } else { Some(a + b) };
                    assert_eq!(done.is_ok(), sent == Some(declared), "declared {} writes {} {} -> {:?}", declared, a, b, done);
                    if let Ok(c) = done {
                        assert_eq!(needle_step(c, NeedleEvent::Write(0)), Err(WRITER_COMMITTED), "nothing after the header");
                    }
                }
            }
        }
    }

    #[test]
    fn bucket_every_pair_is_decided() {
        let kind = ConfigKind::Policy;
        let states = [
            BucketState { status: BucketStatus::Absent, owner_id: 1, configs: 0 },
            BucketState { status: BucketStatus::Active, owner_id: 1, configs: 0 },
            BucketState { status: BucketStatus::Active, owner_id: 1, configs: kind.bit() },
            BucketState { status: BucketStatus::Deleted, owner_id: 1, configs: 0 },
        ];
        let events = [
            BucketEvent::Create { caller_id: 1, is_us_east_1: true, acl_matches: true },
            BucketEvent::Create { caller_id: 1, is_us_east_1: true, acl_matches: false },
            BucketEvent::Create { caller_id: 1, is_us_east_1: false, acl_matches: true },
            BucketEvent::Create { caller_id: 2, is_us_east_1: true, acl_matches: true },
            BucketEvent::Delete { empty: false },
            BucketEvent::Delete { empty: true },
            BucketEvent::PutConfig(kind),
            BucketEvent::DeleteConfig(kind),
        ];
        let mut count = 0usize;
        for s in states {
            for e in events {
                let res = bucket_step(s, e);
                match (s.status, e) {
                    (BucketStatus::Absent, BucketEvent::Create { caller_id, .. }) => {
                        assert_eq!(res, Ok(BucketState { status: BucketStatus::Active, owner_id: caller_id, configs: 0 }));
                    }
                    (BucketStatus::Active, BucketEvent::Create { caller_id: 1, is_us_east_1: true, acl_matches: true }) => {
                        assert_eq!(res, Ok(s));
                    }
                    (BucketStatus::Active, BucketEvent::Create { caller_id: 1, is_us_east_1: false, acl_matches: true }) => {
                        assert_eq!(res, Err(BUCKET_ALREADY_OWNED_BY_YOU));
                    }
                    (BucketStatus::Active, BucketEvent::Create { .. }) => {
                        assert_eq!(res, Err(BUCKET_ALREADY_EXISTS));
                    }
                    (BucketStatus::Deleted, BucketEvent::Create { .. }) => {
                        assert_eq!(res, Err(INVALID_BUCKET_STATE));
                    }
                    (BucketStatus::Absent | BucketStatus::Deleted, _) => {
                        assert_eq!(res, Err(NO_SUCH_BUCKET));
                    }
                    (BucketStatus::Active, BucketEvent::Delete { empty: false }) => {
                        assert_eq!(res, Err(BUCKET_NOT_EMPTY));
                    }
                    (BucketStatus::Active, BucketEvent::Delete { empty: true }) => {
                        assert_eq!(res, Ok(BucketState { status: BucketStatus::Deleted, owner_id: 1, configs: 0 }));
                    }
                    (BucketStatus::Active, BucketEvent::PutConfig(k)) => {
                        let next = res.unwrap();
                        assert_eq!(next.status, BucketStatus::Active);
                        assert_eq!(next.config_status(k), ConfigStatus::Set);
                    }
                    (BucketStatus::Active, BucketEvent::DeleteConfig(k)) => {
                        let next = res.unwrap();
                        assert_eq!(next.status, BucketStatus::Active);
                        assert_eq!(next.config_status(k), ConfigStatus::Unset);
                    }
                }
                count += 1;
            }
        }
        assert_eq!(count, states.len() * events.len());
    }

    #[test]
    fn bucket_deleted_drops_configs_and_stays_deleted() {
        let mut st = BucketState::absent();
        st = bucket_step(st, BucketEvent::Create { caller_id: 7, is_us_east_1: true, acl_matches: true }).unwrap();
        for &k in ConfigKind::ALL {
            st = bucket_step(st, BucketEvent::PutConfig(k)).unwrap();
            assert_eq!(st.config_status(k), ConfigStatus::Set);
        }
        st = bucket_step(st, BucketEvent::Delete { empty: true }).unwrap();
        assert_eq!(st.status, BucketStatus::Deleted);
        assert_eq!(st.configs, 0);
        for &k in ConfigKind::ALL {
            assert_eq!(st.config_status(k), ConfigStatus::Unset);
            assert_eq!(bucket_step(st, BucketEvent::PutConfig(k)), Err(NO_SUCH_BUCKET));
            assert_eq!(bucket_step(st, BucketEvent::DeleteConfig(k)), Err(NO_SUCH_BUCKET));
        }
    }

    #[test]
    fn upload_every_pair_is_decided() {
        let states = [
            UploadState::Open(UploadEncryption::None),
            UploadState::Open(UploadEncryption::SseC),
            UploadState::Open(UploadEncryption::SseS3),
            UploadState::Open(UploadEncryption::SseKms),
            UploadState::Completed,
            UploadState::Aborted,
        ];
        let events = [
            UploadEvent::UploadPart { sse_c: PartSseC::Absent },
            UploadEvent::UploadPart { sse_c: PartSseC::Matched },
            UploadEvent::UploadPart { sse_c: PartSseC::Mismatched },
            UploadEvent::ListParts,
            UploadEvent::Complete { sse_c: PartSseC::Absent },
            UploadEvent::Complete { sse_c: PartSseC::Matched },
            UploadEvent::Complete { sse_c: PartSseC::Mismatched },
            UploadEvent::Abort,
        ];
        let mut count = 0usize;
        for s in states {
            for e in events {
                let res = upload_step(s, e);
                match (s, e) {
                    (
                        UploadState::Open(enc @ (UploadEncryption::None | UploadEncryption::SseS3 | UploadEncryption::SseKms)),
                        UploadEvent::UploadPart { sse_c: PartSseC::Absent },
                    ) => {
                        assert_eq!(res, Ok(UploadState::Open(enc)));
                    }
                    (
                        UploadState::Open(UploadEncryption::None | UploadEncryption::SseS3 | UploadEncryption::SseKms),
                        UploadEvent::UploadPart { sse_c: PartSseC::Matched | PartSseC::Mismatched }
                        | UploadEvent::Complete { sse_c: PartSseC::Matched | PartSseC::Mismatched },
                    ) => {
                        assert_eq!(res, Err(SSE_C_UNEXPECTED));
                    }
                    (
                        UploadState::Open(UploadEncryption::None | UploadEncryption::SseS3 | UploadEncryption::SseKms),
                        UploadEvent::Complete { sse_c: PartSseC::Absent },
                    ) => {
                        assert_eq!(res, Ok(UploadState::Completed));
                    }
                    (UploadState::Open(UploadEncryption::SseC), UploadEvent::UploadPart { sse_c: PartSseC::Matched }) => {
                        assert_eq!(res, Ok(UploadState::Open(UploadEncryption::SseC)));
                    }
                    (UploadState::Open(UploadEncryption::SseC), UploadEvent::Complete { sse_c: PartSseC::Matched }) => {
                        assert_eq!(res, Ok(UploadState::Completed));
                    }
                    (
                        UploadState::Open(UploadEncryption::SseC),
                        UploadEvent::UploadPart { sse_c: PartSseC::Absent }
                        | UploadEvent::Complete { sse_c: PartSseC::Absent },
                    ) => {
                        assert_eq!(res, Err(SSE_C_REQUIRED));
                    }
                    (
                        UploadState::Open(UploadEncryption::SseC),
                        UploadEvent::UploadPart { sse_c: PartSseC::Mismatched }
                        | UploadEvent::Complete { sse_c: PartSseC::Mismatched },
                    ) => {
                        assert_eq!(res, Err(SSE_C_MISMATCH));
                    }
                    (UploadState::Open(enc), UploadEvent::ListParts) => {
                        assert_eq!(res, Ok(UploadState::Open(enc)));
                    }
                    (UploadState::Open(_), UploadEvent::Abort) => {
                        assert_eq!(res, Ok(UploadState::Aborted));
                    }
                    (UploadState::Completed, UploadEvent::Complete { .. }) => {
                        assert_eq!(res, Ok(UploadState::Completed));
                    }
                    (UploadState::Completed, _) | (UploadState::Aborted, _) => {
                        assert_eq!(res, Err(NO_SUCH_UPLOAD));
                    }
                }
                count += 1;
            }
        }
        assert_eq!(count, states.len() * events.len());
    }

    #[test]
    fn completed_upload_complete_is_idempotent() {
        let s = upload_step(
            UploadState::Open(UploadEncryption::None),
            UploadEvent::Complete { sse_c: PartSseC::Absent },
        )
        .unwrap();
        assert_eq!(s, UploadState::Completed);
        assert_eq!(
            upload_step(s, UploadEvent::Complete { sse_c: PartSseC::Absent }),
            Ok(UploadState::Completed)
        );
        assert_eq!(
            upload_step(s, UploadEvent::UploadPart { sse_c: PartSseC::Absent }),
            Err(NO_SUCH_UPLOAD)
        );
        assert_eq!(upload_step(s, UploadEvent::ListParts), Err(NO_SUCH_UPLOAD));
        assert_eq!(upload_step(s, UploadEvent::Abort), Err(NO_SUCH_UPLOAD));
    }
}

/// State of a streamed PUT's bounded hash-and-write pipeline (#170).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PipelineState {
    Filling,
    Draining,
    Failed,
    Done,
}

/// Event driving [`pipeline_step`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PipelineEvent {
    Frame,
    EndOfBody,
    Drained,
    HashError,
    WriteError,
    Disconnect,
    LengthMismatch,
}

pub const PIPELINE_TERMINAL: Refusal = Refusal {
    status: 400,
    code: "InvalidPipelineState",
    why: "streamed PUT pipeline is not in a valid state for this event",
};

/// Pure transition function for the streamed PUT hash/write pipeline (#170).
pub fn pipeline_step(state: PipelineState, event: PipelineEvent) -> Result<PipelineState, Refusal> {
    match (state, event) {
        (PipelineState::Filling, PipelineEvent::Frame) => Ok(PipelineState::Filling),
        (PipelineState::Filling, PipelineEvent::EndOfBody) => Ok(PipelineState::Draining),
        (PipelineState::Draining, PipelineEvent::Drained) => Ok(PipelineState::Done),
        (
            PipelineState::Filling | PipelineState::Draining,
            PipelineEvent::HashError
            | PipelineEvent::WriteError
            | PipelineEvent::Disconnect
            | PipelineEvent::LengthMismatch,
        ) => Ok(PipelineState::Failed),
        _ => Err(PIPELINE_TERMINAL),
    }
}

#[cfg(test)]
mod pipeline_tests {
    use super::*;

    #[test]
    fn pipeline_every_pair_is_decided() {
        let states = [
            PipelineState::Filling,
            PipelineState::Draining,
            PipelineState::Failed,
            PipelineState::Done,
        ];
        let events = [
            PipelineEvent::Frame,
            PipelineEvent::EndOfBody,
            PipelineEvent::Drained,
            PipelineEvent::HashError,
            PipelineEvent::WriteError,
            PipelineEvent::Disconnect,
            PipelineEvent::LengthMismatch,
        ];
        let mut count = 0usize;
        for s in states {
            for e in events {
                let res = pipeline_step(s, e);
                match (s, e) {
                    (PipelineState::Filling, PipelineEvent::Frame) => {
                        assert_eq!(res, Ok(PipelineState::Filling));
                    }
                    (PipelineState::Filling, PipelineEvent::EndOfBody) => {
                        assert_eq!(res, Ok(PipelineState::Draining));
                    }
                    (PipelineState::Draining, PipelineEvent::Drained) => {
                        assert_eq!(res, Ok(PipelineState::Done));
                    }
                    (
                        PipelineState::Filling | PipelineState::Draining,
                        PipelineEvent::HashError
                        | PipelineEvent::WriteError
                        | PipelineEvent::Disconnect
                        | PipelineEvent::LengthMismatch,
                    ) => {
                        assert_eq!(res, Ok(PipelineState::Failed));
                    }
                    (PipelineState::Filling, PipelineEvent::Drained)
                    | (PipelineState::Draining, PipelineEvent::Frame | PipelineEvent::EndOfBody)
                    | (PipelineState::Failed, _)
                    | (PipelineState::Done, _) => {
                        assert_eq!(res, Err(PIPELINE_TERMINAL));
                    }
                }
                count += 1;
            }
        }
        assert_eq!(count, states.len() * events.len());
    }
}


/// State of a streamed UploadPart's bounded hash-and-write pipeline (#57).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartPipelineState {
    Filling,
    Draining,
    Failed,
    Done,
}

/// Event driving [`part_pipeline_step`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartPipelineEvent {
    Frame,
    EndOfBody,
    Drained,
    HashError,
    WriteError,
    Disconnect,
    LengthMismatch,
}

pub const PART_PIPELINE_TERMINAL: Refusal = Refusal {
    status: 400,
    code: "InvalidPipelineState",
    why: "streamed UploadPart pipeline is not in a valid state for this event",
};

/// Pure transition function for the streamed UploadPart hash/write pipeline (#57).
pub fn part_pipeline_step(state: PartPipelineState, event: PartPipelineEvent) -> Result<PartPipelineState, Refusal> {
    match (state, event) {
        (PartPipelineState::Filling, PartPipelineEvent::Frame) => Ok(PartPipelineState::Filling),
        (PartPipelineState::Filling, PartPipelineEvent::EndOfBody) => Ok(PartPipelineState::Draining),
        (PartPipelineState::Draining, PartPipelineEvent::Drained) => Ok(PartPipelineState::Done),
        (
            PartPipelineState::Filling | PartPipelineState::Draining,
            PartPipelineEvent::HashError
            | PartPipelineEvent::WriteError
            | PartPipelineEvent::Disconnect
            | PartPipelineEvent::LengthMismatch,
        ) => Ok(PartPipelineState::Failed),
        _ => Err(PART_PIPELINE_TERMINAL),
    }
}

#[cfg(test)]
mod part_pipeline_tests {
    use super::*;

    #[test]
    fn part_pipeline_every_pair_is_decided() {
        let states = [
            PartPipelineState::Filling,
            PartPipelineState::Draining,
            PartPipelineState::Failed,
            PartPipelineState::Done,
        ];
        let events = [
            PartPipelineEvent::Frame,
            PartPipelineEvent::EndOfBody,
            PartPipelineEvent::Drained,
            PartPipelineEvent::HashError,
            PartPipelineEvent::WriteError,
            PartPipelineEvent::Disconnect,
            PartPipelineEvent::LengthMismatch,
        ];
        let mut count = 0usize;
        for s in states {
            for e in events {
                let res = part_pipeline_step(s, e);
                match (s, e) {
                    (PartPipelineState::Filling, PartPipelineEvent::Frame) => {
                        assert_eq!(res, Ok(PartPipelineState::Filling));
                    }
                    (PartPipelineState::Filling, PartPipelineEvent::EndOfBody) => {
                        assert_eq!(res, Ok(PartPipelineState::Draining));
                    }
                    (PartPipelineState::Draining, PartPipelineEvent::Drained) => {
                        assert_eq!(res, Ok(PartPipelineState::Done));
                    }
                    (
                        PartPipelineState::Filling | PartPipelineState::Draining,
                        PartPipelineEvent::HashError
                        | PartPipelineEvent::WriteError
                        | PartPipelineEvent::Disconnect
                        | PartPipelineEvent::LengthMismatch,
                    ) => {
                        assert_eq!(res, Ok(PartPipelineState::Failed));
                    }
                    (PartPipelineState::Filling, PartPipelineEvent::Drained)
                    | (PartPipelineState::Draining, PartPipelineEvent::Frame | PartPipelineEvent::EndOfBody)
                    | (PartPipelineState::Failed, _)
                    | (PartPipelineState::Done, _) => {
                        assert_eq!(res, Err(PART_PIPELINE_TERMINAL));
                    }
                }
                count += 1;
            }
        }
        assert_eq!(count, states.len() * events.len());
    }
}

/// Latest live `0x200` attribute update location for one `AttrGroup` on one object version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyAttrUpdate {
    pub group: crate::attrs::AttrGroup,
    pub created_at_ns: u64,
    pub vol_offset: u64,
    pub total_len: u64,
}

/// Base needle metadata plus any `0x200` attribute updates for one live object version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyObject {
    /// `0` for unversioned or `null` version; otherwise the version creation timestamp (`ts`).
    pub version_id: u64,
    pub created_at_ns: u64,
    pub vol_offset: u64,
    pub flags: u16,
    pub updates: Vec<KeyAttrUpdate>,
}

impl KeyObject {
    fn apply_update(&mut self, upd: KeyAttrUpdate) {
        if upd.created_at_ns <= self.created_at_ns {
            // Superseded by a newer base object write or copy.
            return;
        }
        if let Some(existing) = self.updates.iter_mut().find(|u| u.group == upd.group) {
            if (upd.created_at_ns, upd.vol_offset) > (existing.created_at_ns, existing.vol_offset) {
                *existing = upd;
            }
        } else {
            self.updates.push(upd);
        }
    }
}

/// One entry in a versioned key's history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyVersionEntry {
    Object(KeyObject),
    DeleteMarker {
        version_id: u64,
        vol_offset: u64,
    },
}

impl KeyVersionEntry {
    pub fn version_id(&self) -> u64 {
        match self {
            Self::Object(obj) => obj.version_id,
            Self::DeleteMarker { version_id, .. } => *version_id,
        }
    }
}

/// Live state of one object key (`ObjectVersions.tla`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyState {
    Absent,
    Unversioned(KeyObject),
    Versioned { versions: Vec<KeyVersionEntry> },
}

/// One durable log record affecting a key's state or attributes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyRecord {
    Object {
        versioned: bool,
        is_null: bool,
        created_at_ns: u64,
        vol_offset: u64,
        flags: u16,
    },
    Tombstone {
        versioned: bool,
        is_null: bool,
        created_at_ns: u64,
        vol_offset: u64,
    },
    VersionDelete {
        target_version_id: u64,
    },
    AttrUpdate {
        target_version_id: u64,
        group: crate::attrs::AttrGroup,
        created_at_ns: u64,
        vol_offset: u64,
        total_len: u64,
    },
}

fn upsert_version(versions: &mut Vec<KeyVersionEntry>, entry: KeyVersionEntry) {
    let vid = entry.version_id();
    if let Some(slot) = versions.iter_mut().find(|e| e.version_id() == vid) {
        *slot = entry;
    } else {
        versions.push(entry);
    }
}

/// Pure transition fold for the live state of one object key (#150 stage 2, #203).
///
/// Handles object puts, tombstones, version deletes, and `0x200` attribute updates.
/// Both request handlers (under per-key lock) and boot recovery fold records through this
/// function. Updating an absent key/version or a delete marker returns a refusal at request
/// time (`404 NoSuchKey` / `404 NoSuchVersion` / `405 MethodNotAllowed`) and is ignored and
/// counted during recovery replay so updates never resurrect deleted data.
pub fn key_step(state: KeyState, record: KeyRecord) -> Result<KeyState, Refusal> {
    match record {
        KeyRecord::Object {
            versioned,
            is_null,
            created_at_ns,
            vol_offset,
            flags,
        } => {
            if !versioned {
                let obj = KeyObject {
                    version_id: 0,
                    created_at_ns,
                    vol_offset,
                    flags,
                    updates: Vec::new(),
                };
                match state {
                    KeyState::Absent | KeyState::Unversioned(_) => Ok(KeyState::Unversioned(obj)),
                    KeyState::Versioned { mut versions } => {
                        // Decision #186 null replay: unversioned PUT against existing history updates the null version.
                        upsert_version(&mut versions, KeyVersionEntry::Object(obj));
                        Ok(KeyState::Versioned { versions })
                    }
                }
            } else {
                let vid = if is_null { 0 } else { created_at_ns };
                let entry = KeyVersionEntry::Object(KeyObject {
                    version_id: vid,
                    created_at_ns,
                    vol_offset,
                    flags,
                    updates: Vec::new(),
                });
                let mut versions = match state {
                    KeyState::Absent => Vec::new(),
                    KeyState::Unversioned(prev) => vec![KeyVersionEntry::Object(prev)],
                    KeyState::Versioned { versions } => versions,
                };
                upsert_version(&mut versions, entry);
                Ok(KeyState::Versioned { versions })
            }
        }
        KeyRecord::Tombstone {
            versioned,
            is_null,
            created_at_ns,
            vol_offset,
        } => {
            if !versioned {
                match state {
                    KeyState::Absent | KeyState::Unversioned(_) => Ok(KeyState::Absent),
                    KeyState::Versioned { mut versions } => {
                        versions.retain(|e| e.version_id() != 0);
                        if versions.is_empty() {
                            Ok(KeyState::Absent)
                        } else {
                            Ok(KeyState::Versioned { versions })
                        }
                    }
                }
            } else {
                let vid = if is_null { 0 } else { created_at_ns };
                let dm = KeyVersionEntry::DeleteMarker {
                    version_id: vid,
                    vol_offset,
                };
                let mut versions = match state {
                    KeyState::Absent => Vec::new(),
                    KeyState::Unversioned(prev) => vec![KeyVersionEntry::Object(prev)],
                    KeyState::Versioned { versions } => versions,
                };
                upsert_version(&mut versions, dm);
                Ok(KeyState::Versioned { versions })
            }
        }
        KeyRecord::VersionDelete { target_version_id } => match state {
            KeyState::Absent => Err(NO_SUCH_VERSION),
            KeyState::Unversioned(_) => {
                if target_version_id == 0 {
                    Ok(KeyState::Absent)
                } else {
                    Err(NO_SUCH_VERSION)
                }
            }
            KeyState::Versioned { mut versions } => {
                let before = versions.len();
                versions.retain(|e| e.version_id() != target_version_id);
                if versions.len() == before {
                    Err(NO_SUCH_VERSION)
                } else if versions.is_empty() {
                    Ok(KeyState::Absent)
                } else {
                    Ok(KeyState::Versioned { versions })
                }
            }
        },
        KeyRecord::AttrUpdate {
            target_version_id,
            group,
            created_at_ns,
            vol_offset,
            total_len,
        } => {
            let upd = KeyAttrUpdate {
                group,
                created_at_ns,
                vol_offset,
                total_len,
            };
            match state {
                KeyState::Absent => Err(NO_SUCH_KEY),
                KeyState::Unversioned(mut obj) => {
                    if target_version_id != 0 {
                        Err(NO_SUCH_VERSION)
                    } else {
                        obj.apply_update(upd);
                        Ok(KeyState::Unversioned(obj))
                    }
                }
                KeyState::Versioned { mut versions } => {
                    match versions.iter_mut().find(|e| e.version_id() == target_version_id) {
                        None => Err(NO_SUCH_VERSION),
                        Some(KeyVersionEntry::DeleteMarker { .. }) => Err(METHOD_NOT_ALLOWED_DELETE_MARKER),
                        Some(KeyVersionEntry::Object(obj)) => {
                            obj.apply_update(upd);
                            Ok(KeyState::Versioned { versions })
                        }
                    }
                }
            }
        }
    }
}

pub const SCRUB_ALREADY_CHECKED: Refusal = refuse_because(
    "ScrubAlreadyChecked",
    409,
    "needle was already checked or marked bad in this scrub pass",
);

/// Scrub state of one needle during a pass (`STATE_MACHINES.md`, #155).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScrubState {
    /// Not yet checked in the current pass.
    Unchecked,
    /// Header and payload CRCs matched in the current pass.
    Good,
    /// Header, key/attrs, or payload CRC failed in the current pass (or on a read).
    Bad,
}

/// Events driving [`scrub_step`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScrubEvent {
    /// A new scrub pass started: resets the needle to `Unchecked`.
    NewPass,
    /// Scrub verified header and payload CRCs as valid.
    VerifiedOk,
    /// Scrub or a read detected a CRC or integrity mismatch.
    Corrupted,
}

/// Pure transition function for needle scrub state (#155).
///
/// - `NewPass` resets any state to `Unchecked`.
/// - `Unchecked + VerifiedOk -> Good`; `Good` and `Bad` refuse `VerifiedOk` within the same pass.
/// - `Corrupted` moves `Unchecked | Good | Bad -> Bad`.
pub fn scrub_step(state: ScrubState, event: ScrubEvent) -> Result<ScrubState, Refusal> {
    match (state, event) {
        (_, ScrubEvent::NewPass) => Ok(ScrubState::Unchecked),
        (ScrubState::Unchecked, ScrubEvent::VerifiedOk) => Ok(ScrubState::Good),
        (ScrubState::Good | ScrubState::Bad, ScrubEvent::VerifiedOk) => Err(SCRUB_ALREADY_CHECKED),
        (_, ScrubEvent::Corrupted) => Ok(ScrubState::Bad),
    }
}

#[cfg(test)]
mod key_tests {
    use super::*;
    use crate::attrs::AttrGroup;

    fn base_obj(vid: u64, ts: u64, off: u64) -> KeyObject {
        KeyObject {
            version_id: vid,
            created_at_ns: ts,
            vol_offset: off,
            flags: 0x0001,
            updates: Vec::new(),
        }
    }

    #[test]
    fn key_every_pair_is_decided() {
        let states = [
            KeyState::Absent,
            KeyState::Unversioned(base_obj(0, 100, 1)),
            KeyState::Versioned { versions: Vec::new() },
            KeyState::Versioned {
                versions: vec![KeyVersionEntry::Object(base_obj(0, 100, 1))],
            },
            KeyState::Versioned {
                versions: vec![KeyVersionEntry::Object(base_obj(200, 200, 2))],
            },
            KeyState::Versioned {
                versions: vec![KeyVersionEntry::DeleteMarker {
                    version_id: 300,
                    vol_offset: 3,
                }],
            },
        ];

        let records = [
            KeyRecord::Object {
                versioned: false,
                is_null: false,
                created_at_ns: 400,
                vol_offset: 10,
                flags: 0x0401,
            },
            KeyRecord::Object {
                versioned: true,
                is_null: true,
                created_at_ns: 410,
                vol_offset: 11,
                flags: 0x0041,
            },
            KeyRecord::Object {
                versioned: true,
                is_null: false,
                created_at_ns: 420,
                vol_offset: 12,
                flags: 0x0041,
            },
            KeyRecord::Tombstone {
                versioned: false,
                is_null: false,
                created_at_ns: 430,
                vol_offset: 13,
            },
            KeyRecord::Tombstone {
                versioned: true,
                is_null: true,
                created_at_ns: 440,
                vol_offset: 14,
            },
            KeyRecord::Tombstone {
                versioned: true,
                is_null: false,
                created_at_ns: 450,
                vol_offset: 15,
            },
            KeyRecord::VersionDelete { target_version_id: 0 },
            KeyRecord::VersionDelete { target_version_id: 200 },
            KeyRecord::VersionDelete { target_version_id: 300 },
            KeyRecord::VersionDelete { target_version_id: 999 },
            KeyRecord::AttrUpdate {
                target_version_id: 0,
                group: AttrGroup::Tagging,
                created_at_ns: 500,
                vol_offset: 20,
                total_len: 512,
            },
            KeyRecord::AttrUpdate {
                target_version_id: 200,
                group: AttrGroup::StorageClass,
                created_at_ns: 510,
                vol_offset: 21,
                total_len: 512,
            },
            KeyRecord::AttrUpdate {
                target_version_id: 300,
                group: AttrGroup::Tagging,
                created_at_ns: 520,
                vol_offset: 22,
                total_len: 512,
            },
            KeyRecord::AttrUpdate {
                target_version_id: 999,
                group: AttrGroup::Acl,
                created_at_ns: 530,
                vol_offset: 23,
                total_len: 512,
            },
        ];

        let mut count = 0usize;
        for (si, state) in states.iter().enumerate() {
            for record in &records {
                let res = key_step(state.clone(), record.clone());
                match (si, record) {
                    (0, KeyRecord::AttrUpdate { .. }) => assert_eq!(res, Err(NO_SUCH_KEY)),
                    (_, KeyRecord::VersionDelete { target_version_id }) => {
                        let has = match state {
                            KeyState::Absent => false,
                            KeyState::Unversioned(_) => *target_version_id == 0,
                            KeyState::Versioned { versions } => {
                                versions.iter().any(|e| e.version_id() == *target_version_id)
                            }
                        };
                        assert_eq!(res.is_ok(), has);
                        if !has {
                            assert_eq!(res, Err(NO_SUCH_VERSION));
                        }
                    }
                    (_, KeyRecord::AttrUpdate { target_version_id, group, created_at_ns, .. }) => {
                        match state {
                            KeyState::Absent => assert_eq!(res, Err(NO_SUCH_KEY)),
                            KeyState::Unversioned(_) => {
                                if *target_version_id == 0 {
                                    let KeyState::Unversioned(obj) = res.unwrap() else {
                                        panic!("expected Unversioned");
                                    };
                                    assert_eq!(obj.updates.len(), 1);
                                    assert_eq!(obj.updates[0].group, *group);
                                    assert_eq!(obj.updates[0].created_at_ns, *created_at_ns);
                                } else {
                                    assert_eq!(res, Err(NO_SUCH_VERSION));
                                }
                            }
                            KeyState::Versioned { versions } => {
                                match versions.iter().find(|e| e.version_id() == *target_version_id) {
                                    None => assert_eq!(res, Err(NO_SUCH_VERSION)),
                                    Some(KeyVersionEntry::DeleteMarker { .. }) => {
                                        assert_eq!(res, Err(METHOD_NOT_ALLOWED_DELETE_MARKER))
                                    }
                                    Some(KeyVersionEntry::Object(_)) => {
                                        let KeyState::Versioned { versions: out } = res.unwrap() else {
                                            panic!("expected Versioned");
                                        };
                                        let KeyVersionEntry::Object(obj) = out
                                            .iter()
                                            .find(|e| e.version_id() == *target_version_id)
                                            .unwrap()
                                        else {
                                            panic!("expected Object");
                                        };
                                        assert!(obj.updates.iter().any(|u| u.group == *group && u.created_at_ns == *created_at_ns));
                                    }
                                }
                            }
                        }
                    }
                    (_, KeyRecord::Object { .. } | KeyRecord::Tombstone { .. }) => {
                        assert!(res.is_ok());
                    }
                }
                count += 1;
            }
        }
        assert_eq!(count, states.len() * records.len());
    }

    #[test]
    fn key_update_never_resurrects_or_hits_absent_version() {
        // Update against absent key refuses and does not resurrect.
        assert_eq!(
            key_step(
                KeyState::Absent,
                KeyRecord::AttrUpdate {
                    target_version_id: 0,
                    group: AttrGroup::Tagging,
                    created_at_ns: 100,
                    vol_offset: 1,
                    total_len: 512,
                },
            ),
            Err(NO_SUCH_KEY),
        );

        // Update whose created_at_ns <= base object ts is ignored as superseded by overwrite.
        let overwritten = KeyState::Unversioned(base_obj(0, 500, 10));
        let stale = key_step(
            overwritten.clone(),
            KeyRecord::AttrUpdate {
                target_version_id: 0,
                group: AttrGroup::StorageClass,
                created_at_ns: 400,
                vol_offset: 2,
                total_len: 512,
            },
        )
        .unwrap();
        assert_eq!(stale, overwritten);

        // Newest timestamp wins per group regardless of replay offset order (Decision 56).
        let s1 = key_step(
            overwritten,
            KeyRecord::AttrUpdate {
                target_version_id: 0,
                group: AttrGroup::StorageClass,
                created_at_ns: 700,
                vol_offset: 3,
                total_len: 512,
            },
        )
        .unwrap();
        let s2 = key_step(
            s1,
            KeyRecord::AttrUpdate {
                target_version_id: 0,
                group: AttrGroup::StorageClass,
                created_at_ns: 600,
                vol_offset: 99,
                total_len: 512,
            },
        )
        .unwrap();
        let KeyState::Unversioned(obj) = s2 else { panic!() };
        assert_eq!(obj.updates.len(), 1);
        assert_eq!(obj.updates[0].created_at_ns, 700);
        assert_eq!(obj.updates[0].vol_offset, 3);
    }
}

#[cfg(test)]
mod scrub_tests {
    use super::*;

    #[test]
    fn scrub_every_pair_is_decided() {
        use ScrubEvent::{Corrupted, NewPass, VerifiedOk};
        use ScrubState::{Bad, Good, Unchecked};
        let table = [
            (Unchecked, NewPass, Ok(Unchecked)),
            (Unchecked, VerifiedOk, Ok(Good)),
            (Unchecked, Corrupted, Ok(Bad)),
            (Good, NewPass, Ok(Unchecked)),
            (Good, VerifiedOk, Err(SCRUB_ALREADY_CHECKED)),
            (Good, Corrupted, Ok(Bad)),
            (Bad, NewPass, Ok(Unchecked)),
            (Bad, VerifiedOk, Err(SCRUB_ALREADY_CHECKED)),
            (Bad, Corrupted, Ok(Bad)),
        ];
        for (state, event, want) in table {
            assert_eq!(scrub_step(state, event), want, "{:?} + {:?}", state, event);
        }
        assert_eq!(table.len(), 3 * 3, "every state against every event");
    }
}

/// The `multipart/form-data` parser of POST object (#119): where it is in the body. The
/// parser in `server/src/form_upload.rs` finds delimiters and part headers and tells this
/// machine what it found; the machine decides the next state, or refuses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormState {
    /// Before the first delimiter.
    Preamble,
    /// Just after a delimiter: `\r\n` starts a part, `--` ends the body.
    AfterBoundary,
    PartHeaders,
    FieldBody,
    FileBody,
    /// After the closing delimiter: the rest is ignored.
    Epilogue,
}

/// What the parser found next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormInput {
    /// A delimiter line.
    Boundary,
    /// `\r\n` after a delimiter: another part follows.
    NextPart,
    /// `--` after a delimiter: the closing delimiter.
    Close,
    /// Part headers naming a field.
    FieldPart,
    /// Part headers naming the file.
    FilePart,
    /// Anything else after a delimiter.
    Malformed,
}

pub const FORM_MALFORMED: Refusal = refuse_because("MalformedPOSTRequest", 400, "malformed multipart/form-data POST request");
pub const FORM_NO_FILE: Refusal = refuse_because("InvalidArgument", 400, "POST requires a file part");

/// One step of the form parser. `file_seen`: the file part has started, so it must be the
/// last part (S3 ignores fields after the file; AwanFS refuses them so nothing after the
/// file can change what was stored).
pub fn form_step(state: FormState, input: FormInput, file_seen: bool) -> Result<FormState, Refusal> {
    use FormInput as I;
    use FormState as S;
    match (state, input) {
        (S::Epilogue, _) => Ok(S::Epilogue),
        (_, I::Malformed) => Err(FORM_MALFORMED),
        (S::Preamble | S::FieldBody | S::FileBody, I::Boundary) => Ok(S::AfterBoundary),
        (S::AfterBoundary, I::NextPart) if file_seen => Err(FORM_MALFORMED),
        (S::AfterBoundary, I::NextPart) => Ok(S::PartHeaders),
        (S::AfterBoundary, I::Close) if !file_seen => Err(FORM_NO_FILE),
        (S::AfterBoundary, I::Close) => Ok(S::Epilogue),
        (S::PartHeaders, I::FieldPart) => Ok(S::FieldBody),
        (S::PartHeaders, I::FilePart) => Ok(S::FileBody),
        _ => Err(FORM_MALFORMED),
    }
}

#[cfg(test)]
mod form_tests {
    use super::*;

    #[test]
    fn form_every_pair_is_decided() {
        use FormInput::*;
        use FormState::*;
        let states = [Preamble, AfterBoundary, PartHeaders, FieldBody, FileBody, Epilogue];
        let inputs = [Boundary, NextPart, Close, FieldPart, FilePart, Malformed];
        let m = Err(FORM_MALFORMED);
        let mut decided = 0;
        for &file_seen in &[false, true] {
            for &s in &states {
                for &i in &inputs {
                    let want = match (s, i) {
                        (Epilogue, _) => Ok(Epilogue),
                        (_, Malformed) => m,
                        (Preamble | FieldBody | FileBody, Boundary) => Ok(AfterBoundary),
                        (AfterBoundary, NextPart) => {
                            if file_seen {
                                m
                            } else {
                                Ok(PartHeaders)
                            }
                        }
                        (AfterBoundary, Close) => {
                            if file_seen {
                                Ok(Epilogue)
                            } else {
                                Err(FORM_NO_FILE)
                            }
                        }
                        (PartHeaders, FieldPart) => Ok(FieldBody),
                        (PartHeaders, FilePart) => Ok(FileBody),
                        _ => m,
                    };
                    assert_eq!(form_step(s, i, file_seen), want, "{:?} + {:?} (file seen: {})", s, i, file_seen);
                    decided += 1;
                }
            }
        }
        assert_eq!(decided, 2 * 6 * 6, "every state against every input, with and without the file");
    }

    #[test]
    fn form_nothing_follows_the_file_and_the_body_needs_one() {
        assert_eq!(form_step(FormState::AfterBoundary, FormInput::NextPart, true), Err(FORM_MALFORMED));
        assert_eq!(form_step(FormState::AfterBoundary, FormInput::Close, false), Err(FORM_NO_FILE));
        assert_eq!(form_step(FormState::AfterBoundary, FormInput::Close, true), Ok(FormState::Epilogue));
        assert_eq!(form_step(FormState::Epilogue, FormInput::Malformed, true), Ok(FormState::Epilogue), "the epilogue is ignored");
    }
}

/// Target evaluated by the bucket lifecycle sweeper (#118). Times are seconds since epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LifecycleTarget {
    UnversionedObject { created_sec: u64 },
    CurrentVersion { created_sec: u64 },
    CurrentDeleteMarker { created_sec: u64, sole_version: bool },
    NoncurrentVersion {
        noncurrent_since_sec: u64,
        newer_noncurrent_count: u32,
        is_marker: bool,
    },
    MultipartUpload { initiated_sec: u64 },
}

/// One action extracted from a matching enabled (or disabled) lifecycle rule (#118).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpiryRuleAction {
    Disabled,
    ExpireDays(u32),
    ExpireDate(u64),
    ExpiredObjectDeleteMarker(bool),
    NoncurrentExpiration {
        noncurrent_days: u32,
        newer_noncurrent_versions: Option<u32>,
    },
    AbortMultipart(u32),
}

/// Inputs to [`expiry_step`]: target facts, version lock state, current clock, day length, and
/// whether the forward wall-clock jump guard (`#800`) has frozen time-sensitive expirations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpiryFacts {
    pub target: LifecycleTarget,
    pub lock: Lock,
    pub now_sec: u64,
    pub day_seconds: u64,
    pub clock_frozen: bool,
}

/// Decision returned by [`expiry_step`]: the sweeper only executes this decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpiryAction {
    Keep,
    Expire,
    AddDeleteMarker,
    RemoveVersion,
    RemoveMarker,
    AbortUpload,
}

/// Pure lifecycle state transition for one object, version, delete marker, or upload (#118, #868).
pub fn expiry_step(facts: ExpiryFacts, actions: &[ExpiryRuleAction]) -> ExpiryAction {
    if facts.clock_frozen {
        return ExpiryAction::Keep;
    }
    let day = facts.day_seconds.max(1);
    let age_reached = |since: u64, days: u32| -> bool {
        facts.now_sec >= since.saturating_add(u64::from(days).saturating_mul(day))
    };

    match facts.target {
        LifecycleTarget::UnversionedObject { created_sec } => {
            if facts
                .lock
                .may_delete_with_clock(facts.now_sec, false, facts.clock_frozen)
                .is_err()
            {
                return ExpiryAction::Keep;
            }
            for &act in actions {
                match act {
                    ExpiryRuleAction::ExpireDays(d) if age_reached(created_sec, d) => {
                        return ExpiryAction::Expire;
                    }
                    ExpiryRuleAction::ExpireDate(dt) if facts.now_sec >= dt => {
                        return ExpiryAction::Expire;
                    }
                    _ => {}
                }
            }
            ExpiryAction::Keep
        }
        LifecycleTarget::CurrentVersion { created_sec } => {
            for &act in actions {
                match act {
                    ExpiryRuleAction::ExpireDays(d) if age_reached(created_sec, d) => {
                        return ExpiryAction::AddDeleteMarker;
                    }
                    ExpiryRuleAction::ExpireDate(dt) if facts.now_sec >= dt => {
                        return ExpiryAction::AddDeleteMarker;
                    }
                    _ => {}
                }
            }
            ExpiryAction::Keep
        }
        LifecycleTarget::CurrentDeleteMarker {
            created_sec,
            sole_version,
        } => {
            if !sole_version {
                return ExpiryAction::Keep;
            }
            for &act in actions {
                match act {
                    ExpiryRuleAction::ExpiredObjectDeleteMarker(true) => {
                        return ExpiryAction::RemoveMarker;
                    }
                    ExpiryRuleAction::ExpireDays(d) if age_reached(created_sec, d) => {
                        return ExpiryAction::RemoveMarker;
                    }
                    ExpiryRuleAction::ExpireDate(dt) if facts.now_sec >= dt => {
                        return ExpiryAction::RemoveMarker;
                    }
                    _ => {}
                }
            }
            ExpiryAction::Keep
        }
        LifecycleTarget::NoncurrentVersion {
            noncurrent_since_sec,
            newer_noncurrent_count,
            is_marker,
        } => {
            if !is_marker
                && facts
                    .lock
                    .may_delete_with_clock(facts.now_sec, false, facts.clock_frozen)
                    .is_err()
            {
                return ExpiryAction::Keep;
            }
            for &act in actions {
                if let ExpiryRuleAction::NoncurrentExpiration {
                    noncurrent_days,
                    newer_noncurrent_versions,
                } = act
                {
                    if !age_reached(noncurrent_since_sec, noncurrent_days) {
                        continue;
                    }
                    if let Some(keep_newer) = newer_noncurrent_versions {
                        if newer_noncurrent_count < keep_newer {
                            continue;
                        }
                    }
                    return if is_marker {
                        ExpiryAction::RemoveMarker
                    } else {
                        ExpiryAction::RemoveVersion
                    };
                }
            }
            ExpiryAction::Keep
        }
        LifecycleTarget::MultipartUpload { initiated_sec } => {
            for &act in actions {
                if let ExpiryRuleAction::AbortMultipart(days) = act {
                    if age_reached(initiated_sec, days) {
                        return ExpiryAction::AbortUpload;
                    }
                }
            }
            ExpiryAction::Keep
        }
    }
}

#[cfg(test)]
mod expiry_tests {
    use super::*;

    #[test]
    fn expiry_every_case_is_decided() {
        use ExpiryAction::*;
        use ExpiryRuleAction::*;
        use LifecycleTarget::*;

        let locks = [
            Lock::default(),
            Lock {
                retention: Some((RetentionMode::Governance, 2_000)),
                legal_hold: false,
            },
            Lock {
                retention: Some((RetentionMode::Governance, 500)),
                legal_hold: false,
            },
            Lock {
                retention: Some((RetentionMode::Compliance, 2_000)),
                legal_hold: false,
            },
            Lock {
                retention: None,
                legal_hold: true,
            },
        ];

        let targets = [
            UnversionedObject { created_sec: 100 },
            CurrentVersion { created_sec: 100 },
            CurrentDeleteMarker {
                created_sec: 100,
                sole_version: false,
            },
            CurrentDeleteMarker {
                created_sec: 100,
                sole_version: true,
            },
            NoncurrentVersion {
                noncurrent_since_sec: 100,
                newer_noncurrent_count: 1,
                is_marker: false,
            },
            NoncurrentVersion {
                noncurrent_since_sec: 100,
                newer_noncurrent_count: 3,
                is_marker: false,
            },
            NoncurrentVersion {
                noncurrent_since_sec: 100,
                newer_noncurrent_count: 1,
                is_marker: true,
            },
            NoncurrentVersion {
                noncurrent_since_sec: 100,
                newer_noncurrent_count: 3,
                is_marker: true,
            },
            MultipartUpload { initiated_sec: 100 },
        ];
        let rules = [
            Disabled,
            ExpireDays(1),
            ExpireDate(1_000),
            ExpireDate(2_000),
            ExpiredObjectDeleteMarker(false),
            ExpiredObjectDeleteMarker(true),
            NoncurrentExpiration {
                noncurrent_days: 1,
                newer_noncurrent_versions: None,
            },
            NoncurrentExpiration {
                noncurrent_days: 1,
                newer_noncurrent_versions: Some(2),
            },
            AbortMultipart(1),
        ];

        let mut decided = 0;
        for &clock_frozen in &[false, true] {
            for &now_sec in &[150u64, 1_000u64] {
                for &lock in &locks {
                    for &target in &targets {
                        for &rule in &rules {
                            let facts = ExpiryFacts {
                                target,
                                lock,
                                now_sec,
                                day_seconds: 100,
                                clock_frozen,
                            };
                            let got = expiry_step(facts, &[rule]);
                            let age_ok = now_sec >= 200;
                            let want = if clock_frozen {
                                Keep
                            } else {
                                match (target, rule) {
                                    (_, Disabled) => Keep,
                                    (UnversionedObject { .. }, ExpireDays(_)) if age_ok => {
                                        if lock.may_delete_with_clock(now_sec, false, false).is_err() {
                                            Keep
                                        } else {
                                            Expire
                                        }
                                    }
                                    (UnversionedObject { .. }, ExpireDate(dt)) if now_sec >= dt => {
                                        if lock.may_delete_with_clock(now_sec, false, false).is_err() {
                                            Keep
                                        } else {
                                            Expire
                                        }
                                    }
                                    (CurrentVersion { .. }, ExpireDays(_)) if age_ok => AddDeleteMarker,
                                    (CurrentVersion { .. }, ExpireDate(dt)) if now_sec >= dt => AddDeleteMarker,
                                    (CurrentDeleteMarker { sole_version: true, .. }, ExpiredObjectDeleteMarker(true)) => {
                                        RemoveMarker
                                    }
                                    (CurrentDeleteMarker { sole_version: true, .. }, ExpireDays(_)) if age_ok => {
                                        RemoveMarker
                                    }
                                    (CurrentDeleteMarker { sole_version: true, .. }, ExpireDate(dt)) if now_sec >= dt => {
                                        RemoveMarker
                                    }
                                    (
                                        NoncurrentVersion {
                                            newer_noncurrent_count,
                                            is_marker,
                                            ..
                                        },
                                        NoncurrentExpiration {
                                            newer_noncurrent_versions,
                                            ..
                                        },
                                    ) if age_ok => {
                                        if (!is_marker && lock.may_delete_with_clock(now_sec, false, false).is_err())
                                            || newer_noncurrent_versions.is_some_and(|n| newer_noncurrent_count < n)
                                        {
                                            Keep
                                        } else if is_marker {
                                            RemoveMarker
                                        } else {
                                            RemoveVersion
                                        }
                                    }
                                    (MultipartUpload { .. }, AbortMultipart(_)) if age_ok => AbortUpload,
                                    _ => Keep,
                                }
                            };
                            assert_eq!(
                                got, want,
                                "frozen={clock_frozen} now={now_sec} {target:?} + {rule:?} (lock={lock:?})"
                            );
                            decided += 1;
                        }
                    }
                }
            }
        }
        assert_eq!(decided, 2 * 2 * locks.len() * targets.len() * rules.len());
    }

    #[test]
    fn expiry_never_removes_locked_version() {
        let rules = [
            ExpiryRuleAction::ExpireDays(1),
            ExpiryRuleAction::ExpireDate(100),
            ExpiryRuleAction::NoncurrentExpiration {
                noncurrent_days: 1,
                newer_noncurrent_versions: None,
            },
        ];
        for lock in [
            Lock {
                retention: Some((RetentionMode::Governance, 2_000)),
                legal_hold: false,
            },
            Lock {
                retention: Some((RetentionMode::Compliance, 2_000)),
                legal_hold: false,
            },
            Lock {
                retention: None,
                legal_hold: true,
            },
        ] {
            assert_eq!(
                expiry_step(
                    ExpiryFacts {
                        target: LifecycleTarget::UnversionedObject { created_sec: 10 },
                        lock,
                        now_sec: 1_000,
                        day_seconds: 10,
                        clock_frozen: false,
                    },
                    &rules,
                ),
                ExpiryAction::Keep
            );
            assert_eq!(
                expiry_step(
                    ExpiryFacts {
                        target: LifecycleTarget::NoncurrentVersion {
                            noncurrent_since_sec: 10,
                            newer_noncurrent_count: 10,
                            is_marker: false,
                        },
                        lock,
                        now_sec: 1_000,
                        day_seconds: 10,
                        clock_frozen: false,
                    },
                    &rules,
                ),
                ExpiryAction::Keep
            );
            // Deleting current object adds a delete marker rather than deleting the locked version.
            assert_eq!(
                expiry_step(
                    ExpiryFacts {
                        target: LifecycleTarget::CurrentVersion { created_sec: 10 },
                        lock,
                        now_sec: 1_000,
                        day_seconds: 10,
                        clock_frozen: false,
                    },
                    &rules,
                ),
                ExpiryAction::AddDeleteMarker
            );
        }
    }

    #[test]
    fn expiry_respects_newer_noncurrent_and_sole_delete_marker() {
        let dm_rule = [
            ExpiryRuleAction::ExpiredObjectDeleteMarker(true),
            ExpiryRuleAction::ExpireDays(5),
        ];
        assert_eq!(
            expiry_step(
                ExpiryFacts {
                    target: LifecycleTarget::CurrentDeleteMarker {
                        created_sec: 100,
                        sole_version: false,
                    },
                    lock: Lock::default(),
                    now_sec: 1_000,
                    day_seconds: 10,
                    clock_frozen: false,
                },
                &dm_rule,
            ),
            ExpiryAction::Keep,
            "non-sole delete marker must stay"
        );
        assert_eq!(
            expiry_step(
                ExpiryFacts {
                    target: LifecycleTarget::CurrentDeleteMarker {
                        created_sec: 100,
                        sole_version: true,
                    },
                    lock: Lock::default(),
                    now_sec: 110,
                    day_seconds: 10,
                    clock_frozen: false,
                },
                &[ExpiryRuleAction::ExpireDays(5)],
            ),
            ExpiryAction::Keep,
            "sole marker waits for ExpireDays threshold"
        );
        assert_eq!(
            expiry_step(
                ExpiryFacts {
                    target: LifecycleTarget::CurrentDeleteMarker {
                        created_sec: 100,
                        sole_version: true,
                    },
                    lock: Lock::default(),
                    now_sec: 150,
                    day_seconds: 10,
                    clock_frozen: false,
                },
                &[ExpiryRuleAction::ExpireDays(5)],
            ),
            ExpiryAction::RemoveMarker
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Volume lifecycle (#539): which writes and which compaction steps a volume accepts.

/// Where a volume is in its life. Stored in `VolumeManager` as one atomic byte, so the check
/// on every write takes no lock; `VolumeManager::volume_event` applies `volume_step` to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VolumePhase {
    /// Takes new writes (opened, or the newest volume at boot).
    Active,
    /// Rolled over: a newer volume takes new writes; writers that already hold this one may
    /// still reserve here, and reads go on.
    Full,
    /// Compaction is about to list it: no reservation lands here any more.
    Sealed,
    /// Compaction is copying its live needles out.
    Compacting,
    /// Its live needles are copied and its files removed.
    Removed,
    /// A sync of it failed (#542): no new write lands here; reads go on, and compaction may
    /// copy its live needles out like a sealed volume's.
    Poisoned,
}

impl VolumePhase {
    pub const ALL: [VolumePhase; 6] = [
        VolumePhase::Active,
        VolumePhase::Full,
        VolumePhase::Sealed,
        VolumePhase::Compacting,
        VolumePhase::Removed,
        VolumePhase::Poisoned,
    ];

    pub const fn code(self) -> u8 {
        match self {
            VolumePhase::Active => 0,
            VolumePhase::Full => 1,
            VolumePhase::Sealed => 2,
            VolumePhase::Compacting => 3,
            VolumePhase::Removed => 4,
            VolumePhase::Poisoned => 5,
        }
    }

    pub const fn from_code(c: u8) -> Self {
        match c {
            1 => VolumePhase::Full,
            2 => VolumePhase::Sealed,
            3 => VolumePhase::Compacting,
            4 => VolumePhase::Removed,
            5 => VolumePhase::Poisoned,
            _ => VolumePhase::Active,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VolumeState {
    pub phase: VolumePhase,
    /// Writes that reserved an offset here and have not written their header yet
    /// (`writers_in_flight`). The counter changes without this function: only `CompactStart`
    /// reads it.
    pub in_flight: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VolumeEvent {
    /// The service opened a newer volume and made it the active one (`roll_volume`).
    Roll,
    /// A writer asks for an offset (`enter_write`, after counting itself in flight).
    Reserve,
    /// Compaction chose this volume (`seal`).
    Seal,
    /// Compaction is ready to list it.
    CompactStart,
    /// Its live needles are copied and synced, and it is dropped from the service.
    CompactDone,
    /// Copying stopped with an error: the next pass starts again.
    CompactFailed,
    /// A sync of this volume or its journal failed (#542).
    Poison,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VolumeAction {
    None,
    /// Drop the pooled write buffers and keep no buffer returned later (#527).
    RetireBuffers,
    /// A write still holds an offset here: leave the volume for the next pass.
    Busy,
}

pub const VOLUME_SEALED: Refusal = refuse_because("VolumeFull", 503, "the volume is sealed: use the active volume");
pub const VOLUME_ROLL_NOT_ACTIVE: Refusal = refuse_because("InternalError", 500, "only the active volume rolls over");
pub const VOLUME_SEAL_GONE: Refusal = refuse_because("InternalError", 500, "a volume being compacted or removed is not sealed again");
pub const VOLUME_COMPACT_NOT_SEALED: Refusal = refuse_because("InternalError", 500, "compaction lists only a sealed volume");
pub const VOLUME_NOT_COMPACTING: Refusal = refuse_because("InternalError", 500, "no compaction of this volume is running");

/// The volume lifecycle (#167, #527, #539). `Seal` is accepted from `Active` because a lone
/// `VolumeManager` does not know whether the service holds it as the active volume; the
/// service never compacts its active volume (`compact_oldest_volume` checks the id).
pub fn volume_step(state: VolumeState, event: VolumeEvent) -> Result<(VolumePhase, VolumeAction), Refusal> {
    use VolumePhase::*;
    match (state.phase, event) {
        (Active, VolumeEvent::Roll) => Ok((Full, VolumeAction::RetireBuffers)),
        (Poisoned, VolumeEvent::Roll) => Ok((Poisoned, VolumeAction::RetireBuffers)),
        (_, VolumeEvent::Roll) => Err(VOLUME_ROLL_NOT_ACTIVE),
        (Active | Full, VolumeEvent::Reserve) => Ok((state.phase, VolumeAction::None)),
        (_, VolumeEvent::Reserve) => Err(VOLUME_SEALED),
        (Active | Full | Sealed, VolumeEvent::Seal) => Ok((Sealed, VolumeAction::RetireBuffers)),
        (Poisoned, VolumeEvent::Seal) => Ok((Poisoned, VolumeAction::RetireBuffers)),
        (Compacting | Removed, VolumeEvent::Seal) => Err(VOLUME_SEAL_GONE),
        (Sealed | Poisoned, VolumeEvent::CompactStart) if state.in_flight > 0 => Ok((state.phase, VolumeAction::Busy)),
        (Sealed | Poisoned, VolumeEvent::CompactStart) => Ok((Compacting, VolumeAction::None)),
        (_, VolumeEvent::CompactStart) => Err(VOLUME_COMPACT_NOT_SEALED),
        (Compacting, VolumeEvent::CompactDone) => Ok((Removed, VolumeAction::None)),
        (Compacting, VolumeEvent::CompactFailed) => Ok((Sealed, VolumeAction::None)),
        (_, VolumeEvent::CompactDone | VolumeEvent::CompactFailed) => Err(VOLUME_NOT_COMPACTING),
        (Active | Full | Sealed, VolumeEvent::Poison) => Ok((Poisoned, VolumeAction::RetireBuffers)),
        (Compacting | Removed | Poisoned, VolumeEvent::Poison) => Ok((state.phase, VolumeAction::None)),
    }
}

#[cfg(test)]
mod volume_tests {
    use super::*;
    use VolumePhase::*;

    const EVENTS: [VolumeEvent; 7] = [
        VolumeEvent::Roll,
        VolumeEvent::Reserve,
        VolumeEvent::Seal,
        VolumeEvent::CompactStart,
        VolumeEvent::CompactDone,
        VolumeEvent::CompactFailed,
        VolumeEvent::Poison,
    ];

    /// Every (phase, in-flight, event) triple, against the table in `STATE_MACHINES.md`.
    #[test]
    fn volume_every_pair_is_decided() {
        for phase in VolumePhase::ALL {
            for in_flight in [0usize, 1, 3] {
                let s = VolumeState { phase, in_flight };
                for e in EVENTS {
                    let want: Result<(VolumePhase, VolumeAction), Refusal> = match (phase, e) {
                        (Active, VolumeEvent::Roll) => Ok((Full, VolumeAction::RetireBuffers)),
                        (Poisoned, VolumeEvent::Roll) => Ok((Poisoned, VolumeAction::RetireBuffers)),
                        (_, VolumeEvent::Roll) => Err(VOLUME_ROLL_NOT_ACTIVE),
                        (Active, VolumeEvent::Reserve) => Ok((Active, VolumeAction::None)),
                        (Full, VolumeEvent::Reserve) => Ok((Full, VolumeAction::None)),
                        (_, VolumeEvent::Reserve) => Err(VOLUME_SEALED),
                        (Active | Full | Sealed, VolumeEvent::Seal) => Ok((Sealed, VolumeAction::RetireBuffers)),
                        (Poisoned, VolumeEvent::Seal) => Ok((Poisoned, VolumeAction::RetireBuffers)),
                        (_, VolumeEvent::Seal) => Err(VOLUME_SEAL_GONE),
                        (Sealed | Poisoned, VolumeEvent::CompactStart) => {
                            if in_flight == 0 {
                                Ok((Compacting, VolumeAction::None))
                            } else {
                                Ok((phase, VolumeAction::Busy))
                            }
                        }
                        (Active | Full | Sealed, VolumeEvent::Poison) => Ok((Poisoned, VolumeAction::RetireBuffers)),
                        (_, VolumeEvent::Poison) => Ok((phase, VolumeAction::None)),
                        (_, VolumeEvent::CompactStart) => Err(VOLUME_COMPACT_NOT_SEALED),
                        (Compacting, VolumeEvent::CompactDone) => Ok((Removed, VolumeAction::None)),
                        (Compacting, VolumeEvent::CompactFailed) => Ok((Sealed, VolumeAction::None)),
                        (_, _) => Err(VOLUME_NOT_COMPACTING),
                    };
                    assert_eq!(volume_step(s, e), want, "{:?} {:?}", s, e);
                }
            }
        }
    }

    /// The rules compaction depends on (#167): no reservation is accepted once compaction has
    /// chosen the volume, and listing never starts while a write holds an offset.
    #[test]
    fn volume_no_write_lands_once_sealed_and_no_listing_with_writes_in_flight() {
        for phase in VolumePhase::ALL {
            for in_flight in [0usize, 2] {
                let s = VolumeState { phase, in_flight };
                let reserve = volume_step(s, VolumeEvent::Reserve);
                assert_eq!(reserve.is_ok(), matches!(phase, Active | Full), "{:?}", s);
                if let Ok((next, _)) = volume_step(s, VolumeEvent::CompactStart) {
                    assert!(next != Compacting || in_flight == 0, "listing with writes in flight: {:?}", s);
                }
            }
        }
        assert!(VolumePhase::ALL.iter().all(|p| VolumePhase::from_code(p.code()) == *p));
    }

    /// The path a volume takes: active, rolled over, sealed, busy once, compacting, a failed
    /// pass, compacting again, removed.
    #[test]
    fn volume_lifecycle_from_active_to_removed() {
        let at = |phase, in_flight| VolumeState { phase, in_flight };
        assert_eq!(volume_step(at(Active, 0), VolumeEvent::Roll), Ok((Full, VolumeAction::RetireBuffers)));
        assert_eq!(volume_step(at(Full, 1), VolumeEvent::Reserve), Ok((Full, VolumeAction::None)), "a writer that held it may still reserve");
        assert_eq!(volume_step(at(Full, 1), VolumeEvent::Seal), Ok((Sealed, VolumeAction::RetireBuffers)));
        assert_eq!(volume_step(at(Sealed, 1), VolumeEvent::CompactStart), Ok((Sealed, VolumeAction::Busy)));
        assert_eq!(volume_step(at(Sealed, 0), VolumeEvent::Seal), Ok((Sealed, VolumeAction::RetireBuffers)), "the next pass seals again");
        assert_eq!(volume_step(at(Sealed, 0), VolumeEvent::CompactStart), Ok((Compacting, VolumeAction::None)));
        assert_eq!(volume_step(at(Compacting, 0), VolumeEvent::CompactFailed), Ok((Sealed, VolumeAction::None)));
        assert_eq!(volume_step(at(Sealed, 0), VolumeEvent::CompactStart), Ok((Compacting, VolumeAction::None)));
        assert_eq!(volume_step(at(Compacting, 0), VolumeEvent::CompactDone), Ok((Removed, VolumeAction::None)));
        assert_eq!(volume_step(at(Removed, 0), VolumeEvent::Reserve), Err(VOLUME_SEALED));
    }

    /// #542: a failed sync poisons the volume. No new write lands in it, rolling over still
    /// retires its buffers, and compaction may take it once no write is in flight.
    #[test]
    fn volume_a_poisoned_volume_takes_no_writes_and_can_be_compacted() {
        let at = |phase, in_flight| VolumeState { phase, in_flight };
        for phase in [Active, Full, Sealed] {
            assert_eq!(volume_step(at(phase, 1), VolumeEvent::Poison), Ok((Poisoned, VolumeAction::RetireBuffers)));
        }
        assert_eq!(volume_step(at(Poisoned, 0), VolumeEvent::Reserve), Err(VOLUME_SEALED));
        assert_eq!(volume_step(at(Poisoned, 0), VolumeEvent::Roll), Ok((Poisoned, VolumeAction::RetireBuffers)));
        assert_eq!(volume_step(at(Poisoned, 2), VolumeEvent::CompactStart), Ok((Poisoned, VolumeAction::Busy)));
        assert_eq!(volume_step(at(Poisoned, 0), VolumeEvent::CompactStart), Ok((Compacting, VolumeAction::None)));
        assert_eq!(volume_step(at(Compacting, 0), VolumeEvent::Poison), Ok((Compacting, VolumeAction::None)));
    }
}

// ---------------------------------------------------------------------------------------------
// Durability of a write (#538): when `make_durable` answers, and who runs the shared sync.

/// What a writer asking for durability does, decided by the mode before any shared state is
/// read (so `Fast` and `Strict` take no lock).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DurabilityRoute {
    /// Answer now (`Fast`: the flusher syncs later).
    Done,
    /// Sync now, alone (`Strict`).
    SyncNow,
    /// Join the shared sync (`Group`): run `group_commit_step` under the sync-state lock.
    Shared,
}

pub fn durability_route(mode: crate::volume::Durability) -> DurabilityRoute {
    use crate::volume::Durability;
    match mode {
        Durability::Fast => DurabilityRoute::Done,
        Durability::Strict => DurabilityRoute::SyncNow,
        Durability::Group => DurabilityRoute::Shared,
    }
}

/// The shared sync of one volume.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SyncState {
    /// Every write with a sequence number up to this one is on stable storage.
    pub synced: u64,
    /// A writer is running the shared sync.
    pub syncing: bool,
    /// A sync of this volume failed (#542). After a failed `fsync` the kernel may have dropped
    /// the dirty pages and marked them clean, so a later sync can succeed without them: no
    /// write after `synced` is ever reported durable again.
    pub poisoned: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncEvent {
    /// A writer in `Group` mode asks for write `seq` to be durable (first ask, or again after
    /// being woken).
    Request { seq: u64 },
    /// A sync of the volume and the journal finished (any caller: the shared sync, `Strict`,
    /// the `Fast` flusher, `sync_now`). `target` is the last write sequence number read
    /// *before* the sync started.
    Synced { target: u64 },
    /// A sync failed. Nothing is marked durable.
    SyncFailed,
    /// The writer running the shared sync is done with it, whether it succeeded or failed.
    SyncerFinished,
    /// After its own sync (`Strict`), a writer asks whether write `seq` is durable. Changes
    /// nothing.
    Check { seq: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncAction {
    /// The write is durable: answer.
    Durable,
    /// Another writer is syncing: wait to be woken, then send `Request` again.
    Wait,
    /// Run the shared sync now, then send `Synced` or `SyncFailed`, then `SyncerFinished`.
    StartSync,
    /// Wake every waiting writer.
    WakeWaiters,
    /// The write is not durable and never will be in this volume: answer with an error.
    Failed,
    /// The first failed sync of this volume: poison the volume (`VolumeEvent::Poison`).
    Poison,
    /// Nothing to do.
    None,
}

/// Group commit (#29, #538). A failed sync poisons the volume (#542, owner decision
/// https://github.com/iskandarnorazli/Awanfs/issues/542#issuecomment-7233453361): writes
/// already durable stay so, every other writer of this volume is answered with an error, and
/// no later sync raises `synced`.
pub fn group_commit_step(state: SyncState, event: SyncEvent) -> (SyncState, SyncAction) {
    match event {
        SyncEvent::Request { seq } | SyncEvent::Check { seq } if seq <= state.synced => (state, SyncAction::Durable),
        SyncEvent::Request { .. } | SyncEvent::Check { .. } if state.poisoned => (state, SyncAction::Failed),
        SyncEvent::Check { .. } => (state, SyncAction::Failed),
        SyncEvent::Request { .. } if state.syncing => (state, SyncAction::Wait),
        SyncEvent::Request { .. } => (SyncState { syncing: true, ..state }, SyncAction::StartSync),
        SyncEvent::Synced { .. } if state.poisoned => (state, SyncAction::None),
        SyncEvent::Synced { target } => (SyncState { synced: state.synced.max(target), ..state }, SyncAction::None),
        SyncEvent::SyncFailed if state.poisoned => (state, SyncAction::None),
        SyncEvent::SyncFailed => (SyncState { poisoned: true, ..state }, SyncAction::Poison),
        SyncEvent::SyncerFinished => (SyncState { syncing: false, ..state }, SyncAction::WakeWaiters),
    }
}

/// Writers waiting on a volume's shared sync, and the one elected to run the next sync (#557,
/// #601). `waiting` holds `(seq, id)`; an elected writer has been taken out of `waiting` and
/// woken, and runs the next sync unless its own write turns out durable first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WaiterSet {
    pub waiting: Vec<(u64, u64)>,
    pub elected: Option<u64>,
}

/// What `group_commit_step` answered a waiter's `Request`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PollOutcome {
    Durable,
    Failed,
    StartSync,
    Wait,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaiterEvent {
    /// The shared sync finished (`SyncAction::WakeWaiters`); `synced` and `poisoned` are the
    /// sync state after it.
    SyncFinished { synced: u64, poisoned: bool },
    /// Waiter `id` (write `seq`) polled and got `outcome`; `syncing` and `poisoned` are the
    /// sync state after its `Request`.
    Polled { id: u64, seq: u64, outcome: PollOutcome, syncing: bool, poisoned: bool },
    /// Waiter `id` was dropped before it was answered.
    Cancelled { id: u64, syncing: bool, poisoned: bool },
}

/// The new waiter set, and the waiters to wake.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaiterPlan {
    pub waiters: WaiterSet,
    pub wake: Vec<u64>,
}

/// Takes the oldest waiting writer (smallest `(seq, id)`) out of `waiting`, elects it and wakes it.
fn elect_next(w: &mut WaiterSet, wake: &mut Vec<u64>) {
    if let Some(idx) = w.waiting.iter().enumerate().min_by_key(|(_, k)| **k).map(|(i, _)| i) {
        let (_, id) = w.waiting.swap_remove(idx);
        w.elected = Some(id);
        wake.push(id);
    }
}

/// Who is woken and who runs the next shared sync (#601). Pure: `volume.rs` keeps the wakers and
/// carries out the plan under the sync lock.
/// - A finished sync wakes every waiter it covered and elects the oldest of the rest; a poisoned
///   volume wakes everyone and elects no one (they all get `Failed`).
/// - An elected writer whose own write turned out durable hands the turn to the next waiter, unless
///   a sync is running (it will wake them) or the volume is poisoned.
/// - A dropped elected writer hands the turn on the same way, so no waiter is stranded.
pub fn waiter_step(set: &WaiterSet, event: WaiterEvent) -> WaiterPlan {
    let mut w = set.clone();
    let mut wake = Vec::new();
    match event {
        WaiterEvent::SyncFinished { poisoned: true, .. } => {
            w.elected = None;
            wake.extend(w.waiting.drain(..).map(|(_, id)| id));
        }
        WaiterEvent::SyncFinished { synced, poisoned: false } => {
            w.waiting.retain(|&(seq, id)| {
                if seq <= synced {
                    wake.push(id);
                    false
                } else {
                    true
                }
            });
            w.elected = None;
            elect_next(&mut w, &mut wake);
        }
        WaiterEvent::Polled { id, seq, outcome, syncing, poisoned } => {
            let was_elected = w.elected == Some(id);
            if was_elected {
                w.elected = None;
            }
            match outcome {
                PollOutcome::Wait => {
                    if !w.waiting.iter().any(|&(_, i)| i == id) {
                        w.waiting.push((seq, id));
                    }
                }
                PollOutcome::Durable => {
                    w.waiting.retain(|&(_, i)| i != id);
                    if was_elected && !syncing && !poisoned {
                        elect_next(&mut w, &mut wake);
                    }
                }
                PollOutcome::Failed | PollOutcome::StartSync => w.waiting.retain(|&(_, i)| i != id),
            }
        }
        WaiterEvent::Cancelled { id, syncing, poisoned } => {
            w.waiting.retain(|&(_, i)| i != id);
            if w.elected == Some(id) {
                w.elected = None;
                if !syncing && !poisoned {
                    elect_next(&mut w, &mut wake);
                }
            }
        }
    }
    WaiterPlan { waiters: w, wake }
}


#[cfg(test)]
mod durability_tests {
    use super::*;
    use crate::volume::Durability;

    fn states() -> Vec<SyncState> {
        let mut out = Vec::new();
        for synced in [0u64, 4, 5, 6] {
            for syncing in [false, true] {
                for poisoned in [false, true] {
                    out.push(SyncState { synced, syncing, poisoned });
                }
            }
        }
        out
    }

    fn events() -> Vec<SyncEvent> {
        vec![
            SyncEvent::Request { seq: 5 },
            SyncEvent::Synced { target: 3 },
            SyncEvent::Synced { target: 5 },
            SyncEvent::Synced { target: 9 },
            SyncEvent::SyncFailed,
            SyncEvent::SyncerFinished,
            SyncEvent::Check { seq: 5 },
        ]
    }

    #[test]
    fn durability_route_every_mode_is_decided() {
        assert_eq!(durability_route(Durability::Fast), DurabilityRoute::Done);
        assert_eq!(durability_route(Durability::Strict), DurabilityRoute::SyncNow);
        assert_eq!(durability_route(Durability::Group), DurabilityRoute::Shared);
    }

    /// Every (state, event) pair, against the table in `STATE_MACHINES.md`.
    #[test]
    fn group_commit_every_pair_is_decided() {
        for s in states() {
            for e in events() {
                let (n, a) = group_commit_step(s, e);
                let want = match e {
                    SyncEvent::Request { seq } => {
                        if seq <= s.synced {
                            (s, SyncAction::Durable)
                        } else if s.poisoned {
                            (s, SyncAction::Failed)
                        } else if s.syncing {
                            (s, SyncAction::Wait)
                        } else {
                            (SyncState { syncing: true, ..s }, SyncAction::StartSync)
                        }
                    }
                    SyncEvent::Check { seq } => (s, if seq <= s.synced { SyncAction::Durable } else { SyncAction::Failed }),
                    SyncEvent::Synced { target } if !s.poisoned => (SyncState { synced: s.synced.max(target), ..s }, SyncAction::None),
                    SyncEvent::Synced { .. } => (s, SyncAction::None),
                    SyncEvent::SyncFailed if !s.poisoned => (SyncState { poisoned: true, ..s }, SyncAction::Poison),
                    SyncEvent::SyncFailed => (s, SyncAction::None),
                    SyncEvent::SyncerFinished => (SyncState { syncing: false, ..s }, SyncAction::WakeWaiters),
                };
                assert_eq!((n, a), want, "state {:?} event {:?}", s, e);
            }
        }
    }

    /// Properties that hold whatever the pair: `synced` never goes down, only `Synced` raises
    /// it, and only `Request` with nothing running starts a sync.
    #[test]
    fn group_commit_synced_only_rises_and_one_syncer_at_a_time() {
        for s in states() {
            for e in events() {
                let (n, a) = group_commit_step(s, e);
                assert!(n.synced >= s.synced, "{:?} {:?}", s, e);
                if !matches!(e, SyncEvent::Synced { .. }) || s.poisoned {
                    assert_eq!(n.synced, s.synced, "only a finished sync of a healthy volume marks writes durable: {:?} {:?}", s, e);
                }
                assert!(n.poisoned || !s.poisoned, "a poisoned volume stays poisoned: {:?} {:?}", s, e);
                if a == SyncAction::StartSync {
                    assert!(!s.syncing && n.syncing, "a second syncer: {:?} {:?}", s, e);
                }
                if a == SyncAction::Durable {
                    assert!(matches!(e, SyncEvent::Request { seq } | SyncEvent::Check { seq } if seq <= s.synced));
                }
            }
        }
    }

    /// #542: a failed sync poisons the volume. The writer that waited is answered with an
    /// error instead of starting a new sync, a later successful sync (compaction's) marks
    /// nothing, and writes durable before the failure stay durable.
    #[test]
    fn group_commit_a_failed_sync_poisons_the_volume() {
        let s = SyncState { synced: 1, ..SyncState::default() };
        let (s, a) = group_commit_step(s, SyncEvent::Request { seq: 2 });
        assert_eq!(a, SyncAction::StartSync);
        let (s, a) = group_commit_step(s, SyncEvent::Request { seq: 3 });
        assert_eq!(a, SyncAction::Wait);
        let (s, a) = group_commit_step(s, SyncEvent::SyncFailed);
        assert_eq!(a, SyncAction::Poison);
        let (s, a) = group_commit_step(s, SyncEvent::SyncerFinished);
        assert_eq!(a, SyncAction::WakeWaiters);
        assert_eq!(group_commit_step(s, SyncEvent::Request { seq: 3 }).1, SyncAction::Failed, "the woken writer is not told its write is durable");
        assert_eq!(group_commit_step(s, SyncEvent::Request { seq: 2 }).1, SyncAction::Failed);
        let (s, _) = group_commit_step(s, SyncEvent::Synced { target: 9 });
        assert_eq!(s.synced, 1, "a later sync that succeeds marks nothing");
        assert_eq!(group_commit_step(s, SyncEvent::Request { seq: 1 }).1, SyncAction::Durable, "what was durable stays durable");
        assert_eq!(group_commit_step(s, SyncEvent::Check { seq: 3 }).1, SyncAction::Failed, "Strict: same rule");
        assert_eq!(group_commit_step(s, SyncEvent::SyncFailed), (s, SyncAction::None), "poisoned once");
    }

    fn waiter_sets() -> Vec<WaiterSet> {
        // Writer 1 is "self" in the events below; 3 and 4 are other waiters; 2 is another elected writer.
        let waiting_options: [&[(u64, u64)]; 4] = [&[], &[(5, 3)], &[(5, 3), (9, 4)], &[(5, 1), (9, 4)]];
        let mut out = Vec::new();
        for waiting in waiting_options {
            for elected in [None, Some(1), Some(2)] {
                if elected.is_some_and(|e| waiting.iter().any(|&(_, i)| i == e)) {
                    continue; // an elected writer is never also waiting
                }
                out.push(WaiterSet { waiting: waiting.to_vec(), elected });
            }
        }
        out
    }

    fn waiter_events() -> Vec<WaiterEvent> {
        let mut out = Vec::new();
        for poisoned in [false, true] {
            for synced in [0u64, 5, 9] {
                out.push(WaiterEvent::SyncFinished { synced, poisoned });
            }
            for syncing in [false, true] {
                for outcome in [PollOutcome::Durable, PollOutcome::Failed, PollOutcome::StartSync, PollOutcome::Wait] {
                    out.push(WaiterEvent::Polled { id: 1, seq: 5, outcome, syncing, poisoned });
                }
                for id in [1, 2, 3] {
                    out.push(WaiterEvent::Cancelled { id, syncing, poisoned });
                }
            }
        }
        out
    }

    #[test]
    fn waiter_election_every_pair_is_decided() {
        for set in waiter_sets() {
            for ev in waiter_events() {
                let plan = waiter_step(&set, ev);
                let w = &plan.waiters;
                let ctx = format!("{:?} + {:?} -> {:?}", set, ev, plan);
                // At most one elected, never also waiting, and woken at most once.
                if let Some(e) = w.elected {
                    assert!(!w.waiting.iter().any(|&(_, i)| i == e), "elected is waiting: {}", ctx);
                    assert!(plan.wake.contains(&e) || set.elected == Some(e), "a new elected writer is woken: {}", ctx);
                }
                let mut woken = plan.wake.clone();
                woken.sort();
                woken.dedup();
                assert_eq!(woken.len(), plan.wake.len(), "a waiter woken twice: {}", ctx);
                // Only waiting writers are woken, and a woken writer leaves `waiting`.
                for id in &plan.wake {
                    assert!(set.waiting.iter().any(|&(_, i)| i == *id), "woke a writer that was not waiting: {}", ctx);
                    assert!(!w.waiting.iter().any(|&(_, i)| i == *id), "a woken writer is still waiting: {}", ctx);
                }
                match ev {
                    WaiterEvent::SyncFinished { poisoned: true, .. } => {
                        assert!(w.waiting.is_empty() && w.elected.is_none(), "poison wakes everyone: {}", ctx);
                    }
                    WaiterEvent::SyncFinished { synced, poisoned: false } => {
                        assert!(w.waiting.iter().all(|&(seq, _)| seq > synced), "a covered waiter left waiting: {}", ctx);
                        assert!(w.waiting.is_empty() || w.elected.is_some(), "waiters left with nobody elected: {}", ctx);
                        let covered = set.waiting.iter().filter(|&&(seq, _)| seq <= synced).count();
                        assert!(plan.wake.len() <= covered + 1, "woke more than the covered waiters and one syncer: {}", ctx);
                    }
                    WaiterEvent::Polled { id, outcome, syncing, poisoned, .. } => {
                        assert_ne!(w.elected, Some(id), "a writer that polled is no longer elected: {}", ctx);
                        let waits = w.waiting.iter().any(|&(_, i)| i == id);
                        assert_eq!(waits, outcome == PollOutcome::Wait, "{}", ctx);
                        if set.elected == Some(id) && outcome == PollOutcome::Durable && !syncing && !poisoned {
                            assert!(w.waiting.is_empty() || w.elected.is_some(), "an answered elected writer stranded the rest: {}", ctx);
                        }
                    }
                    WaiterEvent::Cancelled { id, syncing, poisoned } => {
                        assert!(!w.waiting.iter().any(|&(_, i)| i == id) && w.elected != Some(id), "{}", ctx);
                        if set.elected == Some(id) && !syncing && !poisoned {
                            assert!(w.waiting.is_empty() || w.elected.is_some(), "a dropped elected writer stranded the rest: {}", ctx);
                        } else {
                            assert!(plan.wake.is_empty(), "a cancel that hands nothing on wakes nobody: {}", ctx);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn waiter_election_wakes_only_covered_and_the_oldest_next() {
        let set = WaiterSet { waiting: vec![(9, 4), (5, 3), (7, 5)], elected: None };
        let plan = waiter_step(&set, WaiterEvent::SyncFinished { synced: 5, poisoned: false });
        assert_eq!(plan.wake, vec![3, 5]);
        assert_eq!(plan.waiters, WaiterSet { waiting: vec![(9, 4)], elected: Some(5) });
    }
}

// ---------------------------------------------------------------------------------------------
// AWS chunked framing decoder (#868, aws_chunked.rs)

pub const CHUNKED_MALFORMED: Refusal =
    refuse_because("MalformedChunkHeader", 400, "unexpected framing byte or chunk header");
pub const CHUNKED_INVALID_REQUEST: Refusal =
    refuse_because("InvalidRequest", 400, "invalid aws-chunked trailer or trailing data");
pub const CHUNKED_INCOMPLETE_BODY: Refusal =
    refuse_because("IncompleteBody", 400, "aws-chunked body ended before terminal trailer");

/// Framing state of `aws_chunked::ChunkedDecoder` (#868).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChunkedPhase {
    Header,
    Data { left: usize },
    DataEnd { seen: u8 },
    Trailers,
    TrailerPostBlank,
    TrailerEnd { seen: u8 },
    Done,
}

/// Framing events delivered to [`chunked_step`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChunkedEvent {
    NonZeroHeader { size: usize },
    ZeroHeader,
    DataBytes { count: usize },
    Cr,
    Lf,
    TrailerHeaderLine,
    BlankTrailerLine { last_bare_lf: bool },
    TrailerSignatureLine,
    UnexpectedByte,
    Finish,
}

/// Pure transition function for `aws-chunked` framing (`aws_chunked.rs`, #868).
pub fn chunked_step(state: ChunkedPhase, event: ChunkedEvent) -> Result<ChunkedPhase, Refusal> {
    use ChunkedEvent::*;
    use ChunkedPhase::*;
    match (state, event) {
        (Done, Finish) => Ok(Done),
        (Done, _) => Err(CHUNKED_INVALID_REQUEST),
        (_, Finish) => Err(CHUNKED_INCOMPLETE_BODY),
        (Header, NonZeroHeader { size }) if size > 0 => Ok(Data { left: size }),
        (Header, ZeroHeader) => Ok(Trailers),
        (Header, _) => Err(CHUNKED_MALFORMED),
        (Data { left }, DataBytes { count }) if count > 0 && count <= left => {
            if count == left {
                Ok(DataEnd { seen: 0 })
            } else {
                Ok(Data { left: left - count })
            }
        }
        (Data { .. }, _) => Err(CHUNKED_MALFORMED),
        (DataEnd { seen: 0 }, Cr) => Ok(DataEnd { seen: 1 }),
        (DataEnd { seen: 1 }, Lf) => Ok(Header),
        (DataEnd { .. }, _) => Err(CHUNKED_MALFORMED),
        (Trailers, TrailerHeaderLine) => Ok(Trailers),
        (Trailers, BlankTrailerLine { last_bare_lf: true }) => Ok(TrailerPostBlank),
        (Trailers, BlankTrailerLine { last_bare_lf: false }) => Ok(Done),
        (Trailers, _) => Err(CHUNKED_INVALID_REQUEST),
        (TrailerPostBlank, BlankTrailerLine { .. }) => Ok(Done),
        (TrailerPostBlank, TrailerSignatureLine) => Ok(TrailerEnd { seen: 0 }),
        (TrailerPostBlank, _) => Err(CHUNKED_INVALID_REQUEST),
        (TrailerEnd { seen: 0 }, Cr) => Ok(TrailerEnd { seen: 1 }),
        (TrailerEnd { seen: 1 }, Lf) => Ok(Done),
        (TrailerEnd { .. }, _) => Err(CHUNKED_INVALID_REQUEST),
    }
}

// ---------------------------------------------------------------------------------------------
// Intra-cluster gossip peer liveness (#868, cluster/gossip.rs)

/// Peer liveness status tracked by `cluster::gossip::ClusterMembership` (#868).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GossipNodeStatus {
    Healthy,
    Degraded,
    Dead,
}

/// Peer heartbeat and missed-interval events for [`gossip_health_step`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GossipEvent {
    HeartbeatReceived,
    MissedIntervals(u32),
}

/// Pure liveness transition for a gossip peer (`cluster/gossip.rs`, #868):
/// `>= 6` missed intervals -> `Dead`, `>= 3` -> `Degraded`, `< 3` or heartbeat -> `Healthy`.
pub fn gossip_health_step(_state: GossipNodeStatus, event: GossipEvent) -> GossipNodeStatus {
    match event {
        GossipEvent::HeartbeatReceived => GossipNodeStatus::Healthy,
        GossipEvent::MissedIntervals(missed) if missed >= 6 => GossipNodeStatus::Dead,
        GossipEvent::MissedIntervals(missed) if missed >= 3 => GossipNodeStatus::Degraded,
        GossipEvent::MissedIntervals(_) => GossipNodeStatus::Healthy,
    }
}

// ---------------------------------------------------------------------------------------------
// VersionStore per-key version list transition (#868, versions.rs)

/// Classification of a key's current version list relative to an incoming `versions::Event`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionListPresence {
    Empty,
    HasSameTsNull,
    HasNewerNull,
    HasOlderOrEqualNull,
    HasNonNullOnly,
}

/// Event applied to one key's version list in `versions::VersionStore`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionListEvent {
    PutNull,
    PutVersioned,
    RemovePresent,
    RemoveAbsent,
}

/// Mutation action decided by [`version_list_step`] for `versions::VersionStore::apply`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionListAction {
    OverwriteAtMatch,
    DiscardIncoming,
    ReplaceNullAndInsert,
    InsertByTimestamp,
    RemoveAtMatch,
    NoOp,
}

/// Pure version-list transition for `versions::VersionStore::apply` (#868).
pub fn version_list_step(
    presence: VersionListPresence,
    event: VersionListEvent,
) -> VersionListAction {
    use VersionListAction::*;
    use VersionListEvent::*;
    use VersionListPresence::*;
    match (presence, event) {
        (_, RemovePresent) => RemoveAtMatch,
        (_, RemoveAbsent) => NoOp,
        (HasSameTsNull, PutNull | PutVersioned) => OverwriteAtMatch,
        (HasNewerNull, PutNull) => DiscardIncoming,
        (HasOlderOrEqualNull, PutNull) => ReplaceNullAndInsert,
        (Empty | HasNonNullOnly, PutNull) => InsertByTimestamp,
        (Empty | HasNewerNull | HasOlderOrEqualNull | HasNonNullOnly, PutVersioned) => {
            InsertByTimestamp
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Pool drive health (#868, pool.rs)

/// Operational availability state of one JBOD/EC drive slot (`pool.rs`, #868).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriveHealth {
    Online,
    Offline,
}

/// Administrative and filesystem probe events for [`drive_health_step`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriveHealthEvent {
    MarkOffline,
    MarkOnline,
    ProbeDirPresent,
    ProbeDirMissing,
}

/// Pure drive-slot health transition (`pool.rs`, #868).
pub fn drive_health_step(state: DriveHealth, event: DriveHealthEvent) -> DriveHealth {
    match (state, event) {
        (_, DriveHealthEvent::MarkOffline) => DriveHealth::Offline,
        (_, DriveHealthEvent::MarkOnline) => DriveHealth::Online,
        (DriveHealth::Online, DriveHealthEvent::ProbeDirPresent) => DriveHealth::Online,
        (DriveHealth::Online, DriveHealthEvent::ProbeDirMissing) => DriveHealth::Offline,
        (DriveHealth::Offline, DriveHealthEvent::ProbeDirPresent | DriveHealthEvent::ProbeDirMissing) => {
            DriveHealth::Offline
        }
    }
}

/// Lifecycle phase of one single-flight read-coalescing entry (`server/src/coalesce.rs`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SingleFlightPhase {
    Absent,
    InFlight,
}

/// Event driving a single-flight coalescing slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SingleFlightEvent {
    Enter,
    LeaderFinished,
    LeaderCancelled,
}

/// Action taken by the coalescing coordinator on a [`SingleFlightEvent`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SingleFlightAction {
    BecomeLeader,
    SubscribeFollower,
    CompleteAndBroadcast,
    CleanupOnCancel,
    NoOp,
}

/// Pure transition function for single-flight read coalescing (`server/src/coalesce.rs`).
pub fn single_flight_step(
    state: SingleFlightPhase,
    event: SingleFlightEvent,
) -> (SingleFlightPhase, SingleFlightAction) {
    match (state, event) {
        (SingleFlightPhase::Absent, SingleFlightEvent::Enter) => {
            (SingleFlightPhase::InFlight, SingleFlightAction::BecomeLeader)
        }
        (SingleFlightPhase::InFlight, SingleFlightEvent::Enter) => {
            (SingleFlightPhase::InFlight, SingleFlightAction::SubscribeFollower)
        }
        (SingleFlightPhase::InFlight, SingleFlightEvent::LeaderFinished) => {
            (SingleFlightPhase::Absent, SingleFlightAction::CompleteAndBroadcast)
        }
        (SingleFlightPhase::InFlight, SingleFlightEvent::LeaderCancelled) => {
            (SingleFlightPhase::Absent, SingleFlightAction::CleanupOnCancel)
        }
        (SingleFlightPhase::Absent, SingleFlightEvent::LeaderFinished)
        | (SingleFlightPhase::Absent, SingleFlightEvent::LeaderCancelled) => {
            (SingleFlightPhase::Absent, SingleFlightAction::NoOp)
        }
    }
}

/// Lifecycle state of one cached plaintext DEK lease in `DekLeaseCache` (#899).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KmsLeaseState {
    Absent,
    Valid { expires_mono_ns: u64, epoch: u64 },
}

/// Event driving one [`KmsLeaseState`] transition (#899).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KmsLeaseEvent {
    Insert {
        now_mono_ns: u64,
        ttl_ns: u64,
        captured_epoch: u64,
        current_epoch: u64,
    },
    Lookup {
        now_mono_ns: u64,
        current_epoch: u64,
    },
    Sweep {
        now_mono_ns: u64,
        current_epoch: u64,
    },
    RevokeKey,
    Clear,
}

/// Action returned by [`kms_lease_step`] that `DekLeaseCache` MUST execute (#899).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KmsLeaseAction {
    Store { expires_mono_ns: u64, epoch: u64 },
    Hit,
    Miss,
    EvictAndZeroize,
}

/// Pure transition function for a bounded monotonic-TTL, revocation-epoch KMS DEK lease cache
/// (`server/src/kms/cache.rs`, #899).
pub fn kms_lease_step(
    state: KmsLeaseState,
    event: KmsLeaseEvent,
) -> (KmsLeaseState, KmsLeaseAction) {
    match (state, event) {
        (
            _,
            KmsLeaseEvent::Insert {
                now_mono_ns,
                ttl_ns,
                captured_epoch,
                current_epoch,
            },
        ) => {
            if ttl_ns > 0 && captured_epoch == current_epoch {
                let expires_mono_ns = now_mono_ns.saturating_add(ttl_ns);
                (
                    KmsLeaseState::Valid {
                        expires_mono_ns,
                        epoch: current_epoch,
                    },
                    KmsLeaseAction::Store {
                        expires_mono_ns,
                        epoch: current_epoch,
                    },
                )
            } else {
                match state {
                    KmsLeaseState::Absent => (KmsLeaseState::Absent, KmsLeaseAction::Miss),
                    KmsLeaseState::Valid { .. } => {
                        (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
                    }
                }
            }
        }
        (KmsLeaseState::Absent, KmsLeaseEvent::Lookup { .. })
        | (KmsLeaseState::Absent, KmsLeaseEvent::Sweep { .. })
        | (KmsLeaseState::Absent, KmsLeaseEvent::RevokeKey)
        | (KmsLeaseState::Absent, KmsLeaseEvent::Clear) => {
            (KmsLeaseState::Absent, KmsLeaseAction::Miss)
        }
        (
            KmsLeaseState::Valid {
                expires_mono_ns,
                epoch,
            },
            KmsLeaseEvent::Lookup {
                now_mono_ns,
                current_epoch,
            },
        ) => {
            if now_mono_ns < expires_mono_ns && epoch == current_epoch {
                (
                    KmsLeaseState::Valid {
                        expires_mono_ns,
                        epoch,
                    },
                    KmsLeaseAction::Hit,
                )
            } else {
                (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
            }
        }
        (
            KmsLeaseState::Valid {
                expires_mono_ns,
                epoch,
            },
            KmsLeaseEvent::Sweep {
                now_mono_ns,
                current_epoch,
            },
        ) => {
            if now_mono_ns < expires_mono_ns && epoch == current_epoch {
                (
                    KmsLeaseState::Valid {
                        expires_mono_ns,
                        epoch,
                    },
                    KmsLeaseAction::Hit,
                )
            } else {
                (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
            }
        }
        (KmsLeaseState::Valid { .. }, KmsLeaseEvent::RevokeKey)
        | (KmsLeaseState::Valid { .. }, KmsLeaseEvent::Clear) => {
            (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
        }
    }
}

#[cfg(test)]
mod extra_fsm_tests {
    use super::*;

    #[test]
    fn chunked_every_pair_is_decided() {
        let states = [
            ChunkedPhase::Header,
            ChunkedPhase::Data { left: 1 },
            ChunkedPhase::Data { left: 4 },
            ChunkedPhase::DataEnd { seen: 0 },
            ChunkedPhase::DataEnd { seen: 1 },
            ChunkedPhase::Trailers,
            ChunkedPhase::TrailerPostBlank,
            ChunkedPhase::TrailerEnd { seen: 0 },
            ChunkedPhase::TrailerEnd { seen: 1 },
            ChunkedPhase::Done,
        ];
        let events = [
            ChunkedEvent::NonZeroHeader { size: 0 },
            ChunkedEvent::NonZeroHeader { size: 5 },
            ChunkedEvent::ZeroHeader,
            ChunkedEvent::DataBytes { count: 0 },
            ChunkedEvent::DataBytes { count: 1 },
            ChunkedEvent::DataBytes { count: 2 },
            ChunkedEvent::Cr,
            ChunkedEvent::Lf,
            ChunkedEvent::TrailerHeaderLine,
            ChunkedEvent::BlankTrailerLine { last_bare_lf: false },
            ChunkedEvent::BlankTrailerLine { last_bare_lf: true },
            ChunkedEvent::TrailerSignatureLine,
            ChunkedEvent::UnexpectedByte,
            ChunkedEvent::Finish,
        ];
        let mut count = 0;
        for &s in &states {
            for &e in &events {
                let res = chunked_step(s, e);
                match (s, e) {
                    (ChunkedPhase::Done, ChunkedEvent::Finish) => assert_eq!(res, Ok(ChunkedPhase::Done)),
                    (ChunkedPhase::Done, _) => assert_eq!(res, Err(CHUNKED_INVALID_REQUEST)),
                    (_, ChunkedEvent::Finish) => assert_eq!(res, Err(CHUNKED_INCOMPLETE_BODY)),
                    (ChunkedPhase::Header, ChunkedEvent::NonZeroHeader { size }) if size > 0 => {
                        assert_eq!(res, Ok(ChunkedPhase::Data { left: size }))
                    }
                    (ChunkedPhase::Header, ChunkedEvent::ZeroHeader) => {
                        assert_eq!(res, Ok(ChunkedPhase::Trailers))
                    }
                    (ChunkedPhase::Header, _) => assert_eq!(res, Err(CHUNKED_MALFORMED)),
                    (ChunkedPhase::Data { left }, ChunkedEvent::DataBytes { count })
                        if count > 0 && count <= left =>
                    {
                        let want = if count == left {
                            ChunkedPhase::DataEnd { seen: 0 }
                        } else {
                            ChunkedPhase::Data { left: left - count }
                        };
                        assert_eq!(res, Ok(want));
                    }
                    (ChunkedPhase::Data { .. }, _) => assert_eq!(res, Err(CHUNKED_MALFORMED)),
                    (ChunkedPhase::DataEnd { seen: 0 }, ChunkedEvent::Cr) => {
                        assert_eq!(res, Ok(ChunkedPhase::DataEnd { seen: 1 }))
                    }
                    (ChunkedPhase::DataEnd { seen: 1 }, ChunkedEvent::Lf) => {
                        assert_eq!(res, Ok(ChunkedPhase::Header))
                    }
                    (ChunkedPhase::DataEnd { .. }, _) => assert_eq!(res, Err(CHUNKED_MALFORMED)),
                    (ChunkedPhase::Trailers, ChunkedEvent::TrailerHeaderLine) => {
                        assert_eq!(res, Ok(ChunkedPhase::Trailers))
                    }
                    (ChunkedPhase::Trailers, ChunkedEvent::BlankTrailerLine { last_bare_lf: true }) => {
                        assert_eq!(res, Ok(ChunkedPhase::TrailerPostBlank))
                    }
                    (ChunkedPhase::Trailers, ChunkedEvent::BlankTrailerLine { last_bare_lf: false }) => {
                        assert_eq!(res, Ok(ChunkedPhase::Done))
                    }
                    (ChunkedPhase::Trailers, _) => assert_eq!(res, Err(CHUNKED_INVALID_REQUEST)),
                    (ChunkedPhase::TrailerPostBlank, ChunkedEvent::BlankTrailerLine { .. }) => {
                        assert_eq!(res, Ok(ChunkedPhase::Done))
                    }
                    (ChunkedPhase::TrailerPostBlank, ChunkedEvent::TrailerSignatureLine) => {
                        assert_eq!(res, Ok(ChunkedPhase::TrailerEnd { seen: 0 }))
                    }
                    (ChunkedPhase::TrailerPostBlank, _) => assert_eq!(res, Err(CHUNKED_INVALID_REQUEST)),
                    (ChunkedPhase::TrailerEnd { seen: 0 }, ChunkedEvent::Cr) => {
                        assert_eq!(res, Ok(ChunkedPhase::TrailerEnd { seen: 1 }))
                    }
                    (ChunkedPhase::TrailerEnd { seen: 1 }, ChunkedEvent::Lf) => {
                        assert_eq!(res, Ok(ChunkedPhase::Done))
                    }
                    (ChunkedPhase::TrailerEnd { .. }, _) => assert_eq!(res, Err(CHUNKED_INVALID_REQUEST)),
                }
                count += 1;
            }
        }
        assert_eq!(count, states.len() * events.len());
    }

    #[test]
    fn gossip_health_every_pair_is_decided() {
        let states = [
            GossipNodeStatus::Healthy,
            GossipNodeStatus::Degraded,
            GossipNodeStatus::Dead,
        ];
        let events = [
            GossipEvent::HeartbeatReceived,
            GossipEvent::MissedIntervals(0),
            GossipEvent::MissedIntervals(2),
            GossipEvent::MissedIntervals(3),
            GossipEvent::MissedIntervals(5),
            GossipEvent::MissedIntervals(6),
            GossipEvent::MissedIntervals(20),
        ];
        let mut count = 0;
        for &s in &states {
            for &e in &events {
                let got = gossip_health_step(s, e);
                let want = match e {
                    GossipEvent::HeartbeatReceived => GossipNodeStatus::Healthy,
                    GossipEvent::MissedIntervals(m) if m >= 6 => GossipNodeStatus::Dead,
                    GossipEvent::MissedIntervals(m) if m >= 3 => GossipNodeStatus::Degraded,
                    GossipEvent::MissedIntervals(_) => GossipNodeStatus::Healthy,
                };
                assert_eq!(got, want);
                count += 1;
            }
        }
        assert_eq!(count, states.len() * events.len());
    }

    #[test]
    fn version_list_every_pair_is_decided() {
        let states = [
            VersionListPresence::Empty,
            VersionListPresence::HasSameTsNull,
            VersionListPresence::HasNewerNull,
            VersionListPresence::HasOlderOrEqualNull,
            VersionListPresence::HasNonNullOnly,
        ];
        let events = [
            VersionListEvent::PutNull,
            VersionListEvent::PutVersioned,
            VersionListEvent::RemovePresent,
            VersionListEvent::RemoveAbsent,
        ];
        let mut count = 0;
        for &s in &states {
            for &e in &events {
                let got = version_list_step(s, e);
                match (s, e) {
                    (_, VersionListEvent::RemovePresent) => assert_eq!(got, VersionListAction::RemoveAtMatch),
                    (_, VersionListEvent::RemoveAbsent) => assert_eq!(got, VersionListAction::NoOp),
                    (VersionListPresence::HasSameTsNull, _) => {
                        assert_eq!(got, VersionListAction::OverwriteAtMatch)
                    }
                    (VersionListPresence::HasNewerNull, VersionListEvent::PutNull) => {
                        assert_eq!(got, VersionListAction::DiscardIncoming)
                    }
                    (VersionListPresence::HasOlderOrEqualNull, VersionListEvent::PutNull) => {
                        assert_eq!(got, VersionListAction::ReplaceNullAndInsert)
                    }
                    _ => assert_eq!(got, VersionListAction::InsertByTimestamp),
                }
                count += 1;
            }
        }
        assert_eq!(count, states.len() * events.len());
    }

    #[test]
    fn drive_health_every_pair_is_decided() {
        let states = [DriveHealth::Online, DriveHealth::Offline];
        let events = [
            DriveHealthEvent::MarkOffline,
            DriveHealthEvent::MarkOnline,
            DriveHealthEvent::ProbeDirPresent,
            DriveHealthEvent::ProbeDirMissing,
        ];
        let mut count = 0;
        for &s in &states {
            for &e in &events {
                let got = drive_health_step(s, e);
                let want = match (s, e) {
                    (_, DriveHealthEvent::MarkOffline) => DriveHealth::Offline,
                    (_, DriveHealthEvent::MarkOnline) => DriveHealth::Online,
                    (DriveHealth::Online, DriveHealthEvent::ProbeDirPresent) => DriveHealth::Online,
                    _ => DriveHealth::Offline,
                };
                assert_eq!(got, want);
                count += 1;
            }
        }
        assert_eq!(count, states.len() * events.len());
    }

    #[test]
    fn single_flight_every_pair_is_decided() {
        let states = [SingleFlightPhase::Absent, SingleFlightPhase::InFlight];
        let events = [
            SingleFlightEvent::Enter,
            SingleFlightEvent::LeaderFinished,
            SingleFlightEvent::LeaderCancelled,
        ];
        let mut count = 0;
        for &s in &states {
            for &e in &events {
                let got = single_flight_step(s, e);
                let want = match (s, e) {
                    (SingleFlightPhase::Absent, SingleFlightEvent::Enter) => {
                        (SingleFlightPhase::InFlight, SingleFlightAction::BecomeLeader)
                    }
                    (SingleFlightPhase::InFlight, SingleFlightEvent::Enter) => {
                        (SingleFlightPhase::InFlight, SingleFlightAction::SubscribeFollower)
                    }
                    (SingleFlightPhase::InFlight, SingleFlightEvent::LeaderFinished) => {
                        (SingleFlightPhase::Absent, SingleFlightAction::CompleteAndBroadcast)
                    }
                    (SingleFlightPhase::InFlight, SingleFlightEvent::LeaderCancelled) => {
                        (SingleFlightPhase::Absent, SingleFlightAction::CleanupOnCancel)
                    }
                    (SingleFlightPhase::Absent, SingleFlightEvent::LeaderFinished)
                    | (SingleFlightPhase::Absent, SingleFlightEvent::LeaderCancelled) => {
                        (SingleFlightPhase::Absent, SingleFlightAction::NoOp)
                    }
                };
                assert_eq!(got, want);
                count += 1;
            }
        }
        assert_eq!(count, states.len() * events.len());
    }

    #[test]
    fn kms_lease_every_pair_is_decided() {
        let states = [
            KmsLeaseState::Absent,
            KmsLeaseState::Valid {
                expires_mono_ns: 1_000,
                epoch: 2,
            },
        ];
        let events = [
            KmsLeaseEvent::Insert {
                now_mono_ns: 500,
                ttl_ns: 0,
                captured_epoch: 2,
                current_epoch: 2,
            },
            KmsLeaseEvent::Insert {
                now_mono_ns: 500,
                ttl_ns: 200,
                captured_epoch: 1,
                current_epoch: 2,
            },
            KmsLeaseEvent::Insert {
                now_mono_ns: 500,
                ttl_ns: 200,
                captured_epoch: 2,
                current_epoch: 2,
            },
            KmsLeaseEvent::Lookup {
                now_mono_ns: 999,
                current_epoch: 2,
            },
            KmsLeaseEvent::Lookup {
                now_mono_ns: 1_000,
                current_epoch: 2,
            },
            KmsLeaseEvent::Lookup {
                now_mono_ns: 999,
                current_epoch: 3,
            },
            KmsLeaseEvent::Sweep {
                now_mono_ns: 999,
                current_epoch: 2,
            },
            KmsLeaseEvent::Sweep {
                now_mono_ns: 1_000,
                current_epoch: 2,
            },
            KmsLeaseEvent::Sweep {
                now_mono_ns: 999,
                current_epoch: 3,
            },
            KmsLeaseEvent::RevokeKey,
            KmsLeaseEvent::Clear,
        ];
        let mut count = 0usize;
        for &s in &states {
            for &e in &events {
                let (next, action) = kms_lease_step(s, e);
                match (s, e) {
                    (
                        _,
                        KmsLeaseEvent::Insert {
                            now_mono_ns,
                            ttl_ns,
                            captured_epoch,
                            current_epoch,
                        },
                    ) if ttl_ns > 0 && captured_epoch == current_epoch => {
                        let exp = now_mono_ns.saturating_add(ttl_ns);
                        assert_eq!(
                            next,
                            KmsLeaseState::Valid {
                                expires_mono_ns: exp,
                                epoch: current_epoch,
                            }
                        );
                        assert_eq!(
                            action,
                            KmsLeaseAction::Store {
                                expires_mono_ns: exp,
                                epoch: current_epoch,
                            }
                        );
                    }
                    (KmsLeaseState::Absent, KmsLeaseEvent::Insert { .. }) => {
                        assert_eq!((next, action), (KmsLeaseState::Absent, KmsLeaseAction::Miss));
                    }
                    (KmsLeaseState::Valid { .. }, KmsLeaseEvent::Insert { .. }) => {
                        assert_eq!(
                            (next, action),
                            (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
                        );
                    }
                    (KmsLeaseState::Absent, _) => {
                        assert_eq!((next, action), (KmsLeaseState::Absent, KmsLeaseAction::Miss));
                    }
                    (
                        KmsLeaseState::Valid {
                            expires_mono_ns,
                            epoch,
                        },
                        KmsLeaseEvent::Lookup {
                            now_mono_ns,
                            current_epoch,
                        },
                    )
                    | (
                        KmsLeaseState::Valid {
                            expires_mono_ns,
                            epoch,
                        },
                        KmsLeaseEvent::Sweep {
                            now_mono_ns,
                            current_epoch,
                        },
                    ) => {
                        if now_mono_ns < expires_mono_ns && epoch == current_epoch {
                            assert_eq!((next, action), (s, KmsLeaseAction::Hit));
                        } else {
                            assert_eq!(
                                (next, action),
                                (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
                            );
                        }
                    }
                    (KmsLeaseState::Valid { .. }, KmsLeaseEvent::RevokeKey | KmsLeaseEvent::Clear) => {
                        assert_eq!(
                            (next, action),
                            (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
                        );
                    }
                }
                count += 1;
            }
        }
        assert_eq!(count, states.len() * events.len());
    }

    #[test]
    fn kms_lease_expired_or_revoked_never_hits() {
        let valid = KmsLeaseState::Valid {
            expires_mono_ns: 100,
            epoch: 5,
        };
        // Exact boundary now == expires is expired.
        assert_eq!(
            kms_lease_step(
                valid,
                KmsLeaseEvent::Lookup {
                    now_mono_ns: 100,
                    current_epoch: 5,
                }
            ),
            (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
        );
        // Revocation epoch bump immediately invalidates unexpired entry.
        assert_eq!(
            kms_lease_step(
                valid,
                KmsLeaseEvent::Lookup {
                    now_mono_ns: 10,
                    current_epoch: 6,
                }
            ),
            (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
        );
        // Stale-epoch Insert after concurrent RevokeKey never stores.
        assert_eq!(
            kms_lease_step(
                KmsLeaseState::Absent,
                KmsLeaseEvent::Insert {
                    now_mono_ns: 10,
                    ttl_ns: 60_000_000_000,
                    captured_epoch: 5,
                    current_epoch: 6,
                }
            ),
            (KmsLeaseState::Absent, KmsLeaseAction::Miss)
        );
        // Explicit RevokeKey and Clear always evict and zeroize.
        assert_eq!(
            kms_lease_step(valid, KmsLeaseEvent::RevokeKey),
            (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
        );
        assert_eq!(
            kms_lease_step(valid, KmsLeaseEvent::Clear),
            (KmsLeaseState::Absent, KmsLeaseAction::EvictAndZeroize)
        );
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    fn any_retention_mode() -> RetentionMode {
        if kani::any() {
            RetentionMode::Governance
        } else {
            RetentionMode::Compliance
        }
    }

    fn any_clock_guard_state() -> ClockGuardState {
        if kani::any() {
            ClockGuardState::Normal
        } else {
            ClockGuardState::Frozen
        }
    }

    #[kani::proof]
    fn proof_clock_guard_step_threshold_and_reset() {
        let state = any_clock_guard_state();
        let wall_delta_ns: u64 = kani::any();
        let mono_delta_ns: u64 = kani::any();

        let sampled = clock_guard_step(
            state,
            ClockGuardEvent::Sample {
                wall_delta_ns,
                mono_delta_ns,
            },
        );
        let jump_exceeds = wall_delta_ns.saturating_sub(mono_delta_ns) > CLOCK_JUMP_THRESHOLD_NS;
        assert_eq!(
            sampled,
            if jump_exceeds {
                ClockGuardState::Frozen
            } else {
                ClockGuardState::Normal
            }
        );

        let reset = clock_guard_step(state, ClockGuardEvent::Reset);
        assert_eq!(reset, ClockGuardState::Normal);
    }

    #[kani::proof]
    fn proof_compliance_lock_cannot_be_shortened_cleared_or_deleted() {
        let held: u64 = kani::any();
        let now: u64 = kani::any();
        let clock_frozen: bool = kani::any();
        let legal_hold: bool = kani::any();
        let bypass: bool = kani::any();
        let new_until: u64 = kani::any();
        let new_mode = any_retention_mode();

        let lock = Lock {
            retention: Some((RetentionMode::Compliance, held)),
            legal_hold,
        };

        let is_active = held > now || clock_frozen;
        if is_active {
            // Active COMPLIANCE (including under clock freeze) can never be deleted, even with bypass.
            assert_eq!(
                lock.may_delete_with_clock(now, bypass, clock_frozen),
                Err(ACCESS_DENIED)
            );
            // Active COMPLIANCE can never be cleared.
            assert_eq!(
                lock_step_with_clock(
                    lock,
                    LockEvent::ClearRetention {
                        bypass_governance: bypass,
                    },
                    now,
                    clock_frozen,
                ),
                Err(ACCESS_DENIED)
            );
            // Active COMPLIANCE can only be extended in COMPLIANCE mode with until > now && until >= held.
            let res = lock_step_with_clock(
                lock,
                LockEvent::PutRetention {
                    mode: new_mode,
                    until: new_until,
                    bypass_governance: bypass,
                },
                now,
                clock_frozen,
            );
            if new_until <= now {
                assert_eq!(res, Err(INVALID_ARGUMENT));
            } else if new_mode == RetentionMode::Compliance && new_until >= held {
                assert_eq!(
                    res,
                    Ok(Lock {
                        retention: Some((RetentionMode::Compliance, new_until)),
                        legal_hold,
                    })
                );
            } else {
                assert_eq!(res, Err(ACCESS_DENIED));
            }
        }
    }

    #[kani::proof]
    fn proof_governance_lock_bypass_and_legal_hold_invariants() {
        let held: u64 = kani::any();
        let now: u64 = kani::any();
        let clock_frozen: bool = kani::any();
        let legal_hold: bool = kani::any();
        let bypass: bool = kani::any();
        let new_hold: bool = kani::any();

        let lock = Lock {
            retention: Some((RetentionMode::Governance, held)),
            legal_hold,
        };

        // Legal hold always blocks deletion regardless of bypass or clock freeze.
        if legal_hold {
            assert_eq!(
                lock.may_delete_with_clock(now, bypass, clock_frozen),
                Err(ACCESS_DENIED)
            );
        } else if held > now {
            if bypass {
                assert_eq!(lock.may_delete_with_clock(now, true, clock_frozen), Ok(()));
            } else {
                assert_eq!(
                    lock.may_delete_with_clock(now, false, clock_frozen),
                    Err(ACCESS_DENIED)
                );
            }
        } else {
            assert_eq!(lock.may_delete_with_clock(now, bypass, clock_frozen), Ok(()));
        }

        // Legal hold transitions always succeed and never mutate retention.
        assert_eq!(
            lock_step_with_clock(lock, LockEvent::PutLegalHold { on: new_hold }, now, clock_frozen),
            Ok(Lock {
                retention: lock.retention,
                legal_hold: new_hold,
            })
        );
    }

    #[kani::proof]
    fn proof_group_commit_step_monotonic_and_poison_sticky() {
        let state = SyncState {
            synced: kani::any(),
            syncing: kani::any(),
            poisoned: kani::any(),
        };
        let seq: u64 = kani::any();
        let target: u64 = kani::any();
        let tag: u8 = kani::any();
        kani::assume(tag < 5);
        let event = match tag {
            0 => SyncEvent::Request { seq },
            1 => SyncEvent::Check { seq },
            2 => SyncEvent::Synced { target },
            3 => SyncEvent::SyncFailed,
            _ => SyncEvent::SyncerFinished,
        };

        let (next, action) = group_commit_step(state, event);

        // Synced watermark never decreases.
        assert!(next.synced >= state.synced);

        // Poison is sticky and freezes synced watermark.
        if state.poisoned {
            assert!(next.poisoned);
            assert_eq!(next.synced, state.synced);
        }

        // Durable is only reported when seq <= state.synced.
        if action == SyncAction::Durable {
            assert!(matches!(event, SyncEvent::Request { .. } | SyncEvent::Check { .. }));
            assert!(seq <= state.synced);
        }

        // StartSync requires not syncing, not poisoned, and sets syncing = true.
        if action == SyncAction::StartSync {
            assert!(!state.syncing && !state.poisoned);
            assert!(next.syncing);
        }
    }

    #[kani::proof]
    fn proof_key_step_attr_update_never_resurrects_absent_key() {
        let target_version_id: u64 = kani::any();
        let created_at_ns: u64 = kani::any();
        let vol_offset: u64 = kani::any();
        let total_len: u64 = kani::any();
        let res = key_step(
            KeyState::Absent,
            KeyRecord::AttrUpdate {
                target_version_id,
                group: crate::attrs::AttrGroup::Tagging,
                created_at_ns,
                vol_offset,
                total_len,
            },
        );
        assert!(matches!(res, Err(r) if r.status == 404));
    }

    #[kani::proof]
    #[kani::unwind(128)]
    fn proof_volume_step_poison_and_removed_never_accept_reserves() {
        let code: u8 = kani::any();
        kani::assume(code < 6);
        let phase = VolumePhase::from_code(code);
        let in_flight: usize = kani::any();
        let state = VolumeState { phase, in_flight };

        if matches!(phase, VolumePhase::Sealed | VolumePhase::Compacting | VolumePhase::Removed | VolumePhase::Poisoned) {
            assert_eq!(volume_step(state, VolumeEvent::Reserve), Err(VOLUME_SEALED));
        }
        if phase == VolumePhase::Removed {
            assert_eq!(volume_step(state, VolumeEvent::CompactStart), Err(VOLUME_COMPACT_NOT_SEALED));
            assert_eq!(volume_step(state, VolumeEvent::Roll), Err(VOLUME_ROLL_NOT_ACTIVE));
        }
    }

    #[kani::proof]
    fn proof_waiter_step_poison_wakes_all_and_clears_election() {
        let s1: u64 = kani::any();
        let s2: u64 = kani::any();
        let synced: u64 = kani::any();
        let mut set = WaiterSet::default();
        set.waiting.push((s1, 1));
        set.waiting.push((s2, 2));
        set.elected = Some(1);

        let plan = waiter_step(&set, WaiterEvent::SyncFinished { synced, poisoned: true });
        assert_eq!(plan.waiters.elected, None);
        assert!(plan.waiters.waiting.is_empty());
        assert_eq!(plan.wake.len(), 2);
    }

    #[kani::proof]
    #[kani::unwind(128)]
    fn proof_replica_log_step_enforces_epoch_fence_and_contiguous_seq() {
        let max_seen_epoch: u64 = kani::any();
        let applied_seq: u64 = kani::any();
        let epoch: u64 = kani::any();
        let seq: u64 = kani::any();
        let state = ReplicaLogState { max_seen_epoch, applied_seq };

        let res = replica_log_step(state, ReplicaLogEvent::ApplyFrame { epoch, seq });
        if epoch == 0 || epoch < max_seen_epoch {
            assert_eq!(res, Err(STALE_EPOCH));
        } else if seq == 0 {
            assert_eq!(res, Err(INVALID_ARGUMENT));
        } else if seq > applied_seq.saturating_add(1) {
            assert_eq!(res, Err(REPLICATION_SEQ_GAP));
        } else if let Ok(dec) = res {
            let next = match dec {
                ReplicaLogDecision::Applied(n)
                | ReplicaLogDecision::IdempotentDuplicate(n)
                | ReplicaLogDecision::EpochAdvanced(n)
                | ReplicaLogDecision::SealedInstalled(n) => n,
            };
            assert!(next.max_seen_epoch >= state.max_seen_epoch);
            assert!(next.applied_seq >= state.applied_seq);
            assert!(next.applied_seq <= state.applied_seq.saturating_add(1));
        }
    }

    #[kani::proof]
    #[kani::unwind(128)]
    fn proof_partition_lease_step_unexpired_lease_blocks_other_candidate() {
        let leader: u64 = kani::any();
        let candidate: u64 = kani::any();
        let epoch: u64 = kani::any();
        let lease_expires_ms: u64 = kani::any();
        let now_ms: u64 = kani::any();
        let lease_duration_ms: u64 = kani::any();
        kani::assume(leader != 0 && candidate != 0 && candidate != leader);
        kani::assume(epoch > 0 && now_ms < lease_expires_ms && lease_duration_ms > 0);

        let state = PartitionLeaseState {
            epoch,
            leader: Some(leader),
            lease_expires_ms,
        };
        let res = partition_lease_step(
            state,
            PartitionLeaseEvent::Acquire {
                candidate,
                is_replica: true,
                now_ms,
                lease_duration_ms,
            },
        );
        assert_eq!(res, Err(LEASE_ACTIVE));
    }

    #[kani::proof]
    #[kani::unwind(128)]
    fn proof_rebalance_move_step_commit_requires_caught_up_and_terminals_sticky() {
        let p_tag: u8 = kani::any();
        kani::assume(p_tag < 5);
        let phase = match p_tag {
            0 => RebalanceMovePhase::Planned,
            1 => RebalanceMovePhase::CatchingUp,
            2 => RebalanceMovePhase::CaughtUp,
            3 => RebalanceMovePhase::Committed,
            _ => RebalanceMovePhase::Aborted,
        };
        let commit = rebalance_move_step(phase, RebalanceMoveEvent::CommitCutover);
        match phase {
            RebalanceMovePhase::CaughtUp => assert_eq!(commit, Ok(RebalanceMovePhase::Committed)),
            RebalanceMovePhase::Planned | RebalanceMovePhase::CatchingUp => {
                assert_eq!(commit, Err(REBALANCE_NOT_CAUGHT_UP));
            }
            RebalanceMovePhase::Committed | RebalanceMovePhase::Aborted => {
                assert_eq!(commit, Err(REBALANCE_TERMINAL));
            }
        }
        if matches!(phase, RebalanceMovePhase::Committed | RebalanceMovePhase::Aborted) {
            assert_eq!(rebalance_move_step(phase, RebalanceMoveEvent::StartCatchUp), Err(REBALANCE_TERMINAL));
            assert_eq!(rebalance_move_step(phase, RebalanceMoveEvent::CatchUpVerified), Err(REBALANCE_TERMINAL));
            assert_eq!(rebalance_move_step(phase, RebalanceMoveEvent::Abort), Err(REBALANCE_TERMINAL));
        }
    }

    #[kani::proof]
    #[kani::unwind(128)]
    fn proof_upload_step_terminal_states_refuse_all_events() {
        let is_completed: bool = kani::any();
        let terminal = if is_completed { UploadState::Completed } else { UploadState::Aborted };
        assert_eq!(upload_step(terminal, UploadEvent::UploadPart { sse_c: PartSseC::Absent }), Err(NO_SUCH_UPLOAD));
        assert_eq!(upload_step(terminal, UploadEvent::ListParts), Err(NO_SUCH_UPLOAD));
        assert_eq!(upload_step(terminal, UploadEvent::Abort), Err(NO_SUCH_UPLOAD));
        if is_completed {
            // Complete on an already-Completed upload is idempotent (fsm.rs:582).
            assert_eq!(
                upload_step(terminal, UploadEvent::Complete { sse_c: PartSseC::Absent }),
                Ok(UploadState::Completed)
            );
        } else {
            assert_eq!(
                upload_step(terminal, UploadEvent::Complete { sse_c: PartSseC::Absent }),
                Err(NO_SUCH_UPLOAD)
            );
        }
    }

    #[kani::proof]
    fn proof_expiry_step_clock_frozen_always_keeps() {
        let now_sec: u64 = kani::any();
        let created_sec: u64 = kani::any();
        let day_seconds: u64 = kani::any();
        kani::assume(day_seconds > 0);
        let facts = ExpiryFacts {
            target: LifecycleTarget::CurrentVersion { created_sec },
            lock: Lock::default(),
            now_sec,
            day_seconds,
            clock_frozen: true,
        };
        let rules = [ExpiryRuleAction::ExpireDays(1), ExpiryRuleAction::ExpireDate(0)];
        assert_eq!(expiry_step(facts, &rules), ExpiryAction::Keep);
    }

    #[kani::proof]
    fn proof_single_flight_step_cancel_cleans_up_and_never_strands() {
        assert_eq!(
            single_flight_step(SingleFlightPhase::Absent, SingleFlightEvent::Enter),
            (SingleFlightPhase::InFlight, SingleFlightAction::BecomeLeader)
        );
        assert_eq!(
            single_flight_step(SingleFlightPhase::InFlight, SingleFlightEvent::Enter),
            (SingleFlightPhase::InFlight, SingleFlightAction::SubscribeFollower)
        );
        assert_eq!(
            single_flight_step(SingleFlightPhase::InFlight, SingleFlightEvent::LeaderCancelled),
            (SingleFlightPhase::Absent, SingleFlightAction::CleanupOnCancel)
        );
        assert_eq!(
            single_flight_step(SingleFlightPhase::InFlight, SingleFlightEvent::LeaderFinished),
            (SingleFlightPhase::Absent, SingleFlightAction::CompleteAndBroadcast)
        );
    }
}

#[cfg(test)]
mod kani_proof_mirror_tests {
    use super::*;

    #[test]
    fn kani_fsm_proof_invariants_hold_on_boundary_cases() {
        // Mirror of proof_waiter_step_poison_wakes_all_and_clears_election
        let mut set = WaiterSet::default();
        set.waiting.push((10, 1));
        set.waiting.push((20, 2));
        set.elected = Some(1);
        let plan = waiter_step(&set, WaiterEvent::SyncFinished { synced: 5, poisoned: true });
        assert_eq!(plan.waiters.elected, None);
        assert!(plan.waiters.waiting.is_empty());
        assert_eq!(plan.wake.len(), 2);

        // Mirror of proof_replica_log_step_enforces_epoch_fence_and_contiguous_seq
        let st = ReplicaLogState { max_seen_epoch: 3, applied_seq: 5 };
        assert_eq!(replica_log_step(st, ReplicaLogEvent::ApplyFrame { epoch: 0, seq: 6 }), Err(STALE_EPOCH));
        assert_eq!(replica_log_step(st, ReplicaLogEvent::ApplyFrame { epoch: 2, seq: 6 }), Err(STALE_EPOCH));
        assert_eq!(replica_log_step(st, ReplicaLogEvent::ApplyFrame { epoch: 3, seq: 0 }), Err(INVALID_ARGUMENT));
        assert_eq!(replica_log_step(st, ReplicaLogEvent::ApplyFrame { epoch: 3, seq: 7 }), Err(REPLICATION_SEQ_GAP));
        assert_eq!(
            replica_log_step(st, ReplicaLogEvent::ApplyFrame { epoch: 3, seq: 6 }),
            Ok(ReplicaLogDecision::Applied(ReplicaLogState { max_seen_epoch: 3, applied_seq: 6 }))
        );

        // Mirror of proof_upload_step_terminal_states_refuse_all_events
        assert_eq!(
            upload_step(UploadState::Completed, UploadEvent::Complete { sse_c: PartSseC::Absent }),
            Ok(UploadState::Completed)
        );
        assert_eq!(upload_step(UploadState::Completed, UploadEvent::Abort), Err(NO_SUCH_UPLOAD));
        assert_eq!(
            upload_step(UploadState::Aborted, UploadEvent::Complete { sse_c: PartSseC::Absent }),
            Err(NO_SUCH_UPLOAD)
        );
    }
}
