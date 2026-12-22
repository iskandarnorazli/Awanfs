//! Partition log shipping, 3-replica quorum durability, and epoch fencing
//! (`CLUSTERING.md` Sections 4, 5, 6, 9; `ClusterReplication.tla`; #799 Step 3).
//!
//! Never modifies volume or needle files (`FORMAT_VERSION` remains untouched).
//! All replication state and watermarks live under `<data-dir>/cluster/replication/`.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::rpc::{send_replicate_frame_with_auth, ClusterRpcAuth};
use crate::cluster::types::{Epoch, NodeId, PartitionAssignment, PartitionId};
use crate::fsm::{
    replica_log_step, ReplicaLogDecision, ReplicaLogEvent, ReplicaLogState, REPLICATION_SEQ_GAP,
    STALE_EPOCH,
};
use crate::volume::Durability;

/// Partition mutation shipped from leader to followers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicationOp {
    Put {
        key: String,
        value: Vec<u8>,
        etag: String,
    },
    Delete {
        key: String,
    },
    ConditionalPut {
        key: String,
        value: Vec<u8>,
        etag: String,
        if_none_match: bool,
        if_match: Option<String>,
    },
    ConditionalDelete {
        key: String,
        if_match: Option<String>,
    },
}

/// Monotonically ordered, epoch-fenced replication log frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicationFrame {
    pub partition: PartitionId,
    pub epoch: Epoch,
    pub seq: u64,
    pub op: ReplicationOp,
}

/// Wire request for `POST /cluster/replication/append`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicateRequest {
    pub frame: ReplicationFrame,
    pub durability: Durability,
}

/// Wire request for `POST /cluster/replication/fence`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FenceEpochRequest {
    pub partition: PartitionId,
    pub epoch: Epoch,
}

/// Wire response for `POST /cluster/replication/fence`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FenceEpochResponse {
    Fenced {
        partition: PartitionId,
        max_seen_epoch: Epoch,
    },
    Rejected(ReplicationError),
}

/// Wire request for `POST /cluster/replication/status` (#799 Step 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaStatusRequest {
    pub partition: PartitionId,
    /// Return all stored frames with `seq > since_seq`.
    pub since_seq: u64,
}

/// Wire response for `POST /cluster/replication/status` (#799 Step 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaStatusResponse {
    pub partition: PartitionId,
    pub max_seen_epoch: Epoch,
    pub applied_seq: u64,
    pub frames: Vec<ReplicationFrame>,
    /// Deterministic checksum over `(applied_seq, objects)` for anti-entropy verification (#799 Step 5).
    #[serde(default)]
    pub state_digest: u64,
}

/// Wire request for `POST /cluster/replication/snapshot` (#799 Step 5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallReplicaSnapshotRequest {
    pub partition: PartitionId,
    pub state: PartitionReplicaState,
    pub durability: Durability,
}

/// Wire response for `POST /cluster/replication/snapshot` (#799 Step 5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InstallReplicaSnapshotResponse {
    Installed {
        partition: PartitionId,
        max_seen_epoch: Epoch,
        applied_seq: u64,
        state_digest: u64,
    },
    Rejected(ReplicationError),
}

/// Explicit replication, fencing, and quorum errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicationError {
    StaleEpoch {
        partition: PartitionId,
        expected: Epoch,
        got: Epoch,
    },
    OutOfOrderSeq {
        partition: PartitionId,
        expected: u64,
        got: u64,
    },
    QuorumNotMet {
        partition: PartitionId,
        required_acks: usize,
        received_acks: usize,
        durability: Durability,
        details: Vec<String>,
    },
    PreconditionFailed {
        key: String,
        reason: String,
    },
    NotLeader {
        partition: PartitionId,
        node_id: NodeId,
        actual_leader: Option<NodeId>,
    },
    LeaseExpired {
        partition: PartitionId,
        epoch: Epoch,
        now_ms: u64,
        lease_expires_ms: u64,
    },
    NoSuchPartition(PartitionId),
    InvalidArgument(String),
    Storage(String),
}

impl std::fmt::Display for ReplicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StaleEpoch {
                partition,
                expected,
                got,
            } => write!(
                f,
                "stale epoch for partition {partition}: expected >= {expected}, got {got}"
            ),
            Self::OutOfOrderSeq {
                partition,
                expected,
                got,
            } => write!(
                f,
                "out-of-order seq for partition {partition}: expected {expected}, got {got}"
            ),
            Self::QuorumNotMet {
                partition,
                required_acks,
                received_acks,
                durability,
                details,
            } => write!(
                f,
                "quorum not met for partition {partition} ({}): required {required_acks}, received {received_acks} ({})",
                durability.as_str(),
                details.join("; ")
            ),
            Self::PreconditionFailed { key, reason } => {
                write!(f, "precondition failed for key {key}: {reason}")
            }
            Self::NotLeader {
                partition,
                node_id,
                actual_leader,
            } => write!(
                f,
                "node {node_id} is not leader for partition {partition} (actual: {actual_leader:?})"
            ),
            Self::LeaseExpired {
                partition,
                epoch,
                now_ms,
                lease_expires_ms,
            } => write!(
                f,
                "lease expired for partition {partition} epoch {epoch}: now {now_ms} >= expires {lease_expires_ms}"
            ),
            Self::NoSuchPartition(p) => write!(f, "partition {p} does not exist"),
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::Storage(msg) => write!(f, "replication storage error: {msg}"),
        }
    }
}

impl std::error::Error for ReplicationError {}

/// Wire response for `POST /cluster/replication/append`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicateResponse {
    Ack {
        partition: PartitionId,
        epoch: Epoch,
        seq: u64,
        duplicate: bool,
        synced: bool,
    },
    Rejected(ReplicationError),
}

/// Receipt returned to a leader caller once the requested durability quorum is met.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationReceipt {
    pub frame: ReplicationFrame,
    pub acked_replicas: Vec<NodeId>,
    pub required_acks: usize,
}

/// Fault-injection switches used exclusively by negative-control tests to prove
/// that disabling epoch fencing or quorum wait breaks safety invariants.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplicationFaults {
    pub disable_epoch_fencing: bool,
    pub disable_quorum_wait: bool,
}

/// Materialized object state stored per key in a partition replica.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredObject {
    pub value: Vec<u8>,
    pub etag: String,
    pub epoch: Epoch,
    pub seq: u64,
}

/// Durable per-partition replication state persisted under `<data-dir>/cluster/replication/p<id>.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionReplicaState {
    pub max_seen_epoch: Epoch,
    pub applied_seq: u64,
    pub log: Vec<ReplicationFrame>,
    pub objects: BTreeMap<String, StoredObject>,
}

impl PartitionReplicaState {
    /// Deterministic checksum over `applied_seq` and all materialized objects (keys, values, ETags, seqs).
    ///
    /// Ignores per-object `epoch` so replicas whose frames were restamped during repair or failover
    /// still match the leader's logical committed state.
    pub fn state_digest(&self) -> u64 {
        let mut buf = Vec::with_capacity(64 + self.objects.len() * 64);
        buf.extend_from_slice(&self.applied_seq.to_le_bytes());
        buf.extend_from_slice(&(self.objects.len() as u64).to_le_bytes());
        for (key, obj) in &self.objects {
            buf.extend_from_slice(&(key.len() as u64).to_le_bytes());
            buf.extend_from_slice(key.as_bytes());
            buf.extend_from_slice(&(obj.value.len() as u64).to_le_bytes());
            buf.extend_from_slice(&obj.value);
            buf.extend_from_slice(&(obj.etag.len() as u64).to_le_bytes());
            buf.extend_from_slice(obj.etag.as_bytes());
            buf.extend_from_slice(&obj.seq.to_le_bytes());
        }
        xxh3_64(&buf)
    }
}

/// Number of follower acknowledgements required in addition to the leader's local write.
///
/// - `Fast`: 0 followers (leader local write only).
/// - `Group`: `replica_count / 2` followers (1 follower in a 3-replica set -> 2 of 3 quorum).
/// - `Strict`: `replica_count - 1` followers (all replicas in the set -> 3 of 3).
pub fn quorum_required_followers(replica_count: usize, durability: Durability) -> usize {
    match durability {
        Durability::Fast => 0,
        Durability::Group => replica_count / 2,
        Durability::Strict => replica_count.saturating_sub(1),
    }
}

fn atomic_write_partition(
    repl_dir: &Path,
    partition: PartitionId,
    state: &PartitionReplicaState,
    sync: bool,
) -> io::Result<()> {
    fs::create_dir_all(repl_dir)?;
    let path = repl_dir.join(format!("p{partition}.json"));
    let tmp_path = repl_dir.join(format!("p{partition}.json.tmp"));
    let bytes = serde_json::to_vec(state)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    {
        let mut f = File::create(&tmp_path)?;
        f.write_all(&bytes)?;
        if sync {
            f.sync_all()?;
        }
    }
    fs::rename(&tmp_path, &path)?;
    #[cfg(unix)]
    if sync {
        if let Ok(dir) = File::open(repl_dir) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

fn apply_op_to_objects(
    objects: &mut BTreeMap<String, StoredObject>,
    op: &ReplicationOp,
    epoch: Epoch,
    seq: u64,
) {
    match op {
        ReplicationOp::Put { key, value, etag }
        | ReplicationOp::ConditionalPut {
            key, value, etag, ..
        } => {
            objects.insert(
                key.clone(),
                StoredObject {
                    value: value.clone(),
                    etag: etag.clone(),
                    epoch,
                    seq,
                },
            );
        }
        ReplicationOp::Delete { key } | ReplicationOp::ConditionalDelete { key, .. } => {
            objects.remove(key);
        }
    }
}

fn check_precondition(
    objects: &BTreeMap<String, StoredObject>,
    op: &ReplicationOp,
) -> Result<(), ReplicationError> {
    match op {
        ReplicationOp::Put { .. } | ReplicationOp::Delete { .. } => Ok(()),
        ReplicationOp::ConditionalPut {
            key,
            if_none_match,
            if_match,
            ..
        } => {
            if *if_none_match && objects.contains_key(key) {
                return Err(ReplicationError::PreconditionFailed {
                    key: key.clone(),
                    reason: "If-None-Match: * failed because key already exists".to_string(),
                });
            }
            if let Some(expected) = if_match {
                let current = objects.get(key).map(|o| o.etag.as_str());
                if current != Some(expected.as_str()) {
                    return Err(ReplicationError::PreconditionFailed {
                        key: key.clone(),
                        reason: format!(
                            "If-Match failed: expected {expected:?}, current {current:?}"
                        ),
                    });
                }
            }
            Ok(())
        }
        ReplicationOp::ConditionalDelete { key, if_match } => {
            if let Some(expected) = if_match {
                let current = objects.get(key).map(|o| o.etag.as_str());
                if current != Some(expected.as_str()) {
                    return Err(ReplicationError::PreconditionFailed {
                        key: key.clone(),
                        reason: format!(
                            "If-Match failed on delete: expected {expected:?}, current {current:?}"
                        ),
                    });
                }
            }
            Ok(())
        }
    }
}

#[derive(Debug, Default)]
struct ReplicaStoreInner {
    partitions: BTreeMap<PartitionId, PartitionReplicaState>,
    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    faults: ReplicationFaults,
}

impl ReplicaStoreInner {
    fn faults(&self) -> ReplicationFaults {
        #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
        {
            self.faults
        }
        #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
        {
            ReplicationFaults::default()
        }
    }
}

/// Durable local replica log and materialized partition store under `<data-dir>/cluster/replication/`.
#[derive(Debug)]
pub struct ReplicaStore {
    repl_dir: PathBuf,
    inner: Mutex<ReplicaStoreInner>,
}

impl ReplicaStore {
    /// Open or initialize a `ReplicaStore` under `<cluster_dir>/replication/`.
    ///
    /// Lazily avoids creating the `replication/` directory until the first replicated write
    /// or epoch fence so pure control-plane operations create no extra files.
    pub fn open(cluster_dir: &Path) -> io::Result<Self> {
        let repl_dir = cluster_dir.join("replication");
        let mut partitions = BTreeMap::new();
        if repl_dir.is_dir() {
            for entry in fs::read_dir(&repl_dir)? {
                let entry = entry?;
                let name = entry.file_name();
                let Some(name_str) = name.to_str() else {
                    continue;
                };
                if let Some(rest) = name_str
                    .strip_prefix('p')
                    .and_then(|s| s.strip_suffix(".json"))
                {
                    if let Ok(pid) = rest.parse::<PartitionId>() {
                        let bytes = fs::read(entry.path())?;
                        let state: PartitionReplicaState = serde_json::from_slice(&bytes)
                            .map_err(|e| {
                                io::Error::new(io::ErrorKind::InvalidData, e.to_string())
                            })?;
                        partitions.insert(pid, state);
                    }
                }
            }
        }
        Ok(Self {
            repl_dir,
            inner: Mutex::new(ReplicaStoreInner {
                partitions,
                #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
                faults: ReplicationFaults::default(),
            }),
        })
    }

    /// Configure fault-injection flags for negative-control testing (#860: excluded from release builds).
    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    pub fn set_faults(&self, faults: ReplicationFaults) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.faults = faults;
    }

    pub fn faults(&self) -> ReplicationFaults {
        #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
        {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.faults
        }
        #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
        {
            let _ = &self.inner;
            ReplicationFaults::default()
        }
    }

    /// Return a cloned snapshot of a partition's local replica state.
    pub fn partition_state(&self, partition: PartitionId) -> PartitionReplicaState {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .partitions
            .get(&partition)
            .cloned()
            .unwrap_or_default()
    }

    /// Return the partition's epoch/sequence watermark, state digest, and all frames with `seq > since_seq`.
    pub fn status_since(&self, partition: PartitionId, since_seq: u64) -> ReplicaStatusResponse {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match guard.partitions.get(&partition) {
            Some(state) => ReplicaStatusResponse {
                partition,
                max_seen_epoch: state.max_seen_epoch,
                applied_seq: state.applied_seq,
                frames: state
                    .log
                    .iter()
                    .filter(|f| f.seq > since_seq)
                    .cloned()
                    .collect(),
                state_digest: state.state_digest(),
            },
            None => ReplicaStatusResponse {
                partition,
                max_seen_epoch: 0,
                applied_seq: 0,
                frames: Vec::new(),
                state_digest: PartitionReplicaState::default().state_digest(),
            },
        }
    }

    /// Install a full partition state snapshot from the leader during anti-entropy catch-up
    /// or incoming-replica onboarding when incremental frames are unavailable (#799 Step 5).
    pub fn install_snapshot(
        &self,
        partition: PartitionId,
        incoming: PartitionReplicaState,
        durability: Durability,
    ) -> Result<InstallReplicaSnapshotResponse, ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let state = guard.partitions.entry(partition).or_default();

        if !faults.disable_epoch_fencing
            && (incoming.max_seen_epoch == 0 || incoming.max_seen_epoch < state.max_seen_epoch)
        {
            return Err(ReplicationError::StaleEpoch {
                partition,
                expected: state.max_seen_epoch,
                got: incoming.max_seen_epoch,
            });
        }

        if incoming.applied_seq < state.applied_seq && incoming.max_seen_epoch == state.max_seen_epoch {
            return Err(ReplicationError::OutOfOrderSeq {
                partition,
                expected: state.applied_seq,
                got: incoming.applied_seq,
            });
        }

        *state = incoming;
        let digest = state.state_digest();
        let sync = durability != Durability::Fast;
        atomic_write_partition(&self.repl_dir, partition, state, sync)
            .map_err(|e| ReplicationError::Storage(e.to_string()))?;

        Ok(InstallReplicaSnapshotResponse::Installed {
            partition,
            max_seen_epoch: state.max_seen_epoch,
            applied_seq: state.applied_seq,
            state_digest: digest,
        })
    }

    /// Roll back the last uncommitted frame `(expected_seq)` if a leader write failed
    /// to reach quorum or was fenced by a higher epoch before returning `200 OK`.
    /// Preserves `max_seen_epoch` so monotonic epoch fencing is never weakened.
    pub fn rollback_uncommitted_frame(
        &self,
        partition: PartitionId,
        expected_seq: u64,
        durability: Durability,
    ) -> Result<(), ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(state) = guard.partitions.get_mut(&partition) else {
            return Ok(());
        };
        if state.applied_seq != expected_seq
            || state.log.last().map(|f| f.seq) != Some(expected_seq)
        {
            return Ok(());
        }
        state.log.pop();
        state.applied_seq = state.log.last().map(|f| f.seq).unwrap_or(0);
        let mut rebuilt = BTreeMap::new();
        for frame in &state.log {
            apply_op_to_objects(&mut rebuilt, &frame.op, frame.epoch, frame.seq);
        }
        state.objects = rebuilt;
        let sync = durability != Durability::Fast;
        atomic_write_partition(&self.repl_dir, partition, state, sync)
            .map_err(|e| ReplicationError::Storage(e.to_string()))
    }

    /// Advance `max_seen_epoch` for `partition` and persist durably.
    pub fn fence_epoch(&self, partition: PartitionId, epoch: Epoch) -> Result<Epoch, ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let state = guard.partitions.entry(partition).or_default();

        if faults.disable_epoch_fencing {
            state.max_seen_epoch = epoch;
        } else {
            let cur = ReplicaLogState {
                max_seen_epoch: state.max_seen_epoch,
                applied_seq: state.applied_seq,
            };
            match replica_log_step(cur, ReplicaLogEvent::AdvanceEpoch { epoch }) {
                Ok(ReplicaLogDecision::EpochAdvanced(next)) => {
                    state.max_seen_epoch = next.max_seen_epoch;
                }
                Ok(_) => {}
                Err(refusal) if refusal.code == STALE_EPOCH.code => {
                    return Err(ReplicationError::StaleEpoch {
                        partition,
                        expected: state.max_seen_epoch,
                        got: epoch,
                    });
                }
                Err(refusal) => {
                    return Err(ReplicationError::InvalidArgument(refusal.why.to_string()));
                }
            }
        }

        atomic_write_partition(&self.repl_dir, partition, state, true)
            .map_err(|e| ReplicationError::Storage(e.to_string()))?;
        Ok(state.max_seen_epoch)
    }

    /// Follower path: enforce epoch fencing and sequence order via [`replica_log_step`],
    /// apply the frame idempotently, and persist according to `durability`.
    pub fn apply_frame(
        &self,
        frame: ReplicationFrame,
        durability: Durability,
    ) -> Result<ReplicateResponse, ReplicationError> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let partition = frame.partition;
        let state = guard.partitions.entry(partition).or_default();
        let sync = durability != Durability::Fast;

        if faults.disable_epoch_fencing {
            apply_op_to_objects(&mut state.objects, &frame.op, frame.epoch, frame.seq);
            state.max_seen_epoch = frame.epoch;
            state.applied_seq = frame.seq;
            state.log.push(frame.clone());
            atomic_write_partition(&self.repl_dir, partition, state, sync)
                .map_err(|e| ReplicationError::Storage(e.to_string()))?;
            return Ok(ReplicateResponse::Ack {
                partition,
                epoch: frame.epoch,
                seq: frame.seq,
                duplicate: false,
                synced: sync,
            });
        }

        let cur = ReplicaLogState {
            max_seen_epoch: state.max_seen_epoch,
            applied_seq: state.applied_seq,
        };
        match replica_log_step(
            cur,
            ReplicaLogEvent::ApplyFrame {
                epoch: frame.epoch,
                seq: frame.seq,
            },
        ) {
            Ok(ReplicaLogDecision::IdempotentDuplicate(_)) => Ok(ReplicateResponse::Ack {
                partition,
                epoch: frame.epoch,
                seq: frame.seq,
                duplicate: true,
                synced: sync,
            }),
            Ok(ReplicaLogDecision::Applied(next)) => {
                apply_op_to_objects(&mut state.objects, &frame.op, frame.epoch, frame.seq);
                state.max_seen_epoch = next.max_seen_epoch;
                state.applied_seq = next.applied_seq;
                state.log.push(frame.clone());
                atomic_write_partition(&self.repl_dir, partition, state, sync)
                    .map_err(|e| ReplicationError::Storage(e.to_string()))?;
                Ok(ReplicateResponse::Ack {
                    partition,
                    epoch: frame.epoch,
                    seq: frame.seq,
                    duplicate: false,
                    synced: sync,
                })
            }
            Ok(ReplicaLogDecision::EpochAdvanced(_)) => {
                Err(ReplicationError::InvalidArgument("unexpected EpochAdvanced".to_string()))
            }
            Err(refusal) if refusal.code == STALE_EPOCH.code => Err(ReplicationError::StaleEpoch {
                partition,
                expected: state.max_seen_epoch,
                got: frame.epoch,
            }),
            Err(refusal) if refusal.code == REPLICATION_SEQ_GAP.code => {
                Err(ReplicationError::OutOfOrderSeq {
                    partition,
                    expected: state.applied_seq.saturating_add(1),
                    got: frame.seq,
                })
            }
            Err(refusal) => Err(ReplicationError::InvalidArgument(refusal.why.to_string())),
        }
    }

    /// Leader local path: check preconditions, assign monotonically increasing `(epoch, seq)`,
    /// apply locally, and persist according to `durability`.
    pub fn prepare_and_apply_leader_write(
        &self,
        partition: PartitionId,
        epoch: Epoch,
        op: ReplicationOp,
        durability: Durability,
    ) -> Result<ReplicationFrame, ReplicationError> {
        self.prepare_and_apply_leader_write_opts(partition, epoch, op, durability, false)
    }

    /// Leader local path with an explicit negative-control toggle to bypass CAS preconditions.
    pub fn prepare_and_apply_leader_write_opts(
        &self,
        partition: PartitionId,
        epoch: Epoch,
        op: ReplicationOp,
        durability: Durability,
        skip_precondition: bool,
    ) -> Result<ReplicationFrame, ReplicationError> {
        #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
        let skip_precondition = {
            let _ = skip_precondition;
            false
        };
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let faults = guard.faults();
        let state = guard.partitions.entry(partition).or_default();

        if !faults.disable_epoch_fencing && (epoch == 0 || epoch < state.max_seen_epoch) {
            return Err(ReplicationError::StaleEpoch {
                partition,
                expected: state.max_seen_epoch,
                got: epoch,
            });
        }

        if !skip_precondition {
            check_precondition(&state.objects, &op)?;
        }

        let seq = state.applied_seq.saturating_add(1);
        let frame = ReplicationFrame {
            partition,
            epoch,
            seq,
            op,
        };

        let sync = durability != Durability::Fast;
        if !faults.disable_epoch_fencing {
            let cur = ReplicaLogState {
                max_seen_epoch: state.max_seen_epoch,
                applied_seq: state.applied_seq,
            };
            match replica_log_step(cur, ReplicaLogEvent::ApplyFrame { epoch, seq }) {
                Ok(ReplicaLogDecision::Applied(next)) => {
                    state.max_seen_epoch = next.max_seen_epoch;
                    state.applied_seq = next.applied_seq;
                }
                Err(refusal) if refusal.code == STALE_EPOCH.code => {
                    return Err(ReplicationError::StaleEpoch {
                        partition,
                        expected: state.max_seen_epoch,
                        got: epoch,
                    });
                }
                other => {
                    return Err(ReplicationError::InvalidArgument(format!(
                        "unexpected leader fsm result: {other:?}"
                    )));
                }
            }
        } else {
            state.max_seen_epoch = epoch;
            state.applied_seq = seq;
        }

        apply_op_to_objects(&mut state.objects, &frame.op, epoch, seq);
        state.log.push(frame.clone());
        atomic_write_partition(&self.repl_dir, partition, state, sync)
            .map_err(|e| ReplicationError::Storage(e.to_string()))?;

        Ok(frame)
    }
}

/// Leader log-shipping driver: validates leadership + lease, applies locally, ships
/// `ReplicateRequest` frames over HTTP/JSON to followers, and waits for the durability quorum.
pub async fn replicate_with_assignment(
    local_node_id: NodeId,
    local_store: &Arc<ReplicaStore>,
    assignment: &PartitionAssignment,
    peer_addrs: &BTreeMap<NodeId, String>,
    op: ReplicationOp,
    durability: Durability,
    now_ms: u64,
) -> Result<ReplicationReceipt, ReplicationError> {
    replicate_with_assignment_opts(
        local_node_id,
        local_store,
        assignment,
        peer_addrs,
        op,
        durability,
        now_ms,
        false,
        false,
    )
    .await
}

/// Leader log-shipping driver with optional negative-control fault toggles (`skip_lease_check`,
/// `skip_precondition`). Rolls back the local uncommitted frame if quorum fails or followers
/// fence the leader with `StaleEpoch`.
#[allow(clippy::too_many_arguments)]
pub async fn replicate_with_assignment_opts(
    local_node_id: NodeId,
    local_store: &Arc<ReplicaStore>,
    assignment: &PartitionAssignment,
    peer_addrs: &BTreeMap<NodeId, String>,
    op: ReplicationOp,
    durability: Durability,
    now_ms: u64,
    skip_lease_check: bool,
    skip_precondition: bool,
) -> Result<ReplicationReceipt, ReplicationError> {
    replicate_with_assignment_opts_with_auth(
        local_node_id,
        local_store,
        assignment,
        peer_addrs,
        op,
        durability,
        now_ms,
        skip_lease_check,
        skip_precondition,
        &ClusterRpcAuth::Disabled,
    )
    .await
}

/// Authenticated leader log-shipping driver with explicit [`ClusterRpcAuth`].
#[allow(clippy::too_many_arguments)]
pub async fn replicate_with_assignment_with_auth(
    local_node_id: NodeId,
    local_store: &Arc<ReplicaStore>,
    assignment: &PartitionAssignment,
    peer_addrs: &BTreeMap<NodeId, String>,
    op: ReplicationOp,
    durability: Durability,
    now_ms: u64,
    rpc_auth: &ClusterRpcAuth,
) -> Result<ReplicationReceipt, ReplicationError> {
    replicate_with_assignment_opts_with_auth(
        local_node_id,
        local_store,
        assignment,
        peer_addrs,
        op,
        durability,
        now_ms,
        false,
        false,
        rpc_auth,
    )
    .await
}

/// Authenticated leader log-shipping driver with optional negative-control fault toggles.
#[allow(clippy::too_many_arguments)]
pub async fn replicate_with_assignment_opts_with_auth(
    local_node_id: NodeId,
    local_store: &Arc<ReplicaStore>,
    assignment: &PartitionAssignment,
    peer_addrs: &BTreeMap<NodeId, String>,
    op: ReplicationOp,
    durability: Durability,
    now_ms: u64,
    skip_lease_check: bool,
    skip_precondition: bool,
    rpc_auth: &ClusterRpcAuth,
) -> Result<ReplicationReceipt, ReplicationError> {
    #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
    let (skip_lease_check, skip_precondition) = {
        let _ = (skip_lease_check, skip_precondition);
        (false, false)
    };
    if assignment.leader != Some(local_node_id) {
        return Err(ReplicationError::NotLeader {
            partition: assignment.partition,
            node_id: local_node_id,
            actual_leader: assignment.leader,
        });
    }
    if !skip_lease_check && now_ms >= assignment.lease_expires_ms {
        return Err(ReplicationError::LeaseExpired {
            partition: assignment.partition,
            epoch: assignment.epoch,
            now_ms,
            lease_expires_ms: assignment.lease_expires_ms,
        });
    }

    let frame = local_store.prepare_and_apply_leader_write_opts(
        assignment.partition,
        assignment.epoch,
        op,
        durability,
        skip_precondition,
    )?;

    let faults = local_store.faults();
    let required_followers = if faults.disable_quorum_wait {
        0
    } else {
        quorum_required_followers(assignment.replicas.len(), durability)
    };
    let required_total = required_followers + 1;

    let mut acked_replicas = vec![local_node_id];
    if required_followers == 0 {
        return Ok(ReplicationReceipt {
            frame,
            acked_replicas,
            required_acks: required_total,
        });
    }

    let followers: Vec<(NodeId, Option<String>)> = assignment
        .replicas
        .iter()
        .copied()
        .filter(|id| *id != local_node_id)
        .map(|id| (id, peer_addrs.get(&id).cloned()))
        .collect();

    if followers.len() < required_followers {
        let _ = local_store.rollback_uncommitted_frame(assignment.partition, frame.seq, durability);
        return Err(ReplicationError::QuorumNotMet {
            partition: assignment.partition,
            required_acks: required_total,
            received_acks: acked_replicas.len(),
            durability,
            details: vec![format!(
                "only {} follower(s) in replica set, need {required_followers}",
                followers.len()
            )],
        });
    }

    let req = ReplicateRequest {
        frame: frame.clone(),
        durability,
    };

    let (tx, mut rx) = mpsc::channel::<(NodeId, Result<ReplicateResponse, String>)>(followers.len());
    let total_followers = followers.len();

    for (follower_id, maybe_addr) in followers {
        let tx_clone = tx.clone();
        let req_clone = req.clone();
        let auth_clone = rpc_auth.clone();
        tokio::spawn(async move {
            let outcome = match maybe_addr {
                Some(addr) => send_replicate_frame_with_auth(&addr, &req_clone, &auth_clone).await,
                None => Err(format!("missing peer address for node {follower_id}")),
            };
            let _ = tx_clone.send((follower_id, outcome)).await;
        });
    }
    drop(tx);

    let mut received_responses = 0usize;
    let mut details = Vec::new();
    while received_responses < total_followers {
        let Some((follower_id, outcome)) = rx.recv().await else {
            break;
        };
        received_responses += 1;
        match outcome {
            Ok(ReplicateResponse::Ack { .. }) => {
                acked_replicas.push(follower_id);
                if acked_replicas.len() >= required_total {
                    return Ok(ReplicationReceipt {
                        frame,
                        acked_replicas,
                        required_acks: required_total,
                    });
                }
            }
            Ok(ReplicateResponse::Rejected(err @ ReplicationError::StaleEpoch { .. })) => {
                let _ = local_store.rollback_uncommitted_frame(
                    assignment.partition,
                    frame.seq,
                    durability,
                );
                return Err(err);
            }
            Ok(ReplicateResponse::Rejected(err)) => {
                details.push(format!("node {follower_id} rejected: {err}"));
            }
            Err(transport_err) => {
                details.push(format!("node {follower_id} unreachable: {transport_err}"));
            }
        }
    }

    let _ = local_store.rollback_uncommitted_frame(assignment.partition, frame.seq, durability);
    Err(ReplicationError::QuorumNotMet {
        partition: assignment.partition,
        required_acks: required_total,
        received_acks: acked_replicas.len(),
        durability,
        details,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quorum_required_followers_matches_durability_modes() {
        assert_eq!(quorum_required_followers(3, Durability::Fast), 0);
        assert_eq!(quorum_required_followers(3, Durability::Group), 1);
        assert_eq!(quorum_required_followers(3, Durability::Strict), 2);

        assert_eq!(quorum_required_followers(5, Durability::Fast), 0);
        assert_eq!(quorum_required_followers(5, Durability::Group), 2);
        assert_eq!(quorum_required_followers(5, Durability::Strict), 4);
    }
}
