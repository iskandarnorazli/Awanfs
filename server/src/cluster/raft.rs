//! Durable `openraft` consensus control plane persisted under `<data-dir>/cluster/`
//! using atomic `tmp + fsync + rename` (`CLUSTERING.md` Section 9, #799 Step 2).
//!
//! Never modifies volume or needle files (`FORMAT_VERSION` remains untouched).

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs::{self, File};
use std::io::{self, Cursor, Write};
use std::net::SocketAddr;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use openraft::storage::{LogFlushed, LogState, RaftLogStorage, RaftStateMachine, Snapshot};
use openraft::{
    BasicNode, Config, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, OptionalSend, Raft,
    RaftLogReader, RaftSnapshotBuilder, SnapshotMeta, StorageError, StorageIOError,
    StoredMembership, Vote,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{watch, Mutex, RwLock};
use tokio::task::JoinHandle;

use crate::clock::{Clock, ClockGuard, SystemClock};
use crate::cluster::partition_store::PartitionStoreConfig;
use crate::cluster::repair::{
    PartitionConsistencyReport, PartitionRepairResult, RebalanceReport, RepairCoordinator,
    RepairCycleReport, RepairError,
};
use crate::cluster::replication::{
    replicate_with_assignment_with_auth, ReplicaStore, ReplicationError, ReplicationOp,
    ReplicationReceipt,
};
use crate::cluster::router::{
    ClusterRequest, ClusterResponse, ClusterRouter, ForwardedS3Handler, RouterError,
};
use crate::cluster::rpc::{
    serve_rpc_tls_with_hostcheck, serve_rpc_with_auth_and_hostcheck, ClusterRpcAuth,
    HttpNetworkFactory,
};
use crate::cluster::state::ClusterState;
use crate::cluster::types::{
    ClusterSnapshot, ControlCommand, ControlResponse, NodeId, NodeInfo, PartitionAssignment,
    PartitionId,
};
use crate::volume::Durability;

openraft::declare_raft_types!(
    pub ControlTypeConfig:
        D = ControlCommand,
        R = ControlResponse,
        NodeId = NodeId,
        Node = BasicNode,
        Entry = Entry<ControlTypeConfig>,
        SnapshotData = Cursor<Vec<u8>>,
        AsyncRuntime = openraft::TokioRuntime,
);

/// Concrete `openraft::Raft` handle for the cluster control plane.
pub type ControlRaft = Raft<ControlTypeConfig>;

/// Dependency-inverted sink notified whenever the Raft control-plane state machine applies
/// log entries or installs a snapshot, keeping S3 bucket/config projections lock-stepped
/// across every node without `cluster_control` importing `http_s3_router` (#897).
pub trait BucketProjectionSink: Send + Sync + 'static {
    fn sync_from_cluster_snapshot(&self, snap: &ClusterSnapshot);
}

/// Tunable Raft timing and security parameters for the control plane.
#[derive(Clone)]
pub struct ControlPlaneConfig {
    pub heartbeat_interval_ms: u64,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub snapshot_policy_logs: u64,
    /// Peer RPC authentication policy. Must be explicitly set (fail-closed by default, H2 / D6).
    pub rpc_auth: Option<ClusterRpcAuth>,
    /// Additional DNS hostnames or leading-wildcard patterns (`*.awanfs.svc.cluster.local`)
    /// accepted in the HTTP `Host` header of internal cluster RPCs alongside IP literals and
    /// `localhost`/`*.localhost`.
    pub allowed_rpc_hosts: Vec<String>,
    /// Optional per-partition AWN3/rlog/memory-budget settings (`None` uses defaults + env).
    pub partition_store_config: Option<PartitionStoreConfig>,
    /// Optional shared server clock for partition volumes and lease checks.
    pub clock: Option<Arc<dyn Clock>>,
    /// Optional local forward-clock-jump guard (`ClockGuard`, #800, #873).
    pub clock_guard: Option<Arc<ClockGuard>>,
}

impl Debug for ControlPlaneConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlPlaneConfig")
            .field("heartbeat_interval_ms", &self.heartbeat_interval_ms)
            .field("election_timeout_min_ms", &self.election_timeout_min_ms)
            .field("election_timeout_max_ms", &self.election_timeout_max_ms)
            .field("snapshot_policy_logs", &self.snapshot_policy_logs)
            .field("rpc_auth", &self.rpc_auth)
            .field("allowed_rpc_hosts", &self.allowed_rpc_hosts)
            .field("partition_store_config", &self.partition_store_config)
            .finish()
    }
}

impl Default for ControlPlaneConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval_ms: 150,
            election_timeout_min_ms: 450,
            election_timeout_max_ms: 900,
            snapshot_policy_logs: 500,
            rpc_auth: None,
            allowed_rpc_hosts: Vec::new(),
            partition_store_config: None,
            clock: None,
            clock_guard: None,
        }
    }
}

/// Atomically persist JSON to `path` via `<path>.tmp` + `sync_all` + `rename`.
fn atomic_write_json<T: Serialize>(path: &Path, value: &T) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp_path = path.with_extension("json.tmp");
    let bytes = serde_json::to_vec(value)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    {
        let mut f = File::create(&tmp_path)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp_path, path)?;
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

fn read_json_if_exists<T: for<'de> Deserialize<'de>>(path: &Path) -> io::Result<Option<T>> {
    match fs::read(path) {
        Ok(bytes) => {
            let val = serde_json::from_slice(&bytes)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
            Ok(Some(val))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct PersistedLog {
    vote: Option<Vote<NodeId>>,
    committed: Option<LogId<NodeId>>,
    last_purged_log_id: Option<LogId<NodeId>>,
    logs: BTreeMap<u64, Entry<ControlTypeConfig>>,
}

/// File-backed `RaftLogStorage` storing Raft vote and log entries in `<data-dir>/cluster/raft_log.json`.
#[derive(Debug, Clone)]
pub struct FileLogStore {
    path: PathBuf,
    inner: Arc<Mutex<PersistedLog>>,
}

impl FileLogStore {
    pub fn open(cluster_dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(cluster_dir)?;
        let path = cluster_dir.join("raft_log.json");
        let data = read_json_if_exists::<PersistedLog>(&path)?.unwrap_or_default();
        Ok(Self {
            path,
            inner: Arc::new(Mutex::new(data)),
        })
    }

    fn persist(path: &Path, data: &PersistedLog) -> io::Result<()> {
        atomic_write_json(path, data)
    }

    fn storage_write_err(subject: ErrorSubject<NodeId>, e: io::Error) -> StorageError<NodeId> {
        StorageError::IO {
            source: StorageIOError::new(subject, ErrorVerb::Write, openraft::AnyError::new(&e)),
        }
    }
}

impl RaftLogReader<ControlTypeConfig> for FileLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<ControlTypeConfig>>, StorageError<NodeId>> {
        let guard = self.inner.lock().await;
        Ok(guard.logs.range(range).map(|(_, v)| v.clone()).collect())
    }
}

impl RaftLogStorage<ControlTypeConfig> for FileLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<ControlTypeConfig>, StorageError<NodeId>> {
        let guard = self.inner.lock().await;
        let last_log_id = guard
            .logs
            .iter()
            .next_back()
            .map(|(_, ent)| ent.log_id)
            .or(guard.last_purged_log_id);
        Ok(LogState {
            last_purged_log_id: guard.last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut guard = self.inner.lock().await;
        guard.vote = Some(*vote);
        Self::persist(&self.path, &guard).map_err(|e| Self::storage_write_err(ErrorSubject::Vote, e))
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        let guard = self.inner.lock().await;
        Ok(guard.vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        let mut guard = self.inner.lock().await;
        guard.committed = committed;
        Self::persist(&self.path, &guard).map_err(|e| Self::storage_write_err(ErrorSubject::Logs, e))
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        let guard = self.inner.lock().await;
        Ok(guard.committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<ControlTypeConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<ControlTypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut guard = self.inner.lock().await;
        for entry in entries {
            guard.logs.insert(entry.log_id.index, entry);
        }
        Self::persist(&self.path, &guard)
            .map_err(|e| Self::storage_write_err(ErrorSubject::Logs, e))?;
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut guard = self.inner.lock().await;
        let keys: Vec<u64> = guard.logs.range(log_id.index..).map(|(k, _)| *k).collect();
        for k in keys {
            guard.logs.remove(&k);
        }
        Self::persist(&self.path, &guard).map_err(|e| Self::storage_write_err(ErrorSubject::Logs, e))
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut guard = self.inner.lock().await;
        guard.last_purged_log_id = Some(log_id);
        let keys: Vec<u64> = guard.logs.range(..=log_id.index).map(|(k, _)| *k).collect();
        for k in keys {
            guard.logs.remove(&k);
        }
        Self::persist(&self.path, &guard).map_err(|e| Self::storage_write_err(ErrorSubject::Logs, e))
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct PersistedStateMachine {
    last_applied_log: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
    state: ClusterSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedSnapshot {
    meta: SnapshotMeta<NodeId, BasicNode>,
    data: Vec<u8>,
}

/// File-backed `RaftStateMachine` persisting applied state and snapshots in `<data-dir>/cluster/`.
#[derive(Clone)]
pub struct FileStateMachine {
    sm_path: PathBuf,
    snap_path: PathBuf,
    inner: Arc<RwLock<StateMachineInner>>,
    latest_snap: Arc<std::sync::RwLock<Arc<ClusterSnapshot>>>,
    bucket_sink: Arc<std::sync::Mutex<Option<Arc<dyn BucketProjectionSink>>>>,
    change_tx: Arc<watch::Sender<u64>>,
}

impl Debug for FileStateMachine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileStateMachine")
            .field("sm_path", &self.sm_path)
            .field("snap_path", &self.snap_path)
            .finish()
    }
}

#[derive(Debug)]
struct StateMachineInner {
    last_applied_log: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
    state: ClusterState,
    current_snapshot: Option<PersistedSnapshot>,
    snapshot_idx: u64,
}

impl FileStateMachine {
    pub fn open(cluster_dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(cluster_dir)?;
        let sm_path = cluster_dir.join("raft_sm.json");
        let snap_path = cluster_dir.join("raft_snapshot.json");
        let persisted = read_json_if_exists::<PersistedStateMachine>(&sm_path)?.unwrap_or_default();
        let current_snapshot = read_json_if_exists::<PersistedSnapshot>(&snap_path)?;
        let (change_tx, _rx) = watch::channel(0u64);
        let initial_snap = Arc::new(persisted.state.clone());
        Ok(Self {
            sm_path,
            snap_path,
            inner: Arc::new(RwLock::new(StateMachineInner {
                last_applied_log: persisted.last_applied_log,
                last_membership: persisted.last_membership,
                state: ClusterState::from_snapshot(persisted.state),
                current_snapshot,
                snapshot_idx: 0,
            })),
            latest_snap: Arc::new(std::sync::RwLock::new(initial_snap)),
            bucket_sink: Arc::new(std::sync::Mutex::new(None)),
            change_tx: Arc::new(change_tx),
        })
    }

    /// Attach a [`BucketProjectionSink`] and immediately project the current Raft snapshot into it.
    pub async fn attach_bucket_sink(&self, sink: Arc<dyn BucketProjectionSink>) {
        let snap = self.read_snapshot().await;
        sink.sync_from_cluster_snapshot(&snap);
        *self.bucket_sink.lock().unwrap_or_else(|e| e.into_inner()) = Some(sink);
    }

    /// Subscribe to a monotonic notification counter incremented on every Raft `apply` or `install_snapshot`.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.change_tx.subscribe()
    }

    /// Non-blocking snapshot of the latest applied Raft control-plane state (for live `CheckLeaseOnCommit`).
    pub fn latest_snapshot(&self) -> Arc<ClusterSnapshot> {
        Arc::clone(&self.latest_snap.read().unwrap_or_else(|e| e.into_inner()))
    }

    fn notify_snapshot(&self, snap: &ClusterSnapshot) {
        *self.latest_snap.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(snap.clone());
        if let Some(sink) = self
            .bucket_sink
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            sink.sync_from_cluster_snapshot(snap);
        }
        let next = self.change_tx.borrow().wrapping_add(1);
        let _ = self.change_tx.send(next);
    }

    pub async fn read_snapshot(&self) -> ClusterSnapshot {
        self.inner.read().await.state.snapshot()
    }

    fn persist_sm(path: &Path, inner: &StateMachineInner) -> io::Result<()> {
        let doc = PersistedStateMachine {
            last_applied_log: inner.last_applied_log,
            last_membership: inner.last_membership.clone(),
            state: inner.state.snapshot(),
        };
        atomic_write_json(path, &doc)
    }

    fn sm_write_err(e: io::Error) -> StorageError<NodeId> {
        StorageError::IO {
            source: StorageIOError::new(
                ErrorSubject::StateMachine,
                ErrorVerb::Write,
                openraft::AnyError::new(&e),
            ),
        }
    }
}

impl RaftSnapshotBuilder<ControlTypeConfig> for FileStateMachine {
    async fn build_snapshot(
        &mut self,
    ) -> Result<Snapshot<ControlTypeConfig>, StorageError<NodeId>> {
        let mut guard = self.inner.write().await;
        guard.snapshot_idx += 1;
        let snapshot_id = match guard.last_applied_log {
            Some(log_id) => format!("{}-{}-{}", log_id.leader_id, log_id.index, guard.snapshot_idx),
            None => format!("empty-{}", guard.snapshot_idx),
        };
        let data = serde_json::to_vec(&guard.state.snapshot()).map_err(|e| StorageError::IO {
            source: StorageIOError::new(
                ErrorSubject::StateMachine,
                ErrorVerb::Read,
                openraft::AnyError::new(&e),
            ),
        })?;
        let meta = SnapshotMeta {
            last_log_id: guard.last_applied_log,
            last_membership: guard.last_membership.clone(),
            snapshot_id,
        };
        let persisted = PersistedSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        };
        atomic_write_json(&self.snap_path, &persisted).map_err(|e| StorageError::IO {
            source: StorageIOError::new(
                ErrorSubject::Snapshot(Some(meta.signature())),
                ErrorVerb::Write,
                openraft::AnyError::new(&e),
            ),
        })?;
        guard.current_snapshot = Some(persisted);
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

impl RaftStateMachine<ControlTypeConfig> for FileStateMachine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, BasicNode>), StorageError<NodeId>>
    {
        let guard = self.inner.read().await;
        Ok((guard.last_applied_log, guard.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<ControlResponse>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<ControlTypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let (responses, snap) = {
            let mut guard = self.inner.write().await;
            let mut responses = Vec::new();
            for entry in entries {
                guard.last_applied_log = Some(entry.log_id);
                match entry.payload {
                    EntryPayload::Blank => responses.push(ControlResponse::Ok),
                    EntryPayload::Normal(cmd) => responses.push(guard.state.apply(cmd)),
                    EntryPayload::Membership(mem) => {
                        guard.last_membership = StoredMembership::new(Some(entry.log_id), mem);
                        responses.push(ControlResponse::Ok);
                    }
                }
            }
            Self::persist_sm(&self.sm_path, &guard).map_err(Self::sm_write_err)?;
            (responses, guard.state.snapshot())
        };
        self.notify_snapshot(&snap);
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<NodeId>> {
        let data = snapshot.into_inner();
        let snap: ClusterSnapshot = serde_json::from_slice(&data).map_err(|e| StorageError::IO {
            source: StorageIOError::new(
                ErrorSubject::Snapshot(Some(meta.signature())),
                ErrorVerb::Read,
                openraft::AnyError::new(&e),
            ),
        })?;
        let projected = {
            let mut guard = self.inner.write().await;
            guard.last_applied_log = meta.last_log_id;
            guard.last_membership = meta.last_membership.clone();
            guard.state = ClusterState::from_snapshot(snap);
            let persisted = PersistedSnapshot {
                meta: meta.clone(),
                data,
            };
            atomic_write_json(&self.snap_path, &persisted).map_err(|e| StorageError::IO {
                source: StorageIOError::new(
                    ErrorSubject::Snapshot(Some(meta.signature())),
                    ErrorVerb::Write,
                    openraft::AnyError::new(&e),
                ),
            })?;
            Self::persist_sm(&self.sm_path, &guard).map_err(Self::sm_write_err)?;
            guard.current_snapshot = Some(persisted);
            guard.state.snapshot()
        };
        self.notify_snapshot(&projected);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<ControlTypeConfig>>, StorageError<NodeId>> {
        let guard = self.inner.read().await;
        Ok(guard.current_snapshot.as_ref().map(|s| Snapshot {
            meta: s.meta.clone(),
            snapshot: Box::new(Cursor::new(s.data.clone())),
        }))
    }
}

/// A running control-plane Raft member with its HTTP/JSON peer RPC listener,
/// partition replica store, cluster request router, and repair/rebalance coordinator.
pub struct ControlPlaneNode {
    node_id: NodeId,
    addr: SocketAddr,
    raft: ControlRaft,
    sm: FileStateMachine,
    replica_store: Arc<ReplicaStore>,
    router: Arc<ClusterRouter>,
    repair: Arc<RepairCoordinator>,
    shutdown_tx: watch::Sender<bool>,
    rpc_handle: JoinHandle<()>,
}

impl ControlPlaneNode {
    /// Start a control-plane member storing Raft and replication state in `<data_dir>/cluster/`.
    pub async fn start(
        node_id: NodeId,
        bind_addr: SocketAddr,
        data_dir: &Path,
        cfg: ControlPlaneConfig,
    ) -> io::Result<Self> {
        let rpc_auth = match cfg.rpc_auth {
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "ControlPlaneNode::start requires explicit rpc_auth (ClusterRpcAuth::SharedSecret)",
                ));
            }
            Some(ClusterRpcAuth::SharedSecret(ref s)) if s.is_empty() => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cluster RPC shared secret must not be empty",
                ));
            }
            Some(ClusterRpcAuth::Disabled) if !bind_addr.ip().is_loopback() => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "ClusterRpcAuth::Disabled is only permitted on loopback bind addresses",
                ));
            }
            Some(auth) => auth,
        };

        let cluster_dir = data_dir.join("cluster");
        let log_store = FileLogStore::open(&cluster_dir)?;
        let sm = FileStateMachine::open(&cluster_dir)?;
        let clock: Arc<dyn Clock> = cfg
            .clock
            .clone()
            .unwrap_or_else(|| Arc::new(SystemClock));
        let replica_store = match cfg.partition_store_config {
            Some(ps_cfg) => Arc::new(ReplicaStore::open_with_config(
                &cluster_dir,
                ps_cfg,
                Arc::clone(&clock),
            )?),
            None => Arc::new(ReplicaStore::open(&cluster_dir)?),
        };

        let raft_cfg = Config {
            cluster_name: "awanfs-control".to_string(),
            heartbeat_interval: cfg.heartbeat_interval_ms,
            election_timeout_min: cfg.election_timeout_min_ms,
            election_timeout_max: cfg.election_timeout_max_ms,
            snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(cfg.snapshot_policy_logs),
            ..Default::default()
        };
        let raft_cfg = Arc::new(
            raft_cfg
                .validate()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?,
        );

        let network = HttpNetworkFactory::with_auth(rpc_auth.clone());
        let raft = Raft::new(node_id, raft_cfg, network, log_store, sm.clone())
            .await
            .map_err(|e| io::Error::other(e.to_string()))?;

        let mut router_builder = ClusterRouter::new(
            node_id,
            raft.clone(),
            sm.clone(),
            replica_store.clone(),
        )
        .with_rpc_auth(rpc_auth.clone());
        if let Some(guard) = cfg.clock_guard.clone() {
            router_builder = router_builder.with_clock_guard(Arc::clone(&clock), guard);
        }
        let router = Arc::new(router_builder);
        let repair = Arc::new(
            RepairCoordinator::new(
                node_id,
                sm.clone(),
                replica_store.clone(),
                router.clone(),
            )
            .with_rpc_auth(rpc_auth.clone()),
        );

        let hostcheck = crate::hostcheck::HostCheck::with_allowed_hosts(&cfg.allowed_rpc_hosts);
        let listener = TcpListener::bind(bind_addr).await?;
        let addr = listener.local_addr()?;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let rpc_handle = if let Some(server_tls) = rpc_auth.server_tls() {
            let acceptor = tokio_rustls::TlsAcceptor::from(server_tls);
            tokio::spawn(serve_rpc_tls_with_hostcheck(
                listener,
                acceptor,
                raft.clone(),
                replica_store.clone(),
                router.clone(),
                rpc_auth,
                hostcheck,
                shutdown_rx,
            ))
        } else {
            tokio::spawn(serve_rpc_with_auth_and_hostcheck(
                listener,
                raft.clone(),
                replica_store.clone(),
                router.clone(),
                rpc_auth,
                hostcheck,
                shutdown_rx,
            ))
        };

        Ok(Self {
            node_id,
            addr,
            raft,
            sm,
            replica_store,
            router,
            repair,
            shutdown_tx,
            rpc_handle,
        })
    }

    pub async fn attach_bucket_sink(&self, sink: Arc<dyn BucketProjectionSink>) {
        self.sm.attach_bucket_sink(sink).await;
    }

    pub fn set_s3_forward_handler(&self, handler: Arc<dyn ForwardedS3Handler>) {
        self.router.set_s3_forward_handler(handler);
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn raft(&self) -> &ControlRaft {
        &self.raft
    }

    pub fn state_machine(&self) -> &FileStateMachine {
        &self.sm
    }

    pub fn replica_store(&self) -> &Arc<ReplicaStore> {
        &self.replica_store
    }

    pub fn router(&self) -> &Arc<ClusterRouter> {
        &self.router
    }

    pub fn repair(&self) -> &Arc<RepairCoordinator> {
        &self.repair
    }

    /// Run a leader-driven anti-entropy catch-up pass for one partition (#799 Step 5).
    pub async fn repair_partition_followers(
        &self,
        partition: PartitionId,
        now_ms: u64,
    ) -> Result<PartitionRepairResult, RepairError> {
        self.repair
            .repair_partition_followers(partition, now_ms)
            .await
    }

    /// Run one full anti-entropy repair cycle across all partitions led by this node (#799 Step 5).
    pub async fn run_repair_cycle(&self, now_ms: u64) -> RepairCycleReport {
        self.repair.run_repair_cycle(now_ms).await
    }

    /// Rebalance partitions across healthy nodes using safe two-phase moves (#799 Step 5).
    pub async fn rebalance_cluster(
        &self,
        exclude_nodes: &[NodeId],
        balance_leaders: bool,
        now_ms: u64,
        lease_duration_ms: u64,
    ) -> RebalanceReport {
        self.repair
            .rebalance_cluster(exclude_nodes, balance_leaders, now_ms, lease_duration_ms)
            .await
    }

    /// Gracefully drain `node_id` from all partition replica sets and leaderships (#799 Step 5).
    pub async fn drain_node(
        &self,
        node_id: NodeId,
        now_ms: u64,
        lease_duration_ms: u64,
    ) -> Result<RebalanceReport, RepairError> {
        self.repair
            .drain_node(node_id, now_ms, lease_duration_ms)
            .await
    }

    /// Gracefully hand over partition leadership to `to_leader` at `epoch + 1` (#799 Step 5).
    pub async fn handover_partition_lease(
        &self,
        partition: PartitionId,
        to_leader: NodeId,
        now_ms: u64,
        lease_duration_ms: u64,
    ) -> Result<PartitionAssignment, RepairError> {
        self.repair
            .handover_partition_lease(partition, to_leader, now_ms, lease_duration_ms)
            .await
    }

    /// Verify all replicas of `partition` match the leader's watermark and state digest (#799 Step 5).
    pub async fn verify_partition_consistency(
        &self,
        partition: PartitionId,
    ) -> Result<PartitionConsistencyReport, RepairError> {
        self.repair.verify_partition_consistency(partition).await
    }

    /// Add a new node to the Raft control plane (as learner, optionally promoted to voter)
    /// and register it in the cluster membership table (#799 Step 5).
    /// Must be called on the current Raft leader.
    pub async fn add_member(&self, info: NodeInfo, promote_voter: bool) -> Result<(), String> {
        let node_id = info.id;
        let basic = BasicNode {
            addr: info.addr.clone(),
        };
        self.raft
            .add_learner(node_id, basic, true)
            .await
            .map_err(|e| format!("add_learner({node_id}): {e}"))?;

        if promote_voter {
            let mut voters: std::collections::BTreeSet<NodeId> = self
                .raft
                .metrics()
                .borrow()
                .membership_config
                .membership()
                .voter_ids()
                .collect();
            voters.insert(node_id);
            self.raft
                .change_membership(voters, true)
                .await
                .map_err(|e| format!("change_membership({node_id}): {e}"))?;
        }

        let resp = self.write(ControlCommand::RegisterNode(info)).await?;
        match resp {
            ControlResponse::Ok => Ok(()),
            other => Err(format!("unexpected RegisterNode response: {other:?}")),
        }
    }

    /// Execute a cluster-routed S3 request (PUT/GET/HEAD/DELETE/CAS) on any node (#799 Step 4).
    pub async fn handle_request(
        &self,
        req: ClusterRequest,
        now_ms: u64,
    ) -> Result<ClusterResponse, RouterError> {
        self.router.handle_request(req, now_ms).await
    }

    /// Perform automatic partition leader failover on this replica (#799 Step 4).
    pub async fn failover_partition(
        &self,
        partition: PartitionId,
        now_ms: u64,
        lease_duration_ms: u64,
    ) -> Result<PartitionAssignment, RouterError> {
        self.router
            .failover_partition(partition, now_ms, lease_duration_ms)
            .await
    }

    /// Submit a control-plane command, forwarding to the current Raft leader if needed.
    pub async fn submit_control_command(
        &self,
        cmd: ControlCommand,
    ) -> Result<ControlResponse, String> {
        self.router.submit_control_command(cmd).await
    }

    /// Replicate a partition mutation from this leader node to its replica set under `durability` (#799 Step 3).
    pub async fn replicate_write(
        &self,
        partition: PartitionId,
        op: ReplicationOp,
        durability: Durability,
        now_ms: u64,
    ) -> Result<ReplicationReceipt, ReplicationError> {
        let snap = self.read_state().await;
        let Some(assignment) = snap.partitions.get(&partition) else {
            return Err(ReplicationError::NoSuchPartition(partition));
        };
        let peer_addrs: BTreeMap<NodeId, String> = snap
            .nodes
            .iter()
            .map(|(&id, info)| (id, info.addr.clone()))
            .collect();
        replicate_with_assignment_with_auth(
            self.node_id,
            &self.replica_store,
            assignment,
            &peer_addrs,
            op,
            durability,
            now_ms,
            self.router.rpc_auth(),
        )
        .await
    }

    /// Bootstrap a new cluster with the initial voting member set.
    pub async fn initialize(&self, members: BTreeMap<NodeId, BasicNode>) -> Result<(), String> {
        self.raft.initialize(members).await.map_err(|e| e.to_string())
    }

    /// Submit a control-plane command to the Raft cluster (must be called on the leader).
    pub async fn write(&self, cmd: ControlCommand) -> Result<ControlResponse, String> {
        let resp = self
            .raft
            .client_write(cmd)
            .await
            .map_err(|e| e.to_string())?;
        Ok(resp.data)
    }

    /// Read the local state machine's current snapshot of nodes, partitions, and leases.
    pub async fn read_state(&self) -> ClusterSnapshot {
        self.sm.read_snapshot().await
    }

    /// Return the node's currently known Raft leader id, if any.
    pub fn current_leader(&self) -> Option<NodeId> {
        self.raft.metrics().borrow().current_leader
    }

    /// True if this node is currently the Raft leader.
    pub fn is_leader(&self) -> bool {
        self.current_leader() == Some(self.node_id)
    }

    /// Gracefully stop the RPC server and Raft node.
    pub async fn shutdown(self) -> Result<(), String> {
        let _ = self.shutdown_tx.send(true);
        let res = self.raft.shutdown().await.map_err(|e| e.to_string());
        let _ = self.rpc_handle.await;
        res
    }
}
