//! Application entry point and node lifecycle management.
//!
//! This module encapsulates the main application logic, breaking it out of `main.rs`
//! to provide a cleaner structure and better testability.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use tokio::signal;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::commands::upgrade::postgres::require_supported_major;
use crate::config::constants;
use crate::config::{Config, PgAuthMode};
use crate::gateway::Gateway;
use crate::governor::Governor;
use crate::governor::core::{Core, spawn_component};
use crate::governor::disk_watch::{self, DataDisks, DisksInUse, NodeDisks, takes_a_write};
use crate::governor::network::{RaftRpcClient, RaftRpcServer, RpcService};
use crate::governor::raft::{FenceState, Raft};
use crate::governor::reconciler::{self, Found};
use crate::governor::roster::Roster;
use crate::governor::settlement::SharedFollowing;
use crate::governor::state_machine::NodeId;
use crate::governor::storage::RedbLogStorage;
use crate::governor::support::NodeMeans;
use crate::governor::tls::RaftTlsConfig;
use crate::governor::vitals::Vitals;
use crate::governor::voter_change::SharedVoterChange;
use crate::governor::wal_positions::SharedWalPositions;
use crate::observability::management_api::{ManagementApiState, start_management_api};
use crate::startup::http::{HttpPeers, management_client};
use crate::startup::{self, JoinOptions, Place, Remains, Start};
use crate::supervisor::{
    BackupManager, FenceSession, LivenessProbe, ServerGuard, Supervisor, Whereabouts, data_dir,
    passfile,
};

use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver as _;

/// The main application struct representing a pgbattery node.
#[derive(Debug)]
pub struct App {
    config: Config,
    /// Config file this process was started from; Track B retargets rewrite
    /// its `pg_bin_dir` / `pg_data_dir` keys so the active-PG pointer
    /// survives a restart.
    config_path: Option<PathBuf>,
}

/// Why we exited the main shutdown wait.  The caller uses this to decide
/// whether the process should return 0 (clean user-initiated shutdown) or
/// non-zero (internal failure — let the supervisor restart us).
#[derive(Debug, Clone, Copy)]
enum ShutdownReason {
    /// SIGINT / SIGTERM from outside: return 0.
    ExternalSignal,
    /// A component signalled shutdown via `shutdown_tx` (PG died, fence
    /// failures exceeded threshold, etc.): return non-zero so Docker's
    /// `restart: on-failure` policy restarts us.
    InternalFailure,
}

struct RuntimeChannels {
    leader_tx: watch::Sender<Option<SocketAddr>>,
    leader_rx: watch::Receiver<Option<SocketAddr>>,
    /// Signals a full process-level shutdown (not just task cleanup).
    ///
    /// `send(true)` on this channel is observed by `wait_for_shutdown`, so it
    /// causes `App::run` to return and the process to exit.  Docker's
    /// `restart: on-failure` policy then relaunches us with fresh state.
    ///
    /// **Contract**: send `true` ONLY for a genuinely unrecoverable local
    /// condition — PG supervisor reports the process died, or the lease
    /// enforcement loop can't fence PG for N consecutive ticks.  Do NOT use
    /// this for transient errors (connection glitches, single PG query
    /// failures, etc.) — those should be retried in place.  Spuriously
    /// signalling shutdown causes a full node restart + rejoin, which is
    /// a much more expensive correction than the underlying error.
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
    fence_tx: watch::Sender<FenceState>,
    fence_rx: watch::Receiver<FenceState>,
}

struct DataNodeSpawnInputs {
    governor: Governor,
    raft: Arc<Raft>,
    log: RedbLogStorage,
    cluster_state: Arc<parking_lot::RwLock<crate::governor::state_machine::ClusterState>>,
    postgres_manager: Arc<tokio::sync::Mutex<Supervisor>>,
    backup_manager: Option<Arc<BackupManager>>,
    leader_rx: watch::Receiver<Option<SocketAddr>>,
    fence_rx: watch::Receiver<FenceState>,
    fence_tx: watch::Sender<FenceState>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
    lease_state: crate::governor::SharedLeaseState,
    raft_tls_config: Option<RaftTlsConfig>,
    found: Option<Found>,
}

impl std::fmt::Debug for DataNodeSpawnInputs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataNodeSpawnInputs")
            .field("governor", &self.governor)
            .field("has_backup_manager", &self.backup_manager.is_some())
            .field("leader", &*self.leader_rx.borrow())
            .field("tls_enabled", &self.raft_tls_config.is_some())
            .finish_non_exhaustive()
    }
}

impl App {
    /// Create a new App instance with the given configuration.
    #[must_use]
    pub const fn new(config: Config) -> Self {
        Self {
            config,
            config_path: None,
        }
    }

    /// Record the config file this process was started from, so Track B
    /// retargets can rewrite its path keys durably.
    #[must_use]
    pub fn with_config_path(mut self, path: Option<PathBuf>) -> Self {
        self.config_path = path;
        self
    }

    /// Run the application.
    ///
    /// It returns to the cluster it is in. In none, it founds one with its peers
    /// or joins theirs (`startup::place`); with `bootstrap` it founds one by
    /// itself.
    ///
    /// # Errors
    /// Returns an error if observability setup or the data-node run loop fails.
    pub async fn run(self, bootstrap: bool) -> Result<()> {
        // Initialize observability
        crate::observability::logging::init_logging(self.config.log_json);
        crate::observability::metrics::init_metrics(self.config.metrics_addr)?;
        self.check_postgres().await?;

        self.run_data_node(if bootstrap {
            Start::Bootstrap
        } else {
            Start::Resume
        })
        .await
    }

    /// Run as a data node - full `PostgreSQL` HA.
    ///
    /// How it starts is [`startup::place`]'s to say; `run_join_flow` has joined
    /// before.
    async fn run_data_node(self, start: Start) -> Result<()> {
        let bootstrap = start == Start::Bootstrap;
        self.log_data_node_startup(bootstrap);

        let RuntimeChannels {
            leader_tx,
            leader_rx,
            shutdown_tx,
            shutdown_rx,
            fence_tx,
            fence_rx,
        } = Self::create_runtime_channels();

        // A clone that the last process died in may have filled the disk, and the
        // Raft store may be on the same one.
        data_dir::abandon(&self.config.pg_data_dir).await?;
        let (storage, storage_path) = self.init_raft_storage()?;
        self.warn_if_storage_contends(&storage_path)?;
        self.validate_management_api_security()?;

        let is_member = storage
            .has_membership()
            .map_err(|e| anyhow::anyhow!("Failed to read Raft membership from storage: {e}"))?;

        let mut supervisor =
            Supervisor::new(self.config.supervisor_config(), Arc::new(storage.clone()));
        // Whatever reads the directory from here on finds one database there, and
        // no record of the one before.
        supervisor.complete_replacement().await?;

        let place = {
            let (peers, addrs) = (HttpPeers::new(&self.config)?, self.peer_addrs());
            let ids = (self.config.node_id, self.founder());
            startup::place(&peers, &self, &addrs, ids, is_member, start).await?
        };

        let server = supervisor.server_guard();
        let found = self.start_supervisor(&mut supervisor, place).await?;
        let wal = supervisor.data_dir().join("pg_wal");
        let disks = DataDisks(vec![wal, self.config.get_raft_data_dir()]);
        disk_watch::until_written(&disks).await;

        let raft_tls_config = self.setup_raft_tls()?;
        let lease_state = Self::create_lease_state();
        let fence_tx_for_mgmt = fence_tx.clone();
        let governor = self
            .create_governor(
                storage.clone(),
                leader_tx,
                fence_tx,
                shutdown_rx.clone(),
                lease_state.clone(),
                raft_tls_config.as_ref(),
            )
            .await?;
        if place == Place::Founder {
            self.found_cluster(&governor).await?;
        }

        let raft = Arc::new(governor.raft().clone());
        let cluster_state = governor.cluster_state_ref();
        let backup_manager = self.create_backup_manager();
        let postgres_manager = Arc::new(tokio::sync::Mutex::new(supervisor));

        let handles = self
            .spawn_data_node_tasks(DataNodeSpawnInputs {
                governor,
                raft: raft.clone(),
                log: storage,
                cluster_state: cluster_state.clone(),
                postgres_manager: postgres_manager.clone(),
                backup_manager: backup_manager.clone(),
                leader_rx,
                fence_rx,
                fence_tx: fence_tx_for_mgmt,
                shutdown_tx: shutdown_tx.clone(),
                shutdown_rx: shutdown_rx.clone(),
                lease_state,
                raft_tls_config,
                found,
            })
            .await?;

        info!(
            node_id = self.config.node_id,
            listen_addr = %self.config.listen_addr,
            "pgbattery DATA node is running (lease fencing enabled)"
        );
        if self.is_alone_in(&raft) {
            tokio::spawn(Self::commit_genesis_feature_level(
                raft.clone(),
                cluster_state.clone(),
                self.config.node_id,
            ));
        }

        let reason = self.wait_for_shutdown(shutdown_rx.clone()).await;
        Self::shutdown_data_node(shutdown_tx, handles, server).await?;
        match reason {
            ShutdownReason::ExternalSignal => Ok(()),
            ShutdownReason::InternalFailure => {
                // Exit non-zero so Docker's `restart: on-failure` policy
                // relaunches us.  If we returned Ok here the container
                // would just stay dead after an internal failure, leaving
                // the cluster one node short with no recovery.
                Err(anyhow::anyhow!(
                    "pgbattery exiting after internal failure — expecting process supervisor to restart"
                ))
            }
        }
    }

    /// Whether this node is all of the cluster, as when it has just founded it.
    fn is_alone_in(&self, raft: &Raft) -> bool {
        let membership = Arc::clone(&raft.metrics().borrow_watched().membership_config);
        let mut nodes = membership.membership().nodes().map(|(id, _)| *id);
        nodes.next() == Some(self.config.node_id) && nodes.next().is_none()
    }

    /// A cluster this node founds starts at this binary's feature level.
    ///
    /// Provable locally only while this node is the sole member; every later
    /// joiner is admitted at or above the committed level, and a cluster that
    /// already has other members raises its level through finalize. Runs on
    /// every start as the only member, so a crash before the first commit is
    /// retried.
    async fn commit_genesis_feature_level(
        raft: Arc<Raft>,
        cluster_state: Arc<parking_lot::RwLock<crate::governor::state_machine::ClusterState>>,
        node_id: NodeId,
    ) {
        use crate::governor::propose::{Finalized, finalize_feature_level};
        use crate::governor::state_machine::FEATURE_LEVEL;

        let leading = raft
            .wait(Some(GENESIS_LEADERSHIP_WAIT))
            .metrics(
                |m| m.current_leader == Some(node_id),
                "bootstrap leadership",
            )
            .await;
        let Ok(metrics) = leading else {
            warn!(
                "Bootstrap node did not lead within the genesis window; its feature level \
                 stays uncommitted until `pgbattery cluster finalize-upgrade`"
            );
            return;
        };
        let sole_member = metrics
            .membership_config
            .membership()
            .nodes()
            .map(|(id, _)| *id)
            .eq([node_id]);
        if !sole_member {
            return;
        }
        match finalize_feature_level(&raft, &cluster_state, &[(node_id, Some(FEATURE_LEVEL))]).await
        {
            Ok(Finalized::Raised(level)) => info!(level, "Bootstrapped cluster feature level"),
            Ok(Finalized::AlreadyAt(_)) => {}
            Err(e) => warn!(
                error = %e,
                "Could not commit the bootstrap feature level; run \
                 `pgbattery cluster finalize-upgrade`"
            ),
        }
    }

    fn log_data_node_startup(&self, bootstrap: bool) {
        info!(
            node_id = self.config.node_id,
            listen_addr = %self.config.listen_addr,
            raft_addr = %self.config.raft_addr,
            bootstrap = bootstrap,
            "Starting pgbattery in DATA mode"
        );
        #[allow(clippy::cast_precision_loss, reason = "node_id fits in f64 mantissa")]
        metrics::gauge!("pgbattery_node_id").set(self.config.node_id as f64);
    }

    fn create_runtime_channels() -> RuntimeChannels {
        let (leader_tx, leader_rx) = watch::channel(None::<SocketAddr>);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (fence_tx, fence_rx) = watch::channel(FenceState::unfenced());
        RuntimeChannels {
            leader_tx,
            leader_rx,
            shutdown_tx,
            shutdown_rx,
            fence_tx,
            fence_rx,
        }
    }

    fn validate_management_api_security(&self) -> Result<()> {
        let mgmt_addr = self.config.get_mgmt_addr();
        if mgmt_addr.ip().is_loopback() {
            return Ok(());
        }
        if self
            .config
            .management_api_token
            .as_ref()
            .is_some_and(|token| !token.as_str().trim().is_empty())
        {
            return Ok(());
        }
        anyhow::bail!(
            "management_api_token is required when management API binds to non-loopback address ({mgmt_addr})"
        );
    }

    fn init_raft_storage(&self) -> Result<(RedbLogStorage, PathBuf)> {
        let raft_data_dir = self.config.get_raft_data_dir();
        if !raft_data_dir.exists() {
            std::fs::create_dir_all(&raft_data_dir).map_err(|e| {
                anyhow::anyhow!(
                    "Failed to create raft data dir {}: {}",
                    raft_data_dir.display(),
                    e
                )
            })?;
            info!(path = %raft_data_dir.display(), "Created Raft data directory");
        }

        let storage_path = raft_data_dir.join("raft.db");
        let storage = RedbLogStorage::new(&storage_path)?;
        info!(path = %storage_path.display(), "Opened Raft storage");
        Ok((storage, storage_path))
    }

    fn warn_if_storage_contends(&self, storage_path: &PathBuf) -> Result<()> {
        if !are_paths_on_same_mount(storage_path, &self.config.pg_data_dir)? {
            return Ok(());
        }

        warn!(
            raft_path = %storage_path.display(),
            pg_data_dir = %self.config.pg_data_dir.display(),
            "Raft storage and PostgreSQL data are on the same disk"
        );
        warn!("This can cause I/O contention leading to false failovers");
        warn!("RECOMMENDED: For production, use separate volumes for Raft storage");
        Ok(())
    }

    /// Create and start a new cluster's database. Any other start is the
    /// reconciler's, so that Raft waits for none: returns what it finds here.
    async fn start_supervisor(
        &self,
        supervisor: &mut Supervisor,
        place: Place,
    ) -> Result<Option<Found>> {
        // A full restore interrupted by process death leaves a partial tree at
        // the canonical PGDATA with the intact pre-restore copy staged beside
        // it. Roll that back before probing the directory, so the role
        // detection below reads real data rather than a partial extract.
        crate::supervisor::recover_interrupted_restore(&self.config.pg_data_dir)?;

        if data_dir::holds_database(&self.config.pg_data_dir)? {
            // standby.signal takes precedence: a node demoted to standby stays
            // one, even if --bootstrap was passed.
            if self.config.pg_data_dir.join("standby.signal").exists() {
                info!("Found a standby's data (standby.signal present)");
                return Ok(Some(Found::Standby));
            }
            // Last a primary, so its data may be on a stale timeline by now, and
            // followers may still relay to it (`Driver::start_found`).
            info!("Found a primary's data; starting it, fenced, once no old promise can run");
            return Ok(Some(Found::Primary));
        }

        match place {
            Place::Member => info!(
                data_dir = %self.config.pg_data_dir.display(),
                "No database here; leaving PostgreSQL down for the reconciler to clone \
                 the leader's"
            ),
            Place::Founder => {
                info!("No existing data, will run initdb for new cluster...");
                supervisor.initialize().await?;
                supervisor.start().await?;
            }
        }
        Ok(None)
    }

    /// The disks a commit waits for on this node, wherever `database` is.
    fn disks(&self, database: Whereabouts) -> NodeDisks {
        NodeDisks {
            database,
            raft: self.config.get_raft_data_dir(),
        }
    }

    /// Asks the Raft port of any other node.
    fn peers(&self, tls: Option<&RaftTlsConfig>) -> RaftRpcClient {
        RaftRpcClient::new(tls, self.config.election_timeout_ms)
    }

    /// What tells operators how this node is.
    fn vitals(
        &self,
        postgres: LivenessProbe,
        disks: NodeDisks,
        members: &Arc<parking_lot::RwLock<crate::governor::state_machine::ClusterState>>,
        peers: RaftRpcClient,
    ) -> Vitals {
        Vitals {
            node_id: self.config.node_id,
            postgres,
            takes_a_write: takes_a_write(DisksInUse(disks.clone())),
            disks,
            members: Arc::clone(members),
            peers,
        }
    }

    /// The configured peers' management APIs.
    /// Refuse to run, before this node does anything, on a `PostgreSQL` that is
    /// too old, or without a password it will need: for its own server, and for
    /// each it may have to follow.
    async fn check_postgres(&self) -> Result<()> {
        require_supported_major(&self.config.pg_bin_dir)?;
        if self.config.pg_auth_mode == PgAuthMode::Trust {
            return Ok(());
        }
        let own = SocketAddr::from(([127, 0, 0, 1], self.config.pg_internal_port));
        let peers = self.config.peers.iter().map(|peer| peer.pg_addr);
        let servers = std::iter::once(own).chain(peers);
        Ok(passfile::check(&self.config.pg_user, servers).await?)
    }

    /// Which of the configured nodes founds their cluster: all agree on the
    /// lowest id.
    fn founder(&self) -> NodeId {
        let peers = self.config.peers.iter().map(|peer| peer.id);
        peers.fold(self.config.node_id, NodeId::min)
    }

    fn peer_addrs(&self) -> Vec<String> {
        let peers = self.config.peers.iter();
        peers.map(|p| p.get_mgmt_addr().to_string()).collect()
    }

    fn create_lease_state() -> crate::governor::SharedLeaseState {
        // Single truth for the lease duration: the promotion hold-down in
        // `promote_local_postgres` waits exactly this long after leader loss,
        // so both must read the same constant.
        let duration = crate::governor::DEFAULT_LEASE_DURATION;
        let lease_state = crate::governor::new_shared_lease_with_duration(duration);
        info!(
            duration_ms = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
            "Lease-based fencing enabled"
        );
        lease_state
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "hands the governor every channel and handle it owns, at its one call site"
    )]
    async fn create_governor(
        &self,
        storage: RedbLogStorage,
        leader_tx: watch::Sender<Option<SocketAddr>>,
        fence_tx: watch::Sender<FenceState>,
        shutdown_rx: watch::Receiver<bool>,
        lease_state: crate::governor::SharedLeaseState,
        raft_tls_config: Option<&RaftTlsConfig>,
    ) -> Result<Governor> {
        Governor::new(
            self.config.node_id,
            self.config.get_advertise_raft_addr(),
            self.config.get_advertise_pg_addr(),
            self.config.get_advertise_mgmt_addr(),
            self.config.get_advertise_metrics_addr(),
            self.config.peers.clone(),
            storage,
            leader_tx,
            fence_tx,
            shutdown_rx,
            self.config.election_timeout_ms,
            self.config.heartbeat_interval_ms,
            lease_state,
            self.peers(raft_tls_config),
            &self.config.cluster_id,
            self.config.awaits_write_authority_from.as_deref(),
        )
        .await
        .map_err(anyhow::Error::from)
    }

    async fn found_cluster(&self, governor: &Governor) -> Result<()> {
        let node_id = self.config.node_id;
        info!(node_id, "Initializing single-node Raft cluster");
        let raft_addr = self.config.get_advertise_raft_addr();
        let alone = std::collections::BTreeMap::from([(node_id, BasicNode::new(raft_addr))]);
        if governor.initialize(alone).await? {
            info!("Raft cluster initialized - this node is the leader");
        }
        Ok(())
    }

    fn create_backup_manager(&self) -> Option<Arc<BackupManager>> {
        if !self.config.backup.enabled {
            return None;
        }
        Some(Arc::new(BackupManager::new(self.config.backup.clone())))
    }

    async fn spawn_data_node_tasks(
        &self,
        input: DataNodeSpawnInputs,
    ) -> Result<Vec<JoinHandle<()>>> {
        let DataNodeSpawnInputs {
            governor,
            raft,
            log,
            cluster_state,
            postgres_manager,
            backup_manager,
            leader_rx,
            fence_rx,
            fence_tx,
            shutdown_tx,
            shutdown_rx,
            lease_state,
            raft_tls_config,
            found,
        } = input;

        // Cloned before the gateway takes ownership of these receivers.
        let observer_leader_rx = leader_rx.clone();
        let observer_fence_rx = fence_rx.clone();
        let wal_positions: SharedWalPositions = Arc::default();
        let voter_change: SharedVoterChange = Arc::default();
        let following: SharedFollowing = Arc::default();
        let reconciler = self.build_reconciler(
            (&raft, log),
            &cluster_state,
            &postgres_manager,
            &lease_state,
            (&leader_rx, &fence_rx),
            (&shutdown_tx, &shutdown_rx),
            (Arc::clone(&wal_positions), Arc::clone(&voter_change)),
            Arc::clone(&following),
            self.peers(raft_tls_config.as_ref()),
            found,
        )?;
        let (fence_session, drain, liveness, disks, holdings) = {
            let supervisor = postgres_manager.lock().await;
            (
                supervisor.fence_session(),
                supervisor.fence_session(),
                supervisor.liveness_probe(),
                self.disks(supervisor.whereabouts()),
                supervisor.holdings(),
            )
        };
        let peers = self.peers(raft_tls_config.as_ref());
        let vitals = self.vitals(liveness, disks.clone(), &cluster_state, peers.clone());

        let service = RpcService {
            raft: raft.clone(),
            following,
            lease: Arc::clone(&lease_state),
            peers,
            means: Box::new(NodeMeans::new(disks.clone(), holdings)),
        };
        let (addr, ends) = (self.config.raft_addr, shutdown_rx.clone());
        let rpc_server = RaftRpcServer::new_with_tls(addr, service, raft_tls_config, ends).await?;
        let gateway = self.build_gateway(&leader_rx, fence_rx, &lease_state, &shutdown_rx)?;
        let management_shutdown_rx = shutdown_rx.clone();
        // Held separately from `mgmt_state` so the transition observer below can
        // write to the same buffer the HTTP handlers read.
        let debug_events = Arc::new(crate::observability::debug_events::DebugEventBuffer::new());
        crate::observability::spec_trace::install(self.config.node_id, (*debug_events).clone());
        let mgmt_state = self.build_management_state(
            &raft,
            &cluster_state,
            &lease_state,
            &postgres_manager,
            backup_manager,
            Arc::clone(&debug_events),
            shutdown_tx.clone(),
            fence_tx,
            (wal_positions, voter_change),
            drain,
        );
        let management_addr = self.config.get_mgmt_addr();

        let core = Core {
            governor,
            reconciler,
            fence_session,
            lease: lease_state,
            rpc_server: rpc_server.run(),
            disks,
        };
        let mut components = core.spawn(&shutdown_tx, shutdown_rx.clone());
        components.extend([
            tokio::spawn(vitals.run(shutdown_rx.clone())),
            spawn_component("gateway", &shutdown_tx, async move { gateway.run().await }),
            spawn_component(
                "management-api",
                &shutdown_tx,
                start_management_api(management_addr, mgmt_state, management_shutdown_rx),
            ),
            Self::spawn_transition_observer(
                self.config.node_id,
                debug_events,
                observer_leader_rx,
                observer_fence_rx,
                shutdown_rx,
            ),
        ]);
        Ok(components)
    }

    /// The node reconciler, wired to this node's handles and clients.
    ///
    /// A management token that cannot be a header value used to fall back to
    /// a tokenless client whose every report 401'd; it is refused here.
    #[allow(
        clippy::type_complexity,
        clippy::too_many_arguments,
        reason = "paired channel ends and shared handles, named at the one call site"
    )]
    fn build_reconciler(
        &self,
        (raft, log): (&Arc<Raft>, RedbLogStorage),
        cluster_state: &Arc<parking_lot::RwLock<crate::governor::state_machine::ClusterState>>,
        postgres: &Arc<tokio::sync::Mutex<Supervisor>>,
        lease: &crate::governor::SharedLeaseState,
        (leader_rx, fence_rx): (
            &watch::Receiver<Option<SocketAddr>>,
            &watch::Receiver<FenceState>,
        ),
        (shutdown_tx, shutdown_rx): (&watch::Sender<bool>, &watch::Receiver<bool>),
        (wal_positions, voter_change): (SharedWalPositions, SharedVoterChange),
        following: SharedFollowing,
        peers: RaftRpcClient,
        found: Option<Found>,
    ) -> Result<reconciler::Driver<Supervisor, reconciler::HttpManagement>> {
        let token = self
            .config
            .management_api_token
            .as_ref()
            .map(|s| s.as_str().to_string());
        let report_client = management_client(Duration::from_secs(2), token.as_deref())?;
        // A yield waits for the handover inside the endpoint.
        let yield_client = management_client(
            Duration::from_secs(constants::LEADERSHIP_YIELD_CLIENT_TIMEOUT_SECS),
            token.as_deref(),
        )?;
        Ok(reconciler::Driver {
            reconciler: reconciler::NodeReconciler::new(
                self.config.node_id,
                self.config.get_advertise_pg_addr(),
                Arc::clone(cluster_state),
                lease.clone(),
                reconciler::ClientFenceConfig {
                    roles: self.config.client_fence_roles.clone(),
                    cluster_id: Arc::from(self.config.cluster_id.as_str()),
                    awaits_write_authority_from: self
                        .config
                        .awaits_write_authority_from
                        .as_deref()
                        .map(Arc::from),
                },
                self.config
                    .async_fallback_after_ms
                    .map(Duration::from_millis),
                wal_positions,
                voter_change,
                following,
            ),
            postgres: Arc::clone(postgres),
            raft: Arc::clone(raft),
            log,
            leader_rx: leader_rx.clone(),
            fence_rx: fence_rx.clone(),
            shutdown_rx: shutdown_rx.clone(),
            shutdown_tx: shutdown_tx.clone(),
            management: reconciler::HttpManagement {
                report_client,
                yield_client,
                // The bind address can be a wildcard, so the yield's self-call
                // is aimed at loopback on the same port.
                mgmt_port: self.config.get_mgmt_addr().port(),
            },
            peers,
            found,
        })
    }

    fn build_gateway(
        &self,
        leader_rx: &watch::Receiver<Option<SocketAddr>>,
        fence_rx: watch::Receiver<FenceState>,
        lease_state: &crate::governor::SharedLeaseState,
        shutdown_rx: &watch::Receiver<bool>,
    ) -> Result<Gateway> {
        Gateway::new(
            self.config.gateway_config(),
            leader_rx.clone(),
            fence_rx,
            lease_state.clone(),
            shutdown_rx.clone(),
        )
        .map_err(anyhow::Error::from)
    }

    /// Shut down all data node components.
    ///
    /// Components shut down concurrently via a shared signal. This is safe because:
    /// - The lease ends at once, so the gateway rejects new writes and the fence closes them
    /// - Each component handles its own cleanup (drain connections, stop PG, etc.)
    /// - The fence ends last, and leaves no PostgreSQL behind
    /// - The 30s timeout prevents hung components from blocking indefinitely,
    ///   and `server` ends what they did not
    async fn shutdown_data_node(
        shutdown_tx: watch::Sender<bool>,
        components: Vec<JoinHandle<()>>,
        server: ServerGuard,
    ) -> Result<()> {
        info!("Shutting down data node...");
        shutdown_tx.send(true)?;

        let shutdown_result = tokio::time::timeout(Duration::from_secs(30), async {
            for component in components {
                // Each logs its own failure as it ends.
                drop(component.await);
            }
        })
        .await;

        if shutdown_result.is_ok() {
            info!("Data node components shut down cleanly");
        } else {
            error!("Data node shutdown timeout after 30s");
            error!("Some components may still be running - check for hung tasks");
        }
        drop(server);
        info!("Data node shutdown complete");
        Ok(())
    }

    /// Setup Raft TLS configuration if enabled.
    /// When TLS is enabled, mTLS is required - cert, key, and CA are all mandatory.
    fn setup_raft_tls(&self) -> Result<Option<RaftTlsConfig>> {
        if self.config.raft_tls_enabled {
            let cert_path = self.config.raft_tls_cert_path.as_ref().ok_or_else(|| {
                anyhow::anyhow!("raft_tls_cert_path required when raft_tls_enabled=true")
            })?;
            let key_path = self.config.raft_tls_key_path.as_ref().ok_or_else(|| {
                anyhow::anyhow!("raft_tls_key_path required when raft_tls_enabled=true")
            })?;
            let ca_path = self.config.raft_tls_ca_path.as_ref().ok_or_else(|| {
                anyhow::anyhow!(
                    "raft_tls_ca_path required when raft_tls_enabled=true (mTLS is mandatory)"
                )
            })?;

            let tls_config = RaftTlsConfig::new(cert_path, key_path, ca_path)?;
            info!("Raft TLS enabled");
            Ok(Some(tls_config))
        } else {
            Ok(None)
        }
    }

    /// Assemble the state the management API serves from.
    ///
    /// `debug_events` arrives as an already-shared `Arc` rather than being
    /// constructed here: this struct is moved into `start_management_api`, so a
    /// buffer created inline would be reachable only by the handlers that read
    /// it, and every emitter would be uncallable.
    #[allow(
        clippy::too_many_arguments,
        reason = "management state wires many independent handles at once"
    )]
    fn build_management_state(
        &self,
        raft: &Arc<Raft>,
        cluster_state: &Arc<parking_lot::RwLock<crate::governor::state_machine::ClusterState>>,
        lease: &crate::governor::SharedLeaseState,
        postgres_manager: &Arc<tokio::sync::Mutex<Supervisor>>,
        backup_manager: Option<Arc<BackupManager>>,
        debug_events: Arc<crate::observability::debug_events::DebugEventBuffer>,
        shutdown_tx: watch::Sender<bool>,
        fence_tx: watch::Sender<FenceState>,
        (wal_positions, voter_change): (SharedWalPositions, SharedVoterChange),
        drain: FenceSession,
    ) -> Arc<ManagementApiState> {
        let roster = Roster {
            node_id: self.config.node_id,
            raft: raft.clone(),
            cluster_state: cluster_state.clone(),
            lease: lease.clone(),
            wal_positions,
            primary: Box::new(drain),
            voter_change,
            lock: tokio::sync::Mutex::new(()),
        };
        Arc::new(ManagementApiState {
            node_id: self.config.node_id,
            roster: Arc::new(roster),
            raft: raft.clone(),
            cluster_state: cluster_state.clone(),
            lease: lease.clone(),
            postgres_manager: Some(postgres_manager.clone()),
            backup_manager,
            management_api_token: self.config.management_api_token.clone(),
            debug_events,
            transfer_lock: tokio::sync::Mutex::new(()),
            backup_lock: tokio::sync::Mutex::new(()),
            upgrade_lock: tokio::sync::Mutex::new(()),
            shutdown_tx,
            // clock-lint: allow — brute-force rate-limit window, decides nothing
            // about write authority.
            auth_failures: parking_lot::Mutex::new((Instant::now(), 0)),
            pg_paths: parking_lot::Mutex::new(Some(
                crate::observability::management_api::PgPaths {
                    bin_dir: self.config.pg_bin_dir.clone(),
                    data_dir: self.config.pg_data_dir.clone(),
                    bin_dirs: self.config.pg_bin_dirs.clone(),
                    wal_archive_dir: self.config.backup.wal_archive_dir.clone(),
                    port: self.config.pg_internal_port,
                    user: self.config.pg_user.clone(),
                },
            )),
            config_path: self.config_path.clone(),
            fence_tx,
            cluster_id: Arc::from(self.config.cluster_id.as_str()),
            awaits_write_authority_from: self
                .config
                .awaits_write_authority_from
                .as_deref()
                .map(Arc::from),
            client_fence_roles: self.config.client_fence_roles.clone(),
            accept_unverified_self_upgrade: self.config.accept_unverified_self_upgrade,
        })
    }

    fn spawn_transition_observer(
        node_id: NodeId,
        events: Arc<crate::observability::debug_events::DebugEventBuffer>,
        leader_rx: watch::Receiver<Option<SocketAddr>>,
        fence_rx: watch::Receiver<FenceState>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        tokio::spawn(Self::run_transition_observer(
            node_id,
            events,
            leader_rx,
            fence_rx,
            shutdown_rx,
        ))
    }

    /// Record leader and fence transitions into the debug-event buffer.
    ///
    /// Observes the `watch` channels the gateway and lease enforcer already
    /// consume, rather than threading the buffer through the transition sites
    /// themselves. That keeps the split-brain-prevention core free of
    /// observability edits: a bug here can drop an event but cannot change a
    /// fencing decision.
    ///
    /// `watch` is lossy by design — it holds the latest value, not a queue — so
    /// a transition that is superseded before this task wakes is not recorded.
    /// That is the right trade for the safety paths (they must never block on a
    /// slow observer) and the reason this stream is a debugging aid rather than
    /// an audit log.
    async fn run_transition_observer(
        node_id: NodeId,
        events: Arc<crate::observability::debug_events::DebugEventBuffer>,
        mut leader_rx: watch::Receiver<Option<SocketAddr>>,
        mut fence_rx: watch::Receiver<FenceState>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let mut last_leader = *leader_rx.borrow();
        let mut last_fence = *fence_rx.borrow();
        loop {
            tokio::select! {
                changed = leader_rx.changed() => {
                    if changed.is_err() {
                        return; // sender dropped: the governor is gone
                    }
                    let new_leader = *leader_rx.borrow();
                    if new_leader != last_leader {
                        events.leader_change(
                            node_id,
                            last_leader.map(|addr| u64::from(addr.port())),
                            new_leader.map(|addr| u64::from(addr.port())),
                        );
                        last_leader = new_leader;
                    }
                }
                changed = fence_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    let new_fence = *fence_rx.borrow();
                    if new_fence != last_fence {
                        let reason = if new_fence.upgrade_frozen {
                            "upgrade-freeze"
                        } else if new_fence.has_quorum {
                            "lease"
                        } else {
                            "quorum-loss"
                        };
                        events.fence_change(node_id, new_fence.fenced || new_fence.upgrade_frozen, reason);
                        last_fence = new_fence;
                    }
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        return;
                    }
                }
            }
        }
    }

    /// Wait for shutdown signal (Ctrl+C or SIGTERM).
    async fn wait_for_shutdown(&self, mut shutdown_rx: watch::Receiver<bool>) -> ShutdownReason {
        // If shutdown was already signaled (e.g. PG died during setup, or a
        // supervisor task triggered it before we parked here), return
        // immediately — don't wait for an OS signal that may never come.
        if *shutdown_rx.borrow() {
            info!("Shutdown already requested by an internal component");
            return ShutdownReason::InternalFailure;
        }
        tokio::select! {
            _ = signal::ctrl_c() => {
                info!("Received SIGINT");
                ShutdownReason::ExternalSignal
            }
            reason = async {
                #[cfg(unix)]
                {
                    match signal::unix::signal(signal::unix::SignalKind::terminate()) {
                        Ok(mut sigterm) => {
                            sigterm.recv().await;
                            ShutdownReason::ExternalSignal
                        }
                        Err(e) => {
                            // Don't park on `pending::<()>` — that would leave
                            // the process unstoppable via SIGTERM forever, and
                            // combined with `restart: on-failure` it would
                            // hide a real init bug. Surface it as an internal
                            // failure so the supervisor (Docker, systemd)
                            // restarts us cleanly.
                            error!(error = %e, "Failed to register SIGTERM handler — exiting");
                            ShutdownReason::InternalFailure
                        }
                    }
                }
                #[cfg(not(unix))]
                {
                    std::future::pending::<()>().await;
                    ShutdownReason::ExternalSignal
                }
            } => {
                info!(?reason, "Signal-watcher branch fired");
                reason
            }
            // Internal components (e.g. supervisor on PG death) can trigger
            // shutdown via shutdown_tx.  Without this branch the main loop
            // would ignore it and pgbattery would linger as a zombie leader
            // after PG crashes, with RaftCore dead but the management API
            // still serving stale state.
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("Internal shutdown requested (component failure)");
                }
                ShutdownReason::InternalFailure
            }
        }
    }

    /// Join an existing cluster, or resume in it.
    ///
    /// The running node does the rest, as for any member: its reconciler has its
    /// database follow the leader's, or clones that if it has none, and with
    /// `voter` the leader promotes it once it is caught up (committed voter
    /// intent, recorded at registration).
    ///
    /// # Errors
    /// Returns an error if the local database is not shown to be the cluster's,
    /// the peer's list contradicts an operator who vouches for this node, or
    /// registration or node startup fails.
    pub async fn run_join_flow(self, told: JoinOptions) -> Result<()> {
        crate::observability::logging::init_logging(self.config.log_json);
        crate::observability::metrics::init_metrics(self.config.metrics_addr)?;
        self.check_postgres().await?;
        let (peers, others) = (HttpPeers::new(&self.config)?, self.peer_addrs());
        let node_id = self.config.node_id;
        let start = startup::join(&peers, &self, node_id, &told, &others).await?;
        drop(peers);
        self.run_data_node(start).await
    }
}

impl Remains for App {
    fn has_raft_membership(&self) -> Result<bool> {
        let path = self.config.get_raft_data_dir().join("raft.db");
        Ok(path.exists() && RedbLogStorage::new(&path)?.has_membership()?)
    }

    fn data_dir(&self) -> &Path {
        &self.config.pg_data_dir
    }

    fn holds_database(&self) -> Result<bool> {
        Ok(data_dir::holds_database(&self.config.pg_data_dir)?)
    }

    /// Read from the control file: this runs before `PostgreSQL` starts.
    async fn lineage(&self) -> Option<u64> {
        let (bin_dir, data_dir) = (&self.config.pg_bin_dir, &self.config.pg_data_dir);
        match crate::supervisor::read_system_identifier(bin_dir, data_dir).await {
            Ok(lineage) => lineage,
            Err(e) => {
                warn!(error = %e, "Could not read the local cluster lineage");
                None
            }
        }
    }
}

/// How long a bootstrap node waits to lead its own one-member cluster before
/// leaving the genesis feature level to an explicit finalize.
const GENESIS_LEADERSHIP_WAIT: Duration = Duration::from_secs(30);

/// Check if two paths are on the same filesystem mount point.
///
/// Returns true if both paths are on the same device/filesystem, which could
/// lead to I/O contention issues between Raft and `PostgreSQL`.
#[cfg(unix)]
fn are_paths_on_same_mount(path1: &PathBuf, path2: &PathBuf) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;

    // Get the device ID for both paths
    // If either path doesn't exist yet, check parent directories
    let get_device_id = |p: &PathBuf| -> Result<u64> {
        let mut current = p.clone();
        loop {
            if let Ok(metadata) = std::fs::metadata(&current) {
                return Ok(metadata.dev());
            }
            // Path doesn't exist, try parent
            match current.parent() {
                Some(parent) => current = parent.to_path_buf(),
                None => anyhow::bail!("Could not determine device ID for path: {}", p.display()),
            }
        }
    };

    let dev1 = get_device_id(path1)?;
    let dev2 = get_device_id(path2)?;

    Ok(dev1 == dev2)
}

/// Non-Unix platforms: always return true (conservative warning)
#[cfg(not(unix))]
fn are_paths_on_same_mount(_path1: &PathBuf, _path2: &PathBuf) -> Result<bool> {
    Ok(true)
}

// `is_local_leader` reads `RaftMetrics::current_leader` (docs/STATE_MACHINE.md).
// Constructing a real `Raft` in a unit test is non-trivial; live behavior is
// exercised by the chaos / failover suite in `testing/ci_matrix.yaml`.

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code asserts on known-good values and panics are the failure signal"
)]
pub(crate) mod tests {
    use super::{
        App, Arc, Found, HttpPeers, JoinOptions, Place, RedbLogStorage, Supervisor, data_dir,
        startup, watch,
    };
    use crate::observability::management_api::{ClusterIdentityResponse, LeaderResponse};
    use axum::http::StatusCode;
    use axum::routing::{get, post};
    use std::path::Path;
    use std::process::Command;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// A node with its data in `dir` and no `PostgreSQL` programs to run there.
    fn app_in(dir: &Path) -> App {
        let file = dir.join("pgbattery.toml");
        let toml = format!(
            r#"
            listen_addr = "127.0.0.1:5432"
            raft_addr = "127.0.0.1:5433"
            metrics_addr = "127.0.0.1:9090"
            pg_data_dir = "{0}/data"
            pg_bin_dir = "{0}"
            pg_auth_mode = "trust"
            "#,
            dir.display()
        );
        std::fs::write(&file, toml).unwrap();
        App::new(crate::config::Config::load_from(file.to_str().unwrap()).unwrap())
    }

    /// Write `script` as a program. By another process: a file this one has open
    /// for writing cannot run while a child of another test holds it too.
    pub(crate) fn stand_in(program: &Path, script: &str) {
        let write = "printf '#!/bin/sh\\n%s\\n' \"$1\" > \"$0\" && chmod +x \"$0\"";
        let written = Command::new("sh")
            .args(["-c", write])
            .arg(program)
            .arg(script)
            .status();
        assert!(written.unwrap().success());
    }

    /// Before it touches anything: 14 cannot say where a crashed server's WAL
    /// ends.
    #[tokio::test]
    async fn a_node_refuses_a_postgresql_that_is_too_old() {
        let dir = tempfile::tempdir().unwrap();
        let app = app_in(dir.path());
        for (version, runs) in [("14.19", false), ("15.0", true), ("19.1", true)] {
            let says = format!("echo \"postgres (PostgreSQL) {version}\"");
            stand_in(&dir.path().join("postgres"), &says);
            let checked = app.check_postgres().await;
            assert_eq!(checked.is_ok(), runs, "{version}: {checked:?}");
        }
    }

    /// What has the supervisor may never return, and then nobody stops it.
    #[tokio::test]
    async fn no_server_is_left_behind_by_a_component_that_never_ends() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(data.join("pg_wal")).unwrap();
        std::fs::write(data.join("PG_VERSION"), "18").unwrap();
        for file in ["standby.signal", "postgresql.conf", "pg_hba.conf"] {
            std::fs::write(data.join(file), "").unwrap();
        }
        // `postgres -C` only names a setting.
        let postgres = "case \"$*\" in *' -C '*) ;; *) echo $$ > \"$0.pid\"; exec sleep 600;; esac";
        stand_in(&dir.path().join("postgres"), postgres);
        let is_ready = "test -s \"$(dirname \"$0\")/postgres.pid\"";
        stand_in(&dir.path().join("pg_isready"), is_ready);
        stand_in(&dir.path().join("pg_controldata"), "exit 1");
        let store = Arc::new(RedbLogStorage::new(dir.path().join("raft.db")).unwrap());
        let config = app_in(dir.path()).config.supervisor_config();
        let mut supervisor = Supervisor::new(config, store);
        supervisor.start().await.unwrap();
        let pid = std::fs::read_to_string(dir.path().join("postgres.pid")).unwrap();
        let runs = || {
            let asked = Command::new("ps")
                .args(["-o", "stat=", "-p", pid.trim()])
                .output();
            let state = String::from_utf8(asked.unwrap().stdout).unwrap();
            !state.trim().is_empty() && !state.contains('Z')
        };
        assert!(runs());

        let server = supervisor.server_guard();
        let never_ends = tokio::spawn(async move {
            let _supervisor = supervisor;
            std::future::pending::<()>().await;
        });
        tokio::time::pause();
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        App::shutdown_data_node(shutdown_tx, vec![never_ends], server)
            .await
            .unwrap();
        assert!(!runs());
    }

    /// A member whose clone was cut short starts again, and mints no lineage of
    /// its own, as a founder does: there is no `initdb` here, so that fails.
    #[tokio::test]
    async fn a_member_without_a_database_waits_for_the_leaders() {
        let dir = tempfile::tempdir().unwrap();
        let app = app_in(dir.path());
        let store = Arc::new(RedbLogStorage::new(dir.path().join("raft.db")).unwrap());
        let mut supervisor = Supervisor::new(app.config.supervisor_config(), store);
        let member = app.start_supervisor(&mut supervisor, Place::Member).await;
        assert_eq!(member.unwrap(), None);
        let founder = app.start_supervisor(&mut supervisor, Place::Founder).await;
        founder.unwrap_err();
    }

    /// Raft waits for neither. Followers may still relay to a primary on the
    /// word of the process before this one, and a standby can wait for WAL that
    /// nobody has. There is no `PostgreSQL` here to start: it would fail.
    #[tokio::test]
    async fn a_database_found_at_boot_is_left_for_the_reconcile_loop() {
        let dir = tempfile::tempdir().unwrap();
        let app = app_in(dir.path());
        let data = dir.path().join("data");
        std::fs::create_dir(&data).unwrap();
        std::fs::write(data.join("PG_VERSION"), "18").unwrap();
        let store = Arc::new(RedbLogStorage::new(dir.path().join("raft.db")).unwrap());
        let mut supervisor = Supervisor::new(app.config.supervisor_config(), store);
        let found = app.start_supervisor(&mut supervisor, Place::Member);
        assert_eq!(found.await.unwrap(), Some(Found::Primary));

        std::fs::write(data.join("standby.signal"), "").unwrap();
        let found = app.start_supervisor(&mut supervisor, Place::Member);
        assert_eq!(found.await.unwrap(), Some(Found::Standby));
        assert!(
            !data.join("postgresql.auto.conf").exists(),
            "it was started"
        );
    }

    /// A leader on the cluster of lineage 7 that answers every join with
    /// `status`, and how many it was asked.
    async fn leader_answering(status: StatusCode) -> (String, Arc<AtomicU32>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let asked = Arc::new(AtomicU32::new(0));
        let joins = Arc::clone(&asked);
        let leader = LeaderResponse {
            leader_id: Some(2),
            leader_addr: None,
            leader_pg_addr: None,
            leader_mgmt_addr: Some(addr.clone()),
        };
        let identity = ClusterIdentityResponse {
            node_id: 2,
            cluster_lineage: Some(7),
        };
        let join = move || {
            joins.fetch_add(1, Ordering::Relaxed);
            std::future::ready(status)
        };
        let leader = serde_json::to_string(&leader).unwrap();
        let identity = serde_json::to_string(&identity).unwrap();
        let api = axum::Router::new()
            .route("/api/v1/cluster/leader", get(leader))
            .route("/api/v1/cluster/identity", get(identity))
            .route("/api/v1/cluster/join", post(join));
        tokio::spawn(async move { axum::serve(listener, api).await });
        (addr, asked)
    }

    /// It may hold the last copy of an acknowledged write, which a leader that
    /// has not opened waits for. One of another cluster is never replaced.
    #[tokio::test]
    async fn a_node_that_asks_to_join_keeps_its_database() {
        for (status, lineage, asks) in [
            (StatusCode::CONFLICT, Some(7), true),
            (StatusCode::OK, Some(7), true),
            (StatusCode::OK, Some(8), false),
            (StatusCode::OK, None, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("data");
            std::fs::create_dir_all(data.join("global")).unwrap();
            std::fs::write(data.join("PG_VERSION"), "18").unwrap();
            if let Some(lineage) = lineage {
                std::fs::write(data.join("global/pg_control"), "").unwrap();
                let says = format!("echo Database system identifier: {lineage}");
                stand_in(&dir.path().join("pg_controldata"), &says);
            }
            let (leader, asked) = leader_answering(status).await;
            let app = app_in(dir.path());
            let peers = HttpPeers::new(&app.config).unwrap();
            let node_id = app.config.node_id;
            let told = JoinOptions {
                peer: leader,
                ..JoinOptions::default()
            };
            let joined = startup::join(&peers, &app, node_id, &told, &[]).await;
            assert_eq!(joined.is_ok(), asks && status.is_success());
            assert_eq!(asked.load(Ordering::Relaxed), u32::from(asks));
            assert!(
                data_dir::holds_database(&data).unwrap(),
                "answered {status}, lineage {lineage:?}"
            );
        }
    }

    /// The debug-event endpoint returned an empty list for the whole life of
    /// the project: five emitters were defined and none was reachable, because
    /// the buffer lived inside the `ManagementApiState` that `app.rs` moves
    /// into `start_management_api`. These drive the observer directly and
    /// assert it records, so "the endpoint is wired to something" is checked
    /// rather than assumed.
    mod transition_observer {
        use crate::app::App;
        use crate::governor::core::spawn_component;
        use crate::governor::raft::FenceState;
        use crate::observability::debug_events::DebugEventBuffer;
        use std::net::SocketAddr;
        use std::sync::Arc;
        use tokio::sync::watch;

        fn addr(port: u16) -> SocketAddr {
            SocketAddr::from(([127, 0, 0, 1], port))
        }

        /// Wait for at least one event, then stop the observer.
        ///
        /// The observer snapshots current state when it starts, so a value sent
        /// before it is scheduled is absorbed as the baseline rather than seen
        /// as a change. Callers therefore send *two* distinct values: whichever
        /// one the task snapshots, the other is unambiguously a transition. No
        /// sleep gates the assertion — the wait is bounded so a regression fails
        /// as a timeout rather than hanging.
        async fn observe_until_event(
            events: &Arc<DebugEventBuffer>,
            handle: tokio::task::JoinHandle<()>,
            shutdown_tx: &watch::Sender<bool>,
        ) {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            while events.current_seq() == 0 && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            shutdown_tx.send(true).unwrap();
            drop(tokio::time::timeout(std::time::Duration::from_secs(5), handle).await);
        }

        #[tokio::test]
        async fn a_component_that_ends_takes_the_node_down() {
            for panics in [false, true] {
                let (shutdown_tx, shutdown_rx) = watch::channel(false);
                let ends = std::future::poll_fn(move |_| {
                    assert!(!panics, "lease fence bug");
                    std::task::Poll::Ready(Err::<(), _>("raft core stopped"))
                });
                spawn_component("test", &shutdown_tx, ends).await.unwrap();
                assert!(*shutdown_rx.borrow(), "outlived it (panics: {panics})");
            }
        }

        #[tokio::test]
        async fn records_a_leader_change() {
            let events = Arc::new(DebugEventBuffer::new());
            let (leader_tx, leader_rx) = watch::channel(None::<SocketAddr>);
            let (_fence_tx, fence_rx) = watch::channel(FenceState::unfenced());
            let (shutdown_tx, shutdown_rx) = watch::channel(false);

            let handle = tokio::spawn(App::run_transition_observer(
                7,
                Arc::clone(&events),
                leader_rx,
                fence_rx,
                shutdown_rx,
            ));
            // Let the observer reach its first await and snapshot the baseline.
            // Without this the sends land before it is ever scheduled, it
            // snapshots the final value, and sees no transition at all.
            tokio::task::yield_now().await;
            leader_tx.send(Some(addr(5434))).unwrap();
            observe_until_event(&events, handle, &shutdown_tx).await;

            let recorded = events.get_last(10);
            assert!(!recorded.is_empty(), "observer recorded nothing");
            let last = recorded.last().unwrap();
            assert_eq!(last.event_type, "leader_change");
            assert_eq!(last.data.get("new_leader"), Some(&serde_json::json!(5434)));
        }

        #[tokio::test]
        async fn records_a_fence_change_with_its_cause() {
            let events = Arc::new(DebugEventBuffer::new());
            let (_leader_tx, leader_rx) = watch::channel(None::<SocketAddr>);
            let (fence_tx, fence_rx) = watch::channel(FenceState::unfenced());
            let (shutdown_tx, shutdown_rx) = watch::channel(false);

            let handle = tokio::spawn(App::run_transition_observer(
                7,
                Arc::clone(&events),
                leader_rx,
                fence_rx,
                shutdown_rx,
            ));
            tokio::task::yield_now().await;
            // Quorum loss: no new leader is coming to lift this fence, which is
            // the distinction an operator reading the stream needs.
            fence_tx
                .send(FenceState {
                    fenced: true,
                    has_quorum: false,
                    ..FenceState::unfenced()
                })
                .unwrap();
            observe_until_event(&events, handle, &shutdown_tx).await;

            let recorded = events.get_last(10);
            assert!(!recorded.is_empty(), "observer recorded nothing");
            let last = recorded.last().unwrap();
            assert_eq!(last.event_type, "fence");
            assert_eq!(
                last.data.get("reason"),
                Some(&serde_json::json!("quorum-loss"))
            );
        }

        #[tokio::test]
        async fn ignores_a_resend_of_the_same_value() {
            // `watch` fires on send, not on change, so without the equality
            // guard a steady cluster would fill the buffer with duplicates and
            // push the real transitions out of a bounded ring.
            let events = Arc::new(DebugEventBuffer::new());
            let (_leader_tx, leader_rx) = watch::channel(None::<SocketAddr>);
            let (fence_tx, fence_rx) = watch::channel(FenceState::unfenced());
            let (shutdown_tx, shutdown_rx) = watch::channel(false);

            let handle = tokio::spawn(App::run_transition_observer(
                7,
                Arc::clone(&events),
                leader_rx,
                fence_rx,
                shutdown_rx,
            ));
            tokio::task::yield_now().await;
            for _ in 0..5 {
                fence_tx.send(FenceState::unfenced()).unwrap();
            }
            // A real transition after the resends. Asserting only "nothing was
            // recorded" would pass just as well against an observer that never
            // ran at all — the whole point of the loop above is that the task
            // saw those sends and declined them, so the run has to leave proof
            // it was alive.
            fence_tx
                .send(FenceState {
                    fenced: true,
                    ..FenceState::unfenced()
                })
                .unwrap();
            observe_until_event(&events, handle, &shutdown_tx).await;

            let recorded = events.get_last(10);
            assert_eq!(
                recorded.len(),
                1,
                "expected only the real transition, got {recorded:?}"
            );
            let only = recorded.first().unwrap();
            assert_eq!(only.event_type, "fence");
            assert_eq!(
                only.data.get("reason"),
                Some(&serde_json::json!("lease")),
                "the recorded event is not the transition that followed the resends"
            );
        }
    }
}
