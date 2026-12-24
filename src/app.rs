//! Application entry point and node lifecycle management.
//!
//! This module encapsulates the main application logic, breaking it out of `main.rs`
//! to provide a cleaner structure and better testability.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use std::error::Error as StdError;
use tokio::signal;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::cluster::MemberRole;
use crate::config::Config;
use crate::config::constants;
use crate::gateway::Gateway;
use crate::governor::Governor;
use crate::governor::core::{Core, spawn_component};
use crate::governor::network::{RaftRpcClient, RaftRpcServer};
use crate::governor::raft::{FenceState, Raft};
use crate::governor::reconciler;
use crate::governor::settlement::SharedFollowing;
use crate::governor::state_machine::NodeId;
use crate::governor::storage::RedbLogStorage;
use crate::governor::tls::RaftTlsConfig;
use crate::governor::voter_change::SharedVoterChange;
use crate::governor::wal_positions::SharedWalPositions;
use crate::observability::management_api::{
    LeaderResponse, ManagementApiState, MemberInfo, start_management_api,
};
use crate::supervisor::{BackupManager, FenceSession, GivenUpStore as _, Supervisor, data_dir};

use openraft::BasicNode;

/// The main application struct representing a pgbattery node.
#[derive(Debug)]
pub struct App {
    config: Config,
    /// Config file this process was started from; Track B retargets rewrite
    /// its `pg_bin_dir` / `pg_data_dir` keys so the active-PG pointer
    /// survives a restart.
    config_path: Option<PathBuf>,
}

/// How this process came to run the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Start {
    /// May found a cluster if there is none to return to.
    Bootstrap,
    Resume,
    /// The leader has just taken this node in with an empty log.
    Joined,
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
    found_primary: bool,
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
    /// If `bootstrap` is true, this node initializes a new single-node cluster
    /// (runs initdb if needed, creates Raft membership with only self).
    /// Other nodes should use `pgbattery join --peer <addr>` to join.
    ///
    /// # Errors
    /// Returns an error if observability setup or the data-node run loop fails.
    pub async fn run(self, bootstrap: bool) -> Result<()> {
        // Initialize observability
        crate::observability::logging::init_logging(self.config.log_json);
        crate::observability::metrics::init_metrics(self.config.metrics_addr)?;

        self.run_data_node(if bootstrap {
            Start::Bootstrap
        } else {
            Start::Resume
        })
        .await
    }

    /// Run as a data node - full `PostgreSQL` HA.
    ///
    /// Simplified startup without bespoke bootstrap protocol:
    /// - `--bootstrap`: Initialize new single-node cluster (run initdb if needed)
    /// - Normal: Start with existing data (error if no data exists)
    /// - Join flow handled separately by `run_join_flow`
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

        let (storage, storage_path) = self.init_raft_storage()?;
        self.warn_if_storage_contends(&storage_path)?;
        self.validate_management_api_security()?;

        let is_member = storage
            .has_membership()
            .map_err(|e| anyhow::anyhow!("Failed to read Raft membership from storage: {e}"))?;

        let mut supervisor =
            Supervisor::new(self.config.supervisor_config(), Arc::new(storage.clone()));
        let found_primary = self
            .start_supervisor(&mut supervisor, start, is_member)
            .await?;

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
        self.initialize_membership(&governor, start, is_member)
            .await?;

        let raft = Arc::new(governor.raft().clone());
        let cluster_state = governor.cluster_state_ref();
        let postgres_manager = Arc::new(tokio::sync::Mutex::new(supervisor));
        let backup_manager = self.create_backup_manager();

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
                found_primary,
            })
            .await?;

        info!(
            node_id = self.config.node_id,
            listen_addr = %self.config.listen_addr,
            "pgbattery DATA node is running (lease fencing enabled)"
        );
        if bootstrap {
            tokio::spawn(Self::commit_genesis_feature_level(
                raft.clone(),
                cluster_state.clone(),
                self.config.node_id,
            ));
        }

        let reason = self.wait_for_shutdown(shutdown_rx.clone()).await;
        self.shutdown_data_node(shutdown_tx, handles).await?;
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

    /// A cluster this node bootstraps starts at this binary's feature level.
    ///
    /// Provable locally only while this node is the sole member; every later
    /// joiner is admitted at or above the committed level, and a cluster that
    /// already has other members raises its level through finalize. Runs on
    /// every bootstrap start, so a crash before the first commit is retried.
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

    /// Start a stored standby, or leave `PostgreSQL` down for the reconcile
    /// loop to repair against the leader.
    ///
    /// `PostgreSQL` refuses to open a standby whose last checkpoint sits on
    /// the leader's timeline fork rather than before it, and refuses it again
    /// at every start. Failing here makes that a restart loop with no repair
    /// in it: `demote` can rewind or rebuild the directory onto the leader,
    /// and Raft has not started yet, so this path does not know who that is.
    async fn start_standby_or_defer_repair(supervisor: &mut Supervisor) {
        if let Err(e) = supervisor.start().await {
            metrics::counter!("pgbattery_standby_start_deferred_to_repair").increment(1);
            error!(
                error = %e,
                "Stored standby did not open — leaving PostgreSQL down for the reconcile \
                 loop to repair it against the leader"
            );
        }
    }

    /// Start `PostgreSQL`, or leave it down for the reconcile loop. Returns
    /// whether that one is to start a primary found here.
    async fn start_supervisor(
        &self,
        supervisor: &mut Supervisor,
        start: Start,
        is_member: bool,
    ) -> Result<bool> {
        // A full restore interrupted by process death leaves a partial tree at
        // the canonical PGDATA with the intact pre-restore copy staged beside
        // it. Roll that back before probing the directory, so the role
        // detection below reads real data rather than a partial extract.
        crate::supervisor::recover_interrupted_restore(&self.config.pg_data_dir)?;
        // Nor may a rewind that died with the process pass for a primary's: it
        // removes `standby.signal` before it copies.
        supervisor.give_up_half_rewound().await?;

        if data_dir::holds_database(&self.config.pg_data_dir)? {
            // standby.signal takes precedence: a node demoted to standby stays
            // one, even if --bootstrap was passed.
            if self.config.pg_data_dir.join("standby.signal").exists() {
                info!("Starting as replica (standby.signal present)");
                Self::start_standby_or_defer_repair(supervisor).await;
                return Ok(false);
            }
            // Last a primary, so its data may be on a stale timeline by now, and
            // followers may still relay to it (`Driver::start_found_primary`).
            info!("Found a primary's data; starting it, fenced, once no old promise can run");
            return Ok(true);
        }

        // The cluster has the database this node is missing, and an initdb here
        // would mint a lineage no peer follows.
        if is_member || start == Start::Joined || self.peer_listing_this_node().await.is_some() {
            info!(
                data_dir = %self.config.pg_data_dir.display(),
                "No database here; leaving PostgreSQL down for the reconciler to clone \
                 the leader's"
            );
            return Ok(false);
        }
        if start == Start::Bootstrap {
            info!("No existing data, will run initdb for new cluster...");
            supervisor.initialize().await?;
            supervisor.start().await?;
            return Ok(false);
        }

        anyhow::bail!(
            "No PostgreSQL data found at {}. Use one of:\n\
             - `pgbattery run --bootstrap` to initialize a new cluster\n\
             - `pgbattery join --peer <addr>` to join an existing cluster",
            self.config.pg_data_dir.display()
        );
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
            RaftRpcClient::new(raft_tls_config),
            &self.config.cluster_id,
            self.config.awaits_write_authority_from.as_deref(),
        )
        .await
        .map_err(anyhow::Error::from)
    }

    async fn initialize_membership(
        &self,
        governor: &Governor,
        start: Start,
        is_member: bool,
    ) -> Result<()> {
        if is_member || start == Start::Joined {
            return Ok(());
        }
        // Its Raft store is gone while a live cluster still counts on it.
        // Founding a second one here would put an impostor under this id.
        if let Some((peer, voters)) = self.peer_listing_this_node().await {
            warn!(
                node_id = self.config.node_id,
                %peer,
                "No Raft state, and a peer's cluster lists this node; joining it anew"
            );
            return self.start_over(peer, voters).await;
        }
        if start == Start::Bootstrap {
            let mut initial_membership = std::collections::BTreeMap::new();
            initial_membership.insert(
                self.config.node_id,
                BasicNode {
                    addr: self.config.get_advertise_raft_addr().to_string(),
                },
            );
            info!(
                node_id = self.config.node_id,
                "Initializing single-node Raft cluster"
            );
            if governor.initialize(initial_membership).await? {
                info!("Raft cluster initialized - this node is the leader");
            }
            return Ok(());
        }

        anyhow::bail!(
            "No Raft state, and no reachable peer lists this node. Use one of:\n\
             - `pgbattery join --peer <addr>` to join an existing cluster\n\
             - `pgbattery run --bootstrap` to found a new one"
        )
    }

    /// The first configured peer whose committed membership lists this node,
    /// and how many voters that has.
    async fn peer_listing_this_node(&self) -> Option<(SocketAddr, usize)> {
        let client = Self::build_management_http_client(Duration::from_secs(3), None).ok()?;
        for peer in &self.config.peers {
            let addr = peer.get_mgmt_addr();
            let Ok(members) = Self::committed_members(&client, &addr.to_string()).await else {
                continue;
            };
            if members.iter().any(|m| m.node_id == self.config.node_id) {
                let voters = members.iter().filter(|m| m.role == MemberRole::Voter);
                return Some((addr, voters.count()));
            }
        }
        None
    }

    /// Have the leader take this node in with an empty log, before Raft starts
    /// here: until then the cluster counts this node for a log it lost.
    async fn start_over(&self, peer: SocketAddr, voters: usize) -> Result<()> {
        let client = self.join_client()?;
        let peer = peer.to_string();
        let joined = retry_join_step(JOIN_ATTEMPTS, JOIN_RETRY, || async {
            let leader = self.discover_join_leader(&client, &peer).await?;
            self.register_with_leader(&client, &leader, false).await
        })
        .await;
        match joined {
            // The other of two voters holds everything that committed, and
            // cannot lead without this one's vote.
            Err(e) if voters == 2 => {
                warn!(error = %e, "Returning as one of two voters without a leader's word");
                Ok(())
            }
            joined => joined,
        }
    }

    fn join_client(&self) -> Result<reqwest::Client> {
        let token = self.config.management_api_token.as_ref();
        Self::build_management_http_client(
            Duration::from_secs(30),
            token.map(pgbattery_core::RedactedSecret::as_str),
        )
    }

    fn create_backup_manager(&self) -> Option<Arc<BackupManager>> {
        if !self.config.backup.enabled {
            return None;
        }
        Some(Arc::new(BackupManager::new(
            self.config.backup.clone(),
            self.config.pg_bin_dir.clone(),
            self.config.pg_data_dir.clone(),
            self.config.pg_internal_port,
            self.config.pg_user.clone(),
        )))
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
            found_primary,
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
            RaftRpcClient::new(raft_tls_config.as_ref()),
            found_primary,
        )?;
        let (fence_session, drain) = {
            let supervisor = postgres_manager.lock().await;
            (supervisor.fence_session(), supervisor.fence_session())
        };

        let rpc_server = RaftRpcServer::new_with_tls(
            self.config.raft_addr,
            raft.clone(),
            following,
            Arc::clone(&lease_state),
            raft_tls_config,
            shutdown_rx.clone(),
        )
        .await?;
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
        };
        let mut components = core.spawn(&shutdown_tx, shutdown_rx.clone());
        components.extend([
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
        found_primary: bool,
    ) -> Result<reconciler::Driver<Supervisor, reconciler::HttpManagement>> {
        let token = self
            .config
            .management_api_token
            .as_ref()
            .map(|s| s.as_str().to_string());
        let report_client =
            Self::build_management_http_client(Duration::from_secs(2), token.as_deref())?;
        // A yield waits for the handover inside the endpoint.
        let yield_client = Self::build_management_http_client(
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
                Duration::from_millis(self.config.replica_disconnect_timeout_ms),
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
            found_primary,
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
    /// - The lease expires immediately on shutdown, so the gateway rejects new writes
    /// - Each component handles its own cleanup (drain connections, stop PG, etc.)
    /// - The 30s timeout prevents hung components from blocking indefinitely
    async fn shutdown_data_node(
        &self,
        shutdown_tx: watch::Sender<bool>,
        components: Vec<JoinHandle<()>>,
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
        Arc::new(ManagementApiState {
            node_id: self.config.node_id,
            wal_positions,
            voter_change,
            drain: Box::new(drain),
            raft: raft.clone(),
            cluster_state: cluster_state.clone(),
            lease: lease.clone(),
            postgres_manager: Some(postgres_manager.clone()),
            backup_manager,
            management_api_token: self.config.management_api_token.clone(),
            debug_events,
            transfer_lock: tokio::sync::Mutex::new(()),
            membership_lock: tokio::sync::Mutex::new(()),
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

    fn build_management_http_client(
        timeout: Duration,
        management_api_token: Option<&str>,
    ) -> Result<reqwest::Client> {
        let mut builder = reqwest::Client::builder().timeout(timeout);
        if let Some(token) = management_api_token {
            let mut headers = reqwest::header::HeaderMap::new();
            let value = reqwest::header::HeaderValue::from_str(token)
                .map_err(|e| anyhow::anyhow!("Invalid management_api_token header value: {e}"))?;
            headers.insert(
                reqwest::header::HeaderName::from_static("x-pgbattery-token"),
                value,
            );
            builder = builder.default_headers(headers);
        }
        builder
            .build()
            .map_err(|e| anyhow::anyhow!("Failed to create HTTP client: {e}"))
    }

    /// Whether this node's own log says what cluster it is in. A store without
    /// a membership is as good as none.
    fn has_raft_membership(&self) -> Result<bool> {
        let path = self.config.get_raft_data_dir().join("raft.db");
        Ok(path.exists() && RedbLogStorage::new(&path)?.has_membership()?)
    }

    /// The `PostgreSQL` lineage of this node's data directory, if it has one.
    ///
    /// Read from the control file: this runs before `PostgreSQL` starts.
    async fn local_cluster_lineage(&self) -> Option<u64> {
        match crate::supervisor::read_system_identifier(
            &self.config.pg_bin_dir,
            &self.config.pg_data_dir,
        )
        .await
        {
            Ok(lineage) => lineage,
            Err(e) => {
                warn!(error = %e, "Could not read the local cluster lineage");
                None
            }
        }
    }

    /// The lineage a peer reports, or `None` when it does not say.
    ///
    /// An older peer has no identity endpoint and a witness has no data
    /// directory; both answer "unknown", which is not evidence of a mismatch.
    async fn peer_cluster_lineage(&self, client: &reqwest::Client, peer_addr: &str) -> Option<u64> {
        let url = format!("http://{peer_addr}/api/v1/cluster/identity");
        let resp = client.get(&url).send().await.ok()?;
        resp.json::<crate::observability::management_api::ClusterIdentityResponse>()
            .await
            .ok()?
            .cluster_lineage
    }

    /// Whether `peer_addr` speaks for the cluster this node's data belongs to.
    ///
    /// A node that has lost its state directory re-bootstraps under the same
    /// id and address, and answers membership questions for a cluster of one.
    /// Believing it costs a healthy member its Raft state — it wipes on being
    /// told it was removed, and then cannot rejoin, because the only peer it
    /// knows is the impostor. Comparing lineages is what makes the answer
    /// attributable: two nodes share a `PostgreSQL` system identifier exactly
    /// when they share a data history.
    ///
    /// Unknown on either side is not a mismatch: a witness has no data
    /// directory, and a node that has never been provisioned has nothing to
    /// protect.
    async fn peer_speaks_for_our_cluster(&self, client: &reqwest::Client, peer_addr: &str) -> bool {
        let local = self.local_cluster_lineage().await;
        let peer = self.peer_cluster_lineage(client, peer_addr).await;
        if peer_speaks_for_lineage(local, peer) {
            return true;
        }
        metrics::counter!("pgbattery_foreign_cluster_answers").increment(1);
        error!(
            peer = %peer_addr,
            local_lineage = local,
            peer_lineage = peer,
            "Peer answers for a different PostgreSQL cluster than this node's data belongs to; \
             its membership answers are not about us and will not be acted on"
        );
        false
    }

    /// The members of the cluster `peer_addr` is in, as that peer knows them.
    async fn committed_members(
        client: &reqwest::Client,
        peer_addr: &str,
    ) -> Result<Vec<MemberInfo>> {
        let url = format!("http://{peer_addr}/api/v1/cluster/members");
        let resp: crate::observability::management_api::MembershipResponse = client
            .get(&url)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to fetch membership from {peer_addr}: {e}"))?
            .json()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to parse membership from {peer_addr}: {e}"))?;
        Ok(resp.members)
    }

    /// Wipe the Raft storage directory in preparation for a fresh join.
    ///
    /// Called when a node that was previously removed from the cluster is
    /// rejoining with the same ID. Its stale term / vote / log state would
    /// otherwise prevent it from accepting the current cluster's leader.
    ///
    /// The database stays, unless the store says that it may not be one: a
    /// rewind was at it, or it lacks WAL of the leader it was rewound onto.
    fn wipe_raft_state(&self) -> Result<()> {
        let raft_dir = self.config.get_raft_data_dir();
        if !raft_dir.exists() {
            return Ok(());
        }
        let on_record = RedbLogStorage::new(raft_dir.join("raft.db"))?.load()?;
        if on_record.is_some() {
            data_dir::give_up(&self.config.pg_data_dir)?;
        }
        warn!(
            path = %raft_dir.display(),
            node_id = self.config.node_id,
            "Wiping stale Raft state before fresh rejoin (node was removed from cluster)"
        );
        for entry in std::fs::read_dir(&raft_dir)
            .map_err(|e| anyhow::anyhow!("Failed to read raft dir {}: {e}", raft_dir.display()))?
        {
            let path = entry
                .map_err(|e| anyhow::anyhow!("Failed to read raft dir entry: {e}"))?
                .path();
            if path.is_dir() {
                std::fs::remove_dir_all(&path)
                    .map_err(|e| anyhow::anyhow!("Failed to remove {}: {e}", path.display()))?;
            } else {
                std::fs::remove_file(&path)
                    .map_err(|e| anyhow::anyhow!("Failed to remove {}: {e}", path.display()))?;
            }
        }
        Ok(())
    }

    /// The leader's management address, as `peer_addr` knows it.
    async fn discover_join_leader(
        &self,
        client: &reqwest::Client,
        peer_addr: &str,
    ) -> Result<String> {
        info!("Discovering cluster leader...");
        let leader_url = format!("http://{peer_addr}/api/v1/cluster/leader");
        let leader_resp = client
            .get(&leader_url)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to contact peer {peer_addr}: {e}"))?
            .json::<LeaderResponse>()
            .await?;

        let leader = leader_resp
            .leader_mgmt_addr
            .ok_or_else(|| anyhow::anyhow!("No leader found in cluster"))?;
        info!(%leader, "Found cluster leader");
        Ok(leader)
    }

    /// Refuse to join with a database that is not shown to be this cluster's:
    /// the reconciler would replace it by a clone of the leader's.
    async fn refuse_foreign_database(&self, leader_lineage: Option<u64>) -> Result<()> {
        let data_dir = &self.config.pg_data_dir;
        if !data_dir::holds_database(data_dir)? {
            return Ok(());
        }
        let lineage = self.local_cluster_lineage().await;
        anyhow::ensure!(
            clone_supersedes_local_data(lineage, leader_lineage),
            "Data directory {} is not empty: it holds a database of lineage {lineage:?}, \
             and nothing proves that the leader's ({leader_lineage:?}) replaces it. Remove \
             it first or use an empty directory.",
            data_dir.display()
        );
        Ok(())
    }

    /// Ask the leader to take this node in with an empty Raft log.
    async fn register_with_leader(
        &self,
        client: &reqwest::Client,
        leader_mgmt_addr: &str,
        voter: bool,
    ) -> Result<()> {
        info!(voter, "Registering with leader...");
        let join_request = crate::cluster::JoinRequest {
            voter,
            ..crate::cluster::JoinRequest::from_config(&self.config)
        };
        let join_url = format!("http://{leader_mgmt_addr}/api/v1/cluster/join");
        debug!(url = %join_url, request = ?join_request, "Sending join request to leader");

        let join_resp = client
            .post(&join_url)
            .json(&join_request)
            .send()
            .await
            .map_err(|e| {
                let mut msg = format!("Failed to register with leader at {join_url}: {e}");
                if let Some(source) = e.source() {
                    use std::fmt::Write;
                    let _ = write!(msg, " (cause: {source})");
                }
                if e.is_connect() {
                    msg.push_str(" [connection error]");
                } else if e.is_timeout() {
                    msg.push_str(" [timeout]");
                }
                anyhow::anyhow!(msg)
            })?;

        if join_resp.status().is_success() {
            info!("Registered in Raft cluster");
            return Ok(());
        }

        let status = join_resp.status();
        let why = join_resp.text().await.unwrap_or_default();
        anyhow::bail!("Leader rejected join request ({status}): {why}");
    }

    /// Join an existing cluster as a new node.
    ///
    /// This is the main entry point for adding nodes to a running cluster.
    /// Handles both data nodes and witness nodes appropriately.
    ///
    /// For DATA nodes:
    /// 1. Check for existing state (rejoin detection)
    /// 2. Discover leader from peer
    /// 3. Register as Raft learner with leader
    /// 4. Start the node, whose reconciler has its database follow the leader's,
    ///    or clones that if it has none, as for any member
    /// 5. With `auto_promote`, the leader promotes it to voter once caught up
    ///    (committed voter intent, recorded at registration)
    ///
    /// For WITNESS nodes:
    /// 1. Discover leader from peer
    /// 2. Register as Raft learner (optionally auto-promote to voter)
    ///
    /// # Errors
    /// Returns an error if the peer is unreachable, the local database is not
    /// shown to be the cluster's, or registration or node startup fails.
    pub async fn run_join_flow(self, peer_addr: String, auto_promote: bool) -> Result<()> {
        let client = self.join_client()?;

        // Decide: resume vs fresh-join.
        //
        // Resume is only valid if we have local Raft state AND the cluster
        // still lists us as a member. Otherwise this node was removed (or is
        // brand new) and its local state — if any — is stale relative to the
        // cluster's committed term. We must wipe it before joining, else the
        // rejoining node would reject all heartbeats from the current leader.
        if self.has_raft_membership()? {
            let listed = Self::committed_members(&client, &peer_addr)
                .await
                .map(|members| members.iter().any(|m| m.node_id == self.config.node_id));
            match listed {
                Ok(true) => {
                    info!(
                        node_id = self.config.node_id,
                        "Existing Raft state matches committed membership - resuming"
                    );
                    return self.run(false).await;
                }
                Ok(false) if !self.peer_speaks_for_our_cluster(&client, &peer_addr).await => {
                    // The peer answered for a cluster this node's data has
                    // never been part of, so "you were removed" is not about
                    // us. Keep the Raft state and resume: the real cluster is
                    // still out there, and this node is still in it.
                    warn!(
                        peer = %peer_addr,
                        node_id = self.config.node_id,
                        "Ignoring a membership answer from a different cluster and resuming \
                         with local Raft state"
                    );
                    return self.run(false).await;
                }
                Ok(false) => {
                    // Removed from cluster. Wipe the stale Raft state and fall
                    // through to the join path.
                    self.wipe_raft_state()?;
                }
                Err(e) => {
                    // Resume with the existing state. A removed node loses
                    // every pre-vote, so it cannot disrupt the cluster.
                    warn!(
                        node_id = self.config.node_id,
                        error = %e,
                        "Could not verify membership; resuming with existing Raft state"
                    );
                    return self.run(false).await;
                }
            }
        }

        crate::observability::metrics::init_metrics(self.config.metrics_addr)?;
        info!(
            node_id = self.config.node_id,
            peer = %peer_addr,
            "Starting pgbattery join process"
        );

        self.be_taken_in(&client, &peer_addr, auto_promote).await?;
        self.run_data_node(Start::Joined).await
    }

    /// Have the leader that `peer_addr` names take this node in, with whatever
    /// database it has. That one may be the last to hold an acknowledged write,
    /// so nothing here gives it up: the reconciler goes on from it, rewinds it
    /// or replaces it, once a leader has opened, as for any node that comes back.
    async fn be_taken_in(
        &self,
        client: &reqwest::Client,
        peer_addr: &str,
        voter: bool,
    ) -> Result<()> {
        let leader = self.discover_join_leader(client, peer_addr).await?;
        let leader_lineage = self.peer_cluster_lineage(client, &leader).await;
        self.refuse_foreign_database(leader_lineage).await?;
        self.register_with_leader(client, &leader, voter).await
    }
}

/// Whether a peer's answer is about the cluster this node's data belongs to.
///
/// Two nodes share a `PostgreSQL` system identifier exactly when they share a
/// data history: `initdb` mints it once and `pg_basebackup` carries it. A node
/// that lost its state directory re-bootstraps under the same id and address
/// and mints a new one, so a differing lineage is the evidence that the peer
/// answering is not the cluster this node belongs to.
///
/// Unknown on either side is not a mismatch. A witness has no data directory,
/// an older peer serves no identity endpoint, and a node that has never been
/// provisioned has no history to protect — treating any of those as an
/// impostor would strand a legitimate rejoin.
const fn peer_speaks_for_lineage(local: Option<u64>, peer: Option<u64>) -> bool {
    match (local, peer) {
        (Some(local), Some(peer)) => local == peer,
        _ => true,
    }
}

/// Whether a clone from `leader` may replace local data of lineage `local`.
///
/// Only a proven match qualifies. This is the strict counterpart of
/// [`peer_speaks_for_lineage`], and the asymmetry is the point: refusing to act
/// on an unknown lineage costs a stalled membership answer there, and a wiped
/// data directory here, so unknown resolves the safe way in each.
const fn clone_supersedes_local_data(local: Option<u64>, leader: Option<u64>) -> bool {
    matches!((local, leader), (Some(local), Some(leader)) if local == leader)
}

/// How long a bootstrap node waits to lead its own one-member cluster before
/// leaving the genesis feature level to an explicit finalize.
const GENESIS_LEADERSHIP_WAIT: Duration = Duration::from_secs(30);

/// Attempts a node gets to be taken in anew before its start fails.
const JOIN_ATTEMPTS: u32 = 12;
const JOIN_RETRY: Duration = Duration::from_secs(2);

/// Run `attempt` until it succeeds, up to `attempts` times, pausing `delay`
/// between tries. The caller sees the last failure.
async fn retry_join_step<F, Fut>(attempts: u32, delay: Duration, mut attempt: F) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let attempts = attempts.max(1);
    let mut last = None;
    for n in 1..=attempts {
        match attempt().await {
            Ok(()) => return Ok(()),
            Err(e) => last = Some(e),
        }
        if n < attempts {
            tokio::time::sleep(delay).await;
        }
    }
    Err(last.unwrap_or_else(|| anyhow::anyhow!("no attempt was made")))
}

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
mod tests {
    use super::{
        App, Arc, LeaderResponse, RedbLogStorage, Start, Supervisor, clone_supersedes_local_data,
        data_dir, peer_speaks_for_lineage, retry_join_step,
    };
    use crate::observability::management_api::ClusterIdentityResponse;
    use crate::supervisor::GivenUpStore as _;
    use axum::http::StatusCode;
    use axum::routing::{get, post};
    use pgbattery_core::{GivenUp, Rewind, WalEnd};
    use std::path::Path;
    use std::process::Command;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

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

    /// A member whose clone was cut short starts again, `--bootstrap` or not,
    /// and mints no lineage of its own.
    #[tokio::test]
    async fn a_member_without_a_database_waits_for_the_leaders() {
        let dir = tempfile::tempdir().unwrap();
        let app = app_in(dir.path());
        let store = Arc::new(RedbLogStorage::new(dir.path().join("raft.db")).unwrap());
        for start in [Start::Resume, Start::Bootstrap] {
            let mut supervisor = Supervisor::new(app.config.supervisor_config(), store.clone());
            app.start_supervisor(&mut supervisor, start, true)
                .await
                .unwrap();
            app.start_supervisor(&mut supervisor, start, false)
                .await
                .unwrap_err();
        }
    }

    /// Followers may still relay to it on the word of the process before this
    /// one. There is no `PostgreSQL` here to start: it would fail.
    #[tokio::test]
    async fn a_primary_found_at_boot_is_left_for_the_reconcile_loop() {
        let dir = tempfile::tempdir().unwrap();
        let app = app_in(dir.path());
        let data = dir.path().join("data");
        std::fs::create_dir(&data).unwrap();
        std::fs::write(data.join("PG_VERSION"), "18").unwrap();
        let store = Arc::new(RedbLogStorage::new(dir.path().join("raft.db")).unwrap());
        let mut supervisor = Supervisor::new(app.config.supervisor_config(), store);
        let found = app.start_supervisor(&mut supervisor, Start::Resume, true);
        assert!(found.await.unwrap());

        std::fs::write(data.join("standby.signal"), "").unwrap();
        let found = app.start_supervisor(&mut supervisor, Start::Resume, true);
        assert!(!found.await.unwrap(), "a standby promised nobody anything");
    }

    /// `pg_rewind` removes `standby.signal` before it copies, and overwrites the
    /// control file last. Started as a primary's, what a kill left of it ended
    /// the process at every boot.
    #[tokio::test]
    async fn a_rewind_that_died_with_the_process_leaves_no_primary() {
        let dir = tempfile::tempdir().unwrap();
        let app = app_in(dir.path());
        let data = dir.path().join("data");
        std::fs::create_dir(&data).unwrap();
        std::fs::write(data.join("PG_VERSION"), "18").unwrap();
        let store = Arc::new(RedbLogStorage::new(dir.path().join("raft.db")).unwrap());
        let (timeline, lsn) = (1, 0x0300_0060);
        let mut given_up = GivenUp {
            end: WalEnd { timeline, lsn },
            rewind: Rewind::Begun,
        };
        store.save(Some(given_up)).unwrap();

        let mut supervisor = Supervisor::new(app.config.supervisor_config(), store.clone());
        app.start_supervisor(&mut supervisor, Start::Resume, true)
            .await
            .unwrap();
        assert!(!data_dir::holds_database(&data).unwrap());
        given_up.rewind = Rewind::None;
        assert_eq!(store.load().unwrap(), Some(given_up));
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
                // By another process: a file this one has open for writing
                // cannot run while a child of another test holds it too.
                let script = "printf '#!/bin/sh\\necho Database system identifier: %s\\n' \
                              \"$1\" > \"$0\" && chmod +x \"$0\"";
                let written = Command::new("sh")
                    .args(["-c", script])
                    .arg(dir.path().join("pg_controldata"))
                    .arg(lineage.to_string())
                    .status()
                    .unwrap();
                assert!(written.success());
            }
            let (leader, asked) = leader_answering(status).await;
            let app = app_in(dir.path());
            let client = app.join_client().unwrap();
            let taken_in = app.be_taken_in(&client, &leader, true).await;
            assert_eq!(taken_in.is_ok(), asks && status.is_success());
            assert_eq!(asked.load(Ordering::Relaxed), u32::from(asks));
            assert!(
                data_dir::holds_database(&data).unwrap(),
                "answered {status}, lineage {lineage:?}"
            );
        }
    }

    /// Only the store says that a rewind left it half done. Started without
    /// that, it would pass for a primary's.
    #[test]
    fn a_removed_node_forgets_its_directory_with_the_word_on_it() {
        let (timeline, lsn) = (1, 0x0300_0060);
        let end = WalEnd { timeline, lsn };
        let rewind = Rewind::Begun;
        for (on_record, kept) in [(None, true), (Some(GivenUp { end, rewind }), false)] {
            let dir = tempfile::tempdir().unwrap();
            let app = app_in(dir.path());
            let data = dir.path().join("data");
            std::fs::create_dir(&data).unwrap();
            std::fs::write(data.join("PG_VERSION"), "18").unwrap();
            let raft = app.config.get_raft_data_dir();
            std::fs::create_dir(&raft).unwrap();
            let store = RedbLogStorage::new(raft.join("raft.db")).unwrap();
            store.save(on_record).unwrap();
            drop(store);
            app.wipe_raft_state().unwrap();
            assert!(std::fs::read_dir(&raft).unwrap().next().is_none());
            assert_eq!(data_dir::holds_database(&data).unwrap(), kept);
        }
    }

    /// Being taken in anew fails for reasons outside this node, such as a
    /// cluster between leaders, so a first refusal must not end the process.
    mod join_retry {
        use super::{Duration, retry_join_step};
        use std::cell::Cell;

        const NONE: Duration = Duration::ZERO;

        #[tokio::test]
        async fn a_step_that_fails_once_is_tried_again() {
            let attempts = Cell::new(0);
            let seen = &attempts;
            let result = retry_join_step(12, NONE, || async move {
                seen.set(seen.get() + 1);
                if seen.get() < 2 {
                    anyhow::bail!("No leader found in cluster");
                }
                Ok(())
            })
            .await;

            assert!(result.is_ok());
            assert_eq!(
                attempts.get(),
                2,
                "the second attempt is the one that joins"
            );
        }

        #[tokio::test]
        async fn a_step_that_never_succeeds_spends_the_budget_and_reports_the_last_failure() {
            let attempts = Cell::new(0);
            let seen = &attempts;
            let result = retry_join_step(4, NONE, || async move {
                seen.set(seen.get() + 1);
                Err(anyhow::anyhow!("attempt {} failed", seen.get()))
            })
            .await;

            assert_eq!(attempts.get(), 4);
            assert_eq!(result.unwrap_err().to_string(), "attempt 4 failed");
        }

        #[tokio::test]
        async fn a_step_that_works_first_time_is_not_retried() {
            let attempts = Cell::new(0);
            let seen = &attempts;
            retry_join_step(12, NONE, || async move {
                seen.set(seen.get() + 1);
                Ok(())
            })
            .await
            .unwrap();

            assert_eq!(attempts.get(), 1);
        }
    }

    mod superseding_lineage {
        use super::clone_supersedes_local_data;

        #[test]
        fn a_proven_match_supersedes() {
            assert!(clone_supersedes_local_data(Some(42), Some(42)));
        }

        #[test]
        fn a_different_lineage_never_supersedes() {
            // The impostor case: a node that lost its state directory
            // re-bootstraps under the same id and mints a new identifier.
            // Cloning from it would destroy the only copy of real data.
            assert!(!clone_supersedes_local_data(Some(42), Some(43)));
        }

        #[test]
        fn an_unknown_lineage_never_supersedes() {
            // Strictly the opposite of `peer_speaks_for_lineage`, which treats
            // unknown as "no evidence of a mismatch". Here unknown must mean
            // "no evidence it is safe" — the cost of being wrong is the data.
            assert!(!clone_supersedes_local_data(None, Some(42)));
            assert!(!clone_supersedes_local_data(Some(42), None));
            assert!(!clone_supersedes_local_data(None, None));
        }

        #[test]
        fn unknown_is_read_the_other_way_by_the_membership_guard() {
            use super::peer_speaks_for_lineage;
            assert!(peer_speaks_for_lineage(None, Some(42)));
            assert!(!clone_supersedes_local_data(None, Some(42)));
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

    /// A node that lost its state directory re-bootstraps under the same id
    /// and address and answers membership for a cluster of one. Acting on that
    /// answer costs a healthy member its Raft state, and it cannot rejoin
    /// afterwards because the impostor is the only peer it knows.
    #[test]
    fn test_a_different_lineage_does_not_speak_for_us() {
        assert!(!peer_speaks_for_lineage(
            Some(7_675_741_024_400_711_708),
            Some(7_675_750_886_508_929_058)
        ));
    }

    #[test]
    fn test_the_same_lineage_speaks_for_us() {
        let lineage = 7_675_741_024_400_711_708;
        assert!(peer_speaks_for_lineage(Some(lineage), Some(lineage)));
    }

    /// Unknown is not evidence of a mismatch: a witness has no data directory
    /// and an unprovisioned node has no history to protect. Refusing those
    /// would strand every legitimate rejoin.
    #[test]
    fn test_an_unknown_lineage_is_not_a_mismatch() {
        assert!(peer_speaks_for_lineage(
            None,
            Some(7_675_741_024_400_711_708)
        ));
        assert!(peer_speaks_for_lineage(
            Some(7_675_741_024_400_711_708),
            None
        ));
        assert!(peer_speaks_for_lineage(None, None));
    }
}
