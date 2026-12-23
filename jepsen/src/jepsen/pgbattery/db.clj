(ns jepsen.pgbattery.db
  "Installs, runs and destroys pgbattery on the nodes, and, as the control, one
  plain PostgreSQL.

  Everything here goes over SSH to a real host: packages from apt, a systemd
  unit, and questions put to the node's own PostgreSQL and management API. The
  only things taken from pgbattery's source are what an operator would need:
  its config keys, its ports and `GET /debug/state`."
  (:require [cheshire.core :as json]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [clj-commons.slingshot :refer [try+ throw+]]
            [jepsen [control :as c]
                    [core :as jepsen]
                    [db :as db]
                    [util :as util :refer [await-fn meh]]]
            [jepsen.control [net :as net]
                            [util :as cu]]
            [jepsen.os.debian :as debian]))

(def gateway-port 5432)
(def raft-port 5433)
(def postgres-port "PostgreSQL's own port, behind the gateway." 5434)
(def mgmt-port 9091)
(def token "Opens the management API of these test clusters." "jepsen")

(def pg-version 18)
(def pg-bin (str "/usr/lib/postgresql/" pg-version "/bin"))

(def binary "/opt/pgbattery/pgbattery")
(def config "/etc/pgbattery/pgbattery.toml")
(def env-file "/etc/pgbattery/env")
(def state-dir "/var/lib/pgbattery")
(def log-file "/var/log/pgbattery/db.log")
(def whole-marker
  "Logged on each node once the cluster has formed. A cluster of one founds
  itself asynchronous, so only what follows this line is about the test."
  "jepsen: cluster whole")
(def unit "jepsen-db")
(def unit-file (str "/etc/systemd/system/" unit ".service"))

;; Questions put to a node

(defn state
  "What this node's pgbattery says of its cluster, or nil if it does not
  answer."
  []
  (try+ (-> (c/exec :curl :-sf :--max-time 2
                    :-H (str "x-pgbattery-token: " token)
                    (str "http://127.0.0.1:" mgmt-port "/debug/state"))
            (json/parse-string true))
        (catch [:type :jepsen.control/nonzero-exit] _ nil)))

(defn psql
  "Runs SQL on this node's own PostgreSQL, past any gateway."
  [sql]
  (c/exec :timeout 3 :psql :-h "127.0.0.1" :-p postgres-port
          :-U "postgres" :-d "postgres" :-v "ON_ERROR_STOP=1" :-Atqc sql))

(defn ask
  "What this node's own PostgreSQL answers, or nil if it does not."
  [sql]
  (try+ (psql sql)
        (catch [:type :jepsen.control/nonzero-exit] _ nil)))

(defn processes
  "The state of every database process on this node, as ps letters."
  []
  (try+ (str/split-lines (c/exec :ps :-o "stat=" :-u "postgres"))
        (catch [:type :jepsen.control/nonzero-exit] _ [])))

(defn ip
  "A node's address, as the nodes themselves see it."
  [node]
  (net/ip node))

;; Installation

(defn install-postgres!
  "PostgreSQL from its own apt repository, with no cluster made by the package."
  []
  (c/su
    (debian/install [:postgresql-common :ca-certificates])
    (c/exec :echo "create_main_cluster = false"
            :> "/etc/postgresql-common/createcluster.conf")
    (let [key-file "/usr/share/keyrings/pgdg.asc"]
      (when-not (cu/exists? key-file)
        (c/exec :curl :-sSf :--retry 5 :--retry-all-errors :-o key-file
                "https://www.postgresql.org/media/keys/ACCC4CF8.asc"))
      (debian/add-repo!
        "pgdg"
        (str "deb [signed-by=" key-file "] "
             "https://apt.postgresql.org/pub/repos/apt trixie-pgdg main")))
    (debian/install [(str "postgresql-" pg-version)])))

(defn write-unit!
  "A systemd unit which restarts the database whenever it exits, as pgbattery
  asks of whatever runs it. SIGINT is PostgreSQL's fast shutdown, for a
  postmaster that outlives the process which started it."
  [command]
  (cu/write-file!
    (str "[Unit]\n"
         "StartLimitIntervalSec=0\n"
         "[Service]\n"
         "User=postgres\n"
         "WorkingDirectory=" state-dir "\n"
         "EnvironmentFile=-" env-file "\n"
         "ExecStart=" command "\n"
         "Restart=always\n"
         "RestartSec=1\n"
         "KillSignal=SIGINT\n"
         "TimeoutStopSec=10\n"
         "StandardOutput=append:" log-file "\n"
         "StandardError=append:" log-file "\n")
    unit-file)
  (c/exec :systemctl :daemon-reload))

(defn make-dirs!
  []
  (doseq [dir [state-dir "/var/log/pgbattery" "/etc/pgbattery"]]
    (c/exec :mkdir :-p dir)
    (c/exec :chown "postgres:postgres" dir)))

(defn start-unit!
  []
  (c/su (c/exec :systemctl :start unit))
  :started)

(defn kill-unit!
  "Kills every process of the database at once, and leaves it down."
  []
  (let [before (count (processes))]
    (c/su (meh (c/exec :systemctl :kill :--signal=KILL :--kill-whom=all unit))
          (meh (c/exec :systemctl :stop unit)))
    (await-fn #(when (seq (processes)) (throw+ {:type ::still-running}))
              {:timeout 15000, :retry-interval 100, :log-interval 5000
               :log-message "Waiting for the database's processes to die"})
    {:killed before}))

(defn wipe!
  "Leaves nothing of either database on this node."
  []
  (when (cu/exists? unit-file)
    (kill-unit!))
  (c/su (c/exec :rm :-rf state-dir "/opt/pgbattery" "/etc/pgbattery"
                "/var/log/pgbattery" unit-file
                (c/lit (str "/var/run/postgresql/.s.PGSQL." postgres-port "*")))
        (c/exec :systemctl :daemon-reload)
        (meh (c/exec :systemctl :reset-failed unit))))

;; pgbattery

(defn node-id
  [test node]
  (inc (.indexOf ^java.util.List (:nodes test) node)))

(defn toml
  "One node's configuration. Every key left out keeps the default pgbattery
  ships."
  [test node]
  (str/join
    "\n"
    (concat
      [(str "node_id = " (node-id test node))
       (str "listen_addr = \"0.0.0.0:" gateway-port "\"")
       (str "raft_addr = \"0.0.0.0:" raft-port "\"")
       "metrics_addr = \"0.0.0.0:9090\""
       (str "advertise_raft_addr = \"" (ip node) ":" raft-port "\"")
       (str "advertise_mgmt_addr = \"" (ip node) ":" mgmt-port "\"")
       (str "pg_bin_dir = \"" pg-bin "\"")
       (str "pg_data_dir = \"" state-dir "/data\"")
       (str "raft_data_dir = \"" state-dir "/raft\"")
       (str "pg_internal_port = " postgres-port)
       "pg_auth_mode = \"trust\""]
      (for [peer (:nodes test), :when (not= peer node)]
        (str "\n[[peers]]\n"
             "id = " (node-id test peer) "\n"
             "raft_addr = \"" (ip peer) ":" raft-port "\"\n"
             "pg_addr = \"" (ip peer) ":" postgres-port "\"")))))

(defn write-args!
  "Sets the pgbattery subcommand the next start runs."
  [& args]
  (cu/write-file! (str "PGBATTERY_ARGS=" (str/join " " args) "\n"
                       "PGBATTERY_MANAGEMENT_API_TOKEN=" token "\n"
                       "RUST_LOG=info\n"
                       "NO_COLOR=1\n")
                  env-file))

(def leader-query
  "Standbys streaming, standbys whose flush a commit waits for, and whether
  writes are closed."
  (str "select count(*) filter (where state = 'streaming') || ' ' ||"
       " count(*) filter (where sync_state = 'sync') || ' ' ||"
       " current_setting('default_transaction_read_only')"
       " from pg_stat_replication"))

(defn unready
  "What still keeps this cluster from being whole, or nil when every node is a
  voter, all name one leader, every standby streams from it, enough of them are
  synchronous that a commit reaches a majority, and it takes writes."
  [test]
  (let [nodes   (:nodes test)
        n       (count nodes)
        states  (c/on-nodes test (fn [_ _] (state)))
        leaders (set (map :leader_id (vals states)))
        leader  (first leaders)]
    (cond (some nil? (vals states))
          {:silent (vec (keep (fn [[node s]] (when-not s node)) states))}

          (or (nil? leader) (< 1 (count leaders)))
          {:leaders leaders}

          (not-every? #(= (range 1 (inc n)) (sort (:voters %))) (vals states))
          {:voters (util/map-vals :voters states)}

          (not-every? :sync_replication_active (vals states))
          {:asynchronous (util/map-vals :sync_replication_active states)}

          true
          (let [node (nth nodes (dec leader))
                want (str (dec n) " " (quot (dec n) 2) " off")
                got  (get (c/on-nodes test [node]
                                      (fn [_ _] (ask leader-query)))
                          node)]
            (when-not (= want got)
              {:leader node, :want want, :got got})))))

(defn await-whole!
  "Blocks until the cluster is whole; see unready. Returns the seconds that
  took, or throws with what was missing."
  [test timeout-s]
  (let [start   (util/linear-time-nanos)
        missing (atom nil)]
    (try+
      (await-fn #(when-let [m (reset! missing (unready test))]
                   (throw+ {:type ::unready, :missing m}))
                {:timeout (* 1000 timeout-s), :log-interval 10000
                 :log-message "Waiting for the cluster to be whole"})
      (catch [:type :timeout] _
        (throw+ {:type ::never-whole, :timeout-s timeout-s
                 :missing @missing})))
    (float (util/nanos->secs (- (util/linear-time-nanos) start)))))

(defrecord Pgbattery [opts]
  db/DB
  (setup! [_ test node]
    (let [founder? (= node (jepsen/primary test))]
      (install-postgres!)
      (c/su
        (make-dirs!)
        (c/exec :mkdir :-p "/opt/pgbattery")
        (c/upload (:binary opts) binary)
        (c/exec :chmod :+x binary)
        (info (c/exec binary :--version))
        (cu/write-file! (toml test node) config)
        (write-unit! (str binary " --config " config " $PGBATTERY_ARGS"))
        (if founder?
          (write-args! "run" "--bootstrap")
          (write-args! "join" "--peer"
                       (str (ip (jepsen/primary test)) ":" mgmt-port)
                       ; Left out, the cluster assigns one of its own.
                       "--node-id" (node-id test node)
                       "--voter")))
      (jepsen/synchronize test 600)
      (start-unit!)
      (when founder?
        (info "Cluster whole after" (await-whole! test 300) "s"))
      (jepsen/synchronize test 600)
      ; From here on a restart is a member coming back, not a new one.
      (c/su (write-args! "run")
            (c/exec :echo whole-marker :>> log-file))))

  (teardown! [_ _ _] (wipe!))

  db/Kill
  (start! [_ _ _] (start-unit!))
  (kill!  [_ _ _] (kill-unit!))

  db/Pause
  (pause! [_ _ _]
    (c/su (meh (c/exec :systemctl :kill :--signal=STOP :--kill-whom=all unit)))
    {:paused (frequencies (map #(subs % 0 1) (processes)))})
  (resume! [_ _ _]
    (c/su (meh (c/exec :systemctl :kill :--signal=CONT :--kill-whom=all unit)))
    :resumed)

  db/Primary
  (setup-primary! [_ test _]
    ; Kept in the catalog, so it is replicated to whichever node leads next.
    (when (= :local (:synchronous-commit test))
      (c/on-nodes test (db/primaries (:db test) test)
                  (fn [_ _]
                    (psql "alter role postgres set synchronous_commit = local")))))
  (primaries [_ test]
    (->> (c/on-nodes test (fn [_ _] (ask "select not pg_is_in_recovery()")))
         (keep (fn [[node answer]] (when (= "t" answer) node)))
         sort
         vec))

  db/LogFiles
  (log-files [_ _ _] {log-file "db.log"}))

(defn pgbattery
  "A pgbattery cluster over every node, running the binary at (:binary opts) on
  the control node."
  [opts]
  (Pgbattery. opts))

;; The control

(defrecord Postgres []
  db/DB
  (setup! [_ test node]
    (when (= node (jepsen/primary test))
      (install-postgres!)
      (let [data (str state-dir "/data")]
        (c/su
          (make-dirs!)
          (c/sudo "postgres"
                  (c/exec (str pg-bin "/initdb") :-D data :-U "postgres"
                          "--auth=trust")
                  (c/exec :echo "host all all all trust"
                          :>> (str data "/pg_hba.conf")))
          (write-unit! (str pg-bin "/postgres -D " data " -p " postgres-port
                            " -c listen_addresses=*")))
        (start-unit!)
        (await-fn #(when-not (ask "select 1") (throw+ {:type ::unready}))
                  {:log-message "Waiting for PostgreSQL"}))))
  (teardown! [_ _ _] (wipe!))

  db/LogFiles
  (log-files [_ _ _] {log-file "db.log"}))

(defn postgres
  "One PostgreSQL on the first node, as its packages configure it: no
  replication, no gateway, nothing of pgbattery."
  []
  (Postgres.))
