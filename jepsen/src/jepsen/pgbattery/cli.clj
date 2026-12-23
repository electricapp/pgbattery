(ns jepsen.pgbattery.cli
  "Builds tests from command-line options."
  (:gen-class)
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [cli :as cli]
                    [generator :as gen]
                    [nemesis :as nemesis]
                    [tests :as tests]]
            [jepsen.os.debian :as debian]
            [jepsen.pgbattery [checker :as pc]
                              [client :as c]
                              [db :as db]
                              [nemesis :as pg-nemesis]
                              [workload :as workload]]))

(def cli-opts
  [["-w" "--workload NAME" "Which workload to run."
    :parse-fn keyword
    :validate [workload/workloads (cli/one-of workload/workloads)]]

   [nil "--db NAME" "pgbattery, or postgres for the control: one plain PostgreSQL, which takes no faults."
    :default  :pgbattery
    :parse-fn keyword
    :validate [#{:pgbattery :postgres} "pgbattery or postgres"]]

   [nil "--binary FILE" "The pgbattery binary to install, on this machine."
    :default "pgbattery"]

   [nil "--nemesis FAULTS" "Comma-separated faults: partition, kill, pause, clock."
    :default  #{}
    :parse-fn (comp set cli/parse-comma-kws)
    :validate [(partial every? pg-nemesis/disruptions) (cli/one-of pg-nemesis/disruptions)]]

   [nil "--nemesis-interval SECONDS" "Mean time between operations of one nemesis."
    :default  15
    :parse-fn parse-long
    :validate [pos? "Must be positive"]]

   [nil "--partition-targets SHAPES" "Comma-separated shapes of partition to choose from."
    :default  pg-nemesis/partition-targets
    :parse-fn cli/parse-comma-kws
    :validate [(partial every? (set pg-nemesis/partition-targets)) (cli/one-of pg-nemesis/partition-targets)]]

   [nil "--schedule NAME" "random, or lapses: with partition and kill, cut the primary off until its lease lapses, heal, and kill it."
    :default  :random
    :parse-fn keyword
    :validate [#{:random :lapses} "random or lapses"]]

   [nil "--isolation LEVEL" "Isolation level of every transaction."
    :default  :serializable
    :parse-fn keyword
    :validate [c/isolation-levels (cli/one-of c/isolation-levels)]]

   [nil "--consistency-model MODEL" "Hold the Elle workloads to this model, not the one their isolation level promises."
    :parse-fn keyword]

   [nil "--refutes MODEL" "Pass only if an Elle workload finds this model violated. For a mistake the test must catch."
    :parse-fn keyword]

   [nil "--route ROUTE" "gateway, or standby for the mistake of sending each client to its own node's PostgreSQL."
    :default  :gateway
    :parse-fn keyword
    :validate [#{:gateway :standby} "gateway or standby"]]

   [nil "--synchronous-commit SETTING" "on, or local for the mistake of a role that does not wait for standbys."
    :default  :on
    :parse-fn keyword
    :validate [#{:on :local} "on or local"]]

   [nil "--rate HZ" "Approximate transactions per second."
    :default  100
    :parse-fn read-string
    :validate [pos? "Must be positive"]]

   [nil "--key-count NUM" "Keys in play at once."
    :default  8
    :parse-fn parse-long
    :validate [pos? "Must be positive"]]

   [nil "--max-txn-length NUM" "Most operations in one transaction."
    :default  4
    :parse-fn parse-long
    :validate [pos? "Must be positive"]]

   [nil "--max-writes-per-key NUM" "Most writes to one key."
    :default  128
    :parse-fn parse-long
    :validate [pos? "Must be positive"]]])

(defn generator
  "Clients and nemesis together until the time is up; then every fault healed,
  the cluster whole, and the workload's final reads."
  [{:keys [rate time-limit]} workload package]
  ((:wrap-generator workload identity)
   (gen/phases
     (->> (:generator workload)
          (gen/stagger (/ rate))
          (gen/nemesis (:generator package))
          (gen/time-limit time-limit))
     (when package
       (gen/nemesis [(:final-generator package)
                     {:type :info, :f :await-whole}]))
     (gen/clients (:final-generator workload)))))

(defn pgbattery-test
  [{:keys [isolation synchronous-commit route rate] :as opts}]
  (let [name     (:workload opts)
        control? (= :postgres (:db opts))
        faults   (:nemesis opts)
        _        (assert (not (and control? (seq faults)))
                         "The control takes no faults")
        db       (if control? (db/postgres) (db/pgbattery opts))
        workload ((workload/workloads name) opts)
        package  (when (seq faults)
                   (pg-nemesis/package
                     {:db                db
                      :faults            faults
                      :interval          (:nemesis-interval opts)
                      :partition-targets (:partition-targets opts)
                      :schedule          (:schedule opts)}))]
    (merge tests/noop-test
           opts
           (dissoc workload :generator :final-generator :wrap-generator :checker)
           {:name      (->> [(if control? "postgres" "pgbattery")
                             (clojure.core/name name)
                             (clojure.core/name isolation)
                             (when (= :standby route) "standby-reads")
                             (when (= :local synchronous-commit) "local-commit")
                             (str/join "," (sort (map clojure.core/name faults)))]
                            (remove str/blank?)
                            (str/join " "))
            :os        debian/os
            :db        db
            :faults    faults
            :route     (if control? :single route)
            :nemesis   (if package (:nemesis package) nemesis/noop)
            :plot      {:nemeses (:perf package)}
            :generator (generator opts workload package)
            :checker
            (checker/compose
              (cond-> {:workload   (cond->> (:checker workload)
                                     (:refutes opts) (pc/refutes (:refutes opts)))
                       :clients    (pc/clients)
                       :stats      (checker/stats)
                       :exceptions (checker/unhandled-exceptions)
                       :perf       (checker/perf)}
                (not control?) (assoc :replication (pc/synchronous)
                                      :panics (checker/log-file-pattern
                                                #"panicked at" "db.log"))
                package        (assoc :faults (pc/faults)
                                      :whole  (pc/whole))))})))

(defn all-tests
  "Every workload, or the one named, under the same options."
  [opts]
  (for [name (if-let [w (:workload opts)] [w] (keys workload/workloads))]
    (pgbattery-test (assoc opts :workload name))))

(defn -main
  [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn  pgbattery-test
                                         :opt-spec cli-opts})
                   (cli/test-all-cmd {:tests-fn all-tests
                                      :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
