(ns jepsen.pgbattery.checker-test
  "Each checker of ours, given a history it must refuse. Elle, Knossos and
  Jepsen's own checkers are not retested here."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [elle.list-append :as la]
            [jepsen [checker :as checker]
                    [history :as h]]
            [jepsen.pgbattery [checker :as pc]
                              [client :as c]
                              [nemesis :as pg-nemesis]
                              [workload :as workload]])
  (:import (java.io PushbackReader)
           (java.util.zip GZIPInputStream)
           (org.postgresql.util PSQLException PSQLState ServerErrorMessage)))

(defn history
  [& ops]
  (h/history (map-indexed (fn [i op] (assoc op :index i, :time (* i 1000000000)))
                          ops)))

(defn invoke [p f v] {:process p, :type :invoke, :f f, :value v})
(defn ok [p f v & more] (merge {:process p, :type :ok, :f f, :value v} (apply hash-map more)))
(defn nem [f & more] (merge {:process :nemesis, :type :info, :f f} (apply hash-map more)))

(defn check
  ([checker history] (check checker {} history))
  ([checker test history] (checker/check checker test history {})))

(deftest acked-appends
  (let [append [(invoke 0 :txn [[:append 1 1]]) (ok 0 :txn [[:append 1 1]])]]
    (testing "missing from a later read"
      (let [missed (conj append (invoke 1 :txn [[:r 1 nil]]) (ok 1 :txn [[:r 1 nil]]))
            stale  (conj missed (invoke 1 :txn [[:r 1 nil]]) (ok 1 :txn [[:r 1 [1]]]))]
        (doseq [[ops lost] [[missed 1] [stale 0]]
                :let [r (check (pc/acked-appends) (apply history ops))]]
          (is (false? (:valid? r)))
          (is (= 1 (:missed-count r)))
          (is (= lost (:lost r)) "lost only if the last read misses it too"))))
    (testing "a read that began before the ack may miss it"
      (is (:valid? (check (pc/acked-appends)
                          (history (invoke 1 :txn [[:r 1 nil]])
                                   (first append)
                                   (second append)
                                   (ok 1 :txn [[:r 1 nil]]))))))
    (testing "an append nobody reads is counted"
      (is (= 1 (:never-read (check (pc/acked-appends) (apply history append))))))))

(deftest monotonic
  (let [seen-2 [(invoke 0 :read [7 nil]) (ok 0 :read [7 2])]]
    (is (false? (:valid? (check (workload/monotonic-checker)
                                (apply history (conj seen-2
                                                     (invoke 1 :read [7 nil])
                                                     (ok 1 :read [7 1])))))))
    (testing "an increment that repeats a value lost an update"
      (is (false? (:valid? (check (workload/monotonic-checker)
                                  (apply history (conj seen-2
                                                       (invoke 1 :increment [7 nil])
                                                       (ok 1 :increment [7 2]))))))))
    (testing "a concurrent read may be older"
      (is (:valid? (check (workload/monotonic-checker)
                          (history (invoke 1 :read [7 nil])
                                   (first seen-2)
                                   (second seen-2)
                                   (ok 1 :read [7 1]))))))))

(deftest faults
  (let [run (fn [& ops] (:valid? (check (pc/faults) {:faults #{:kill}} (apply history ops))))]
    (is (= :unknown (run)))
    (is (= :unknown (run (nem :kill) (nem :kill :hit [], :primaries ["n1"]))))
    (is (= :unknown (run (nem :kill) (nem :kill :hit ["n2"], :primaries ["n1"]))))
    (is (true? (run (nem :kill) (nem :kill :hit ["n1" "n2"], :primaries ["n1"])))))
  (testing "a partition that dropped no packet cut nothing"
    (let [run (fn [packets]
                (:valid? (check (pc/faults) {:faults #{:partition}}
                                (history (nem :start-partition)
                                         (nem :start-partition :hit ["n1"], :primaries ["n1"])
                                         (nem :stop-partition)
                                         (nem :stop-partition :dropped {"n1" packets})))))]
      (is (= :unknown (run 0)))
      (is (true? (run 9))))))

(deftest what-a-fault-hit
  (is (= ["n1"] (pg-nemesis/hit {} {:f :kill, :value {"n1" {:killed 9}, "n2" {:killed 0}}} nil)))
  (is (= ["n1"] (pg-nemesis/hit {}
                                {:f :pause, :value {"n1" {:paused {"T" 9}}
                                                    "n2" {:paused {"T" 8, "S" 1}}
                                                    "n3" {:paused {}}}}
                                nil)))
  (testing "a clock that moved another node's too is no skew"
    (let [before {"n1" 0.0, "n2" 0.0}
          asked  {"n1" 5000}]
      (is (= ["n1"] (pg-nemesis/bumped asked before {"n1" 5.01, "n2" 0.01})))
      (is (thrown? clojure.lang.ExceptionInfo
                   (doall (pg-nemesis/bumped asked before {"n1" 5.01, "n2" 5.01})))))))

(deftest clients-served-by-one-node
  (let [one [(invoke 0 :read nil) (ok 0 :read nil :server "a" :session 1)]
        run (fn [& ops] (check (pc/clients) {:faults #{:kill}} (apply history ops)))]
    (is (= :unknown (:valid? (apply run one))))
    (is (= :unknown (:valid? (run (invoke 0 :read nil) (ok 0 :read nil))))
        "nobody can tell who served it")
    (let [r (apply run (conj one (invoke 0 :read nil) (ok 0 :read nil :server "b" :session 1)))]
      (is (true? (:valid? r)))
      (is (= 1 (:migrations r))))))

(deftest refutes
  (let [run (fn [verdict]
              (:valid? (check (pc/refutes :strict-serializable
                                          (reify checker/Checker
                                            (check [_ _ _ _] {:elle verdict})))
                              (history))))]
    (is (true? (run {:valid?   false
                     :not      #{:repeatable-read}
                     :also-not #{:serializable :strong-serializable}})))
    (is (false? (run {:valid? true})))
    (is (false? (run {:valid? :unknown})))))

(defn recorded
  "A history Jepsen recorded, from test/histories."
  [file]
  (with-open [r (-> (str "test/histories/" file ".edn.gz")
                    io/input-stream
                    GZIPInputStream.
                    io/reader
                    PushbackReader.)]
    (h/history (vec (take-while some? (repeatedly #(edn/read {:eof nil} r)))))))

(deftest stale-reads-through-a-followers-gateway
  ; Five nodes on e061ce5, whose leader and one follower were cut off from the
  ; other three: that follower's gateway went on reading from the old leader.
  (let [r (check (workload/monotonic-checker) (recorded "monotonic-stale-follower"))]
    (is (false? (:valid? r)))
    (is (= "10.77.0.11" (key (apply max-key val (:stale-by-server r))))
        "the deposed leader"))
  (let [r (la/check {:consistency-models [:strict-serializable]}
                    (recorded "append-stale-follower"))]
    (is (false? (:valid? r)))
    (is (some #{:G-single-item-realtime} (:anomaly-types r)))
    (is (= #{:strong-snapshot-isolation} (:not r))
        "broken in real time alone: the history is still serializable")
    (is (contains? (:also-not r) :strong-serializable))))

(deftest a-value-read-and-then-lost
  ; Five nodes on a build whose gateways followed the lease and whose write gate
  ; only counted sync standbys. n3's lease lapsed and came back, it showed the
  ; commits its fence had released, and was killed; n1 never had them.
  (let [r     (check (workload/monotonic-checker) (recorded "monotonic-lost-read"))
        first (first (:first r))]
    (is (false? (:valid? r)))
    (is (= {"10.77.0.11" 6} (:stale-by-server r)))
    (is (= ["10.77.0.13" [0 753]] ((juxt :server :value) (:after first))))
    (is (= ["10.77.0.11" [0 752]] ((juxt :server :value) (:saw first))))))

(defn server-error
  [severity sqlstate]
  (PSQLException. (ServerErrorMessage. (str "S" severity (char 0) "C" sqlstate (char 0)))))

(deftest what-an-error-means
  (testing "PostgreSQL refused it"
    (is (c/refused? (server-error "ERROR" "40001")))
    (is (c/refused? (server-error "ERROR" "25006")))
    (is (c/refused? (PSQLException. "ROLLBACK" PSQLState/IN_FAILED_SQL_TRANSACTION))))
  (testing "nobody knows"
    (is (not (c/refused? (server-error "FATAL" "08006"))))
    (is (not (c/refused? (server-error "FATAL" "57P01"))))
    (is (not (c/refused? (server-error "ERROR" "40003"))))
    (is (not (c/refused? (PSQLException. "timeout" PSQLState/CONNECTION_FAILURE))))))
