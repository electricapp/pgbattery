(ns jepsen.pgbattery.nemesis
  "Jepsen's combined nemeses, made to show from the nodes themselves that each
  fault bit. A disruptive operation completes with

    :primaries  the nodes that were primaries just before it
    :hit        the nodes on which it is seen to have taken effect

  and the end of a partition with :dropped, the packets each node dropped. The
  faults checker reads these; a fault that hit nothing tests nothing."
  (:require [clojure.string :as str]
            [clj-commons.slingshot :refer [try+ throw+]]
            [jepsen [control :as c]
                    [db :as db]
                    [generator :as gen]
                    [nemesis :as n]
                    [random :as rand]
                    [util :refer [real-pmap]]]
            [jepsen.nemesis [combined :as nc]
                            [time :as nt]]
            [jepsen.pgbattery.db :as pdb]))

(def disruptions
  "Which operation starts each fault."
  {:kill      :kill
   :pause     :pause
   :partition :start-partition
   :clock     :bump-clock})

(def partition-targets
  "The shapes of partition to choose from: a primary alone, a random node
  alone, a majority from the rest, and overlapping majorities in a ring."
  [:primaries :one :majority :majorities-ring])

(defn reachable?
  "Does this node get an answer from a peer? Asked with ICMP, so that a dead
  database is not taken for a partition."
  [peer]
  (try+ (c/exec :ping :-c 1 :-W "0.5" (pdb/ip peer))
        true
        (catch [:type :jepsen.control/nonzero-exit] _ false)))

(defn cut-off
  "The nodes of a grudge that reach none of the peers it bans."
  [test grudge]
  (->> (c/on-nodes test
                   (keys (filter (comp seq val) grudge))
                   (fn [_ node]
                     (not-any? true? (real-pmap reachable? (get grudge node)))))
       (filter val)
       (map key)))

(defn dropped
  "How many packets each node's partition rules have dropped."
  [test]
  (c/on-nodes test
              (fn [_ _]
                (->> (c/su (c/exec :iptables :-nvxL :INPUT))
                     (re-seq #"(?m)^\s*(\d+)\s+\d+\s+DROP")
                     (map (comp parse-long second))
                     (reduce +)))))

(defn clock-offsets
  [test]
  (c/on-nodes test (fn [_ _] (nt/current-offset))))

(defn bumped
  "The nodes whose clocks moved about as far as they were told to. Throws if
  any other clock moved with them."
  [deltas before after]
  (let [moved (merge-with - after before)
        stray (remove #(or (contains? deltas %) (< (abs (moved %)) 1))
                      (keys moved))]
    (when (seq stray)
      (throw+ {:type ::shared-clock, :bumped deltas, :moved moved}))
    (for [[node delta] deltas
          :let [want (/ delta 1000.0)]
          :when (< (abs (- (moved node) want)) (max 1 (* 0.1 (abs want))))]
      node)))

(defn hit
  "The nodes on which a completed disruption is seen to have taken effect."
  [test {:keys [f value]} clocks]
  (case f
    :kill            (for [[node {:keys [killed]}] value :when (pos? killed)]
                       node)
    ; T is stopped by a signal.
    :pause           (for [[node {:keys [paused]}] value
                           :when (= ["T"] (keys paused))]
                       node)
    :start-partition (cut-off test (second value))
    :bump-clock      (bumped value clocks (clock-offsets test))))

(defn witnessed
  "Wraps the combined nemesis to record what its operations did, and adds
  :await-whole, which waits for the healed cluster to be whole again."
  [db nemesis]
  (reify
    n/Reflection
    (fs [_] (conj (set (n/fs nemesis)) :await-whole))

    n/Nemesis
    (setup! [_ test]
      (when (contains? (:faults test) :clock)
        (c/on-nodes test
                    (fn [_ node]
                      (when (try+ (c/exec :systemd-detect-virt :--container)
                                  (catch [:exit 1] _ nil))
                        (throw+ {:type ::shared-clock, :node node}
                                nil
                                (str "Containers share their host's clock; "
                                     "make the nodes with bin/nodes up --vm"))))))
      (witnessed db (n/setup! nemesis test)))

    (invoke! [_ test {:keys [f] :as op}]
      (cond
        (= :await-whole f)
        (assoc op :value
               (try+ {:whole-after-s (pdb/await-whole! test 180)}
                     (catch [:type ::pdb/never-whole] e e)))

        (= :stop-partition f)
        (let [packets (dropped test)]
          (assoc (n/invoke! nemesis test op) :dropped packets))

        (contains? (set (vals disruptions)) f)
        (let [primaries (db/primaries db test)
              clocks    (when (= :bump-clock f) (clock-offsets test))
              op'       (n/invoke! nemesis test op)]
          (assoc op'
                 :primaries primaries
                 :hit       (vec (sort (hit test op' clocks)))))

        true
        (n/invoke! nemesis test op)))

    (teardown! [_ test] (n/teardown! nemesis test))))

(defn lapses
  "Cuts the primary off for about as long as its lease lasts without a quorum,
  heals the network, and kills it at once. The lease comes back with no
  election, over a primary whose standbys may not have heard from it yet, and
  whatever it answered from then on has to outlive it. With only one of the two
  faults, the lapse or the failover alone."
  [faults]
  (repeatedly
    (fn []
      (concat
        (when (:partition faults)
          [{:type :info, :f :start-partition, :value :primaries}
           (gen/sleep (rand/double 1.5))
           {:type :info, :f :stop-partition}])
        (when (:kill faults)
          [(gen/sleep (rand/double 0.5))
           {:type :info, :f :kill, :value :primaries}
           (gen/sleep 6)
           {:type :info, :f :start, :value :all}])
        [(gen/sleep 10)]))))

(defn package
  "The combined nemesis package for the test's faults, on Jepsen's random
  schedule or on one of ours."
  [{:keys [db faults interval partition-targets schedule]}]
  (cond-> (update (nc/nemesis-package
                    {:db        db
                     :faults    faults
                     :interval  interval
                     :partition {:targets partition-targets}
                     :kill      {:targets [:primaries :one :minority :majority :all]}
                     :pause     {:targets [:primaries :one :minority :majority]}
                     :clock     {:targets [:primaries :one :minority :majority]}})
                  :nemesis (partial witnessed db))
    (= :lapses schedule) (assoc :generator (lapses (set faults)))))
