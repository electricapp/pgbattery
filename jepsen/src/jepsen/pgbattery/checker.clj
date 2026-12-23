(ns jepsen.pgbattery.checker
  "Whether a run tested anything: did the faults bite, did leadership move under
  the clients, was replication synchronous throughout, did the cluster come
  back. None of these can find an anomaly, so all but the last answer :unknown,
  never false, when a run is no evidence."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [elle.consistency-model :as cm]
            [jepsen [checker :as checker]
                    [history :as h]
                    [store :as store]]
            [jepsen.pgbattery.db :as db]
            [jepsen.pgbattery.nemesis :as nemesis]))

(defn completions
  "The nemesis's completions of operation f."
  [history f]
  (->> history
       (filter #(and (= :nemesis (:process %)) (= f (:f %))))
       (partition-all 2)
       (keep second)))

(defn faults
  "Every requested fault took effect at least once, and at least one of them on
  a primary."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [summary
            (into {}
                  (for [fault (:faults test)
                        :let [ops (completions history
                                               (nemesis/disruptions fault))]]
                    [fault {:tried      (count ops)
                            :hit        (count (filter (comp seq :hit) ops))
                            :on-primary (count (filter #(some (set (:primaries %))
                                                              (:hit %))
                                                       ops))}]))
            packets (->> (completions history :stop-partition)
                         (mapcat (comp vals :dropped))
                         (reduce +))]
        {:valid?  (if (and (every? (comp pos? :hit) (vals summary))
                           (or (empty? summary)
                               (some (comp pos? :on-primary) (vals summary)))
                           (or (not (contains? summary :partition))
                               (pos? packets)))
                    true
                    :unknown)
         :faults  summary
         :packets-dropped packets}))))

(defn whole
  "The cluster was whole again once every fault was healed."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [value (:value (last (completions history :await-whole)))]
        (assoc value :valid? (contains? value :whole-after-s))))))

(defn after-setup
  "The lines a node logged once the cluster was whole."
  [test node]
  (let [file (store/path test node "db.log")]
    (when (.exists ^java.io.File file)
      (with-open [r (io/reader file)]
        (->> (line-seq r)
             (drop-while #(not (str/includes? % db/whole-marker)))
             doall)))))

(defn synchronous
  "Replication stayed synchronous. Once pgbattery has committed its fallback to
  asynchronous replication it documents that an acknowledged write may be lost,
  so such a run cannot hold it to W1."
  []
  (reify checker/Checker
    (check [_ test _ _]
      (let [fallbacks (->> (:nodes test)
                           (mapcat (partial after-setup test))
                           (filter #(and (str/includes? % "Committed to cluster state")
                                         (str/includes? % "SetSyncMode { active: false }"))))]
        {:valid?          (if (seq fallbacks) :unknown true)
         :async-fallbacks (vec fallbacks)}))))

(defn writes
  "The [key value] pairs a transaction writes."
  [op]
  (for [[f k v] (:value op) :when (#{:w :append} f)] [k v]))

(defn reads
  "The [key value] pairs a transaction saw."
  [op]
  (for [[f k vs] (:value op), :when (= :r f), v (if (coll? vs) vs [vs])] [k v]))

(defn migrations
  "How many times a session's next transaction ran on another server."
  [oks]
  (->> (filter :server oks)
       (group-by :session)
       vals
       (map (fn [ops] (count (partition-by :server ops))))
       (map dec)
       (reduce +)))

(defn clients
  "What clients lived through: who served them, whether their sessions moved,
  what they were told, and what became of transactions whose COMMIT went
  unanswered."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops      (h/client-ops history)
            oks      (filter h/ok? ops)
            servers  (frequencies (keep :server oks))
            in-doubt (filter h/info? ops)
            seen     (when (= :txn (:f (first oks)))
                       (into #{} (mapcat reads) oks))]
        (cond-> {:valid?     (if (and (seq (:faults test))
                                      (seq servers)
                                      (< (count servers) 2))
                               :unknown
                               true)
                 :servers    servers
                 :migrations (migrations oks)
                 :in-doubt   (count in-doubt)
                 :errors     (->> ops
                                  (keep :error)
                                  (map #(if (sequential? %) (vec (take 2 %)) %))
                                  frequencies
                                  (sort-by val >)
                                  (into (array-map)))}
          seen (assoc :in-doubt-committed
                      (count (filter #(some seen (writes %)) in-doubt))))))))

(defn refutes
  "Turns an Elle workload's verdict around: valid only if it refutes this model
  by name. For a run of a mistake the test exists to catch."
  [model checker]
  (reify checker/Checker
    (check [_ test history opts]
      (let [verdict (checker/check-safe checker test history opts)
            elle    (:elle verdict verdict)
            ; Elle has several names for some models.
            broken  (map cm/canonical-model-name (concat (:not elle) (:also-not elle)))]
        {:valid?  (contains? (set broken) (cm/canonical-model-name model))
         :verdict verdict}))))

(defn acked-appends
  "Every acknowledged append is in every later read of its key. Elle orders only
  what some read observed, so an append lost before anyone read it is invisible
  to it. One missing from a read was missed by it; one missing from the last
  read of its key is lost."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [; For each key, the appends acknowledged so far.
            step (fn [{:keys [acked pending] :as state} op]
                   (case (:type op)
                     :invoke (assoc-in state [:pending (:process op)] acked)
                     :ok
                     (let [before (get pending (:process op))
                           absent (into {}
                                        (for [[f k vs] (:value op) :when (= :r f)]
                                          [k (vec (remove (set vs) (get before k)))]))]
                       (cond-> (-> state
                                   (update :absent merge absent)
                                   (update :read into (reads op))
                                   (assoc :acked
                                          (reduce (fn [m [k v]]
                                                    (update m k (fnil conj []) v))
                                                  acked
                                                  (writes op))))
                         (some seq (vals absent))
                         (update :missed conj {:absent absent, :op op})))
                     state))
            {:keys [acked missed absent read]}
            (reduce step {:acked {}, :pending {}, :missed [], :absent {}, :read #{}}
                    (h/client-ops history))
            all (for [[k vs] acked, v vs] [k v])]
        {:valid?       (empty? missed)
         :acked        (count all)
         :never-read   (count (remove read all))
         :lost         (reduce + (map count (vals absent)))
         :missed-count (count missed)
         :first-missed (vec (take 3 missed))}))))
