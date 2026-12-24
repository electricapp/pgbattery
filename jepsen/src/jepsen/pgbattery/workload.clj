(ns jepsen.pgbattery.workload
  "The workloads. Each is Jepsen's own generator and checker where Jepsen has
  one, with a client that speaks SQL. The transactional ones are held to the
  model the isolation level promises; see models."
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [generator :as gen]
                    [history :as h]
                    [independent :as independent]
                    [random :as rand]
                    [util :as util]]
            [jepsen.pgbattery [checker :as pc]
                              [client :as c]]
            [jepsen.tests [bank :as bank]
                          [causal-reverse :as causal-reverse]
                          [linearizable-register :as register]
                          [long-fork :as long-fork]]
            [jepsen.tests.cycle [append :as append]
                                [wr :as wr]]))

(def models
  "What each isolation level is held to. One PostgreSQL takes a transaction's
  snapshot after its BEGIN and shows it every commit already acknowledged, so
  each level is held to its real-time form. The control runs establish that
  this is not asking more than PostgreSQL gives."
  {:serializable    :strict-serializable
   :repeatable-read :strong-snapshot-isolation
   :read-committed  :strong-read-committed})

(defn model
  [opts]
  (or (:consistency-model opts) (models (:isolation opts))))

(defn read-only-txn?
  [op]
  (every? (comp #{:r} first) (:value op)))

(defn final-reads
  "Reads every key twice over: a client whose session died in the last fault
  spends its first transaction finding out."
  [gen]
  (gen/phases gen gen))

;; Elle: list append

(defn append-table
  "Spreads keys over a few tables, so that transactions cross them."
  [k]
  (str "append" (mod k 3)))

(defn append!
  [conn test op]
  (c/txn! conn test op
          (fn [conn]
            (vec
              (for [[f k v] (:value op) :let [table (append-table k)]]
                (case f
                  :r [:r k (some->> (c/sql! conn (str "SELECT val FROM " table " WHERE id = ?") k)
                                    first
                                    :val
                                    (#(str/split % #","))
                                    (mapv parse-long))]
                  :append (do (c/sql! conn
                                      (str "INSERT INTO " table " AS t (id, val) VALUES (?, ?) "
                                           "ON CONFLICT (id) DO UPDATE SET val = t.val || ',' || ?")
                                      k (str v) (str v))
                              [f k v])))))))

(defn append
  [opts]
  (let [t (append/test {:key-count          (:key-count opts)
                        :min-txn-length     1
                        :max-txn-length     (:max-txn-length opts)
                        :max-writes-per-key (:max-writes-per-key opts)
                        :consistency-models [(model opts)]})]
    (assoc t
           :final-generator (final-reads (:final-generator t))
           :checker (checker/compose {:elle  (:checker t)
                                      :acked (pc/acked-appends)})
           :client  (c/client
                      {:schema     (fn [_]
                                     (for [k (range 3)]
                                       (str "CREATE TABLE " (append-table k)
                                            " (id int PRIMARY KEY, val text NOT NULL)")))
                       :read-only? read-only-txn?
                       :apply!     append!}))))

;; Elle: read-write registers

(defn write-register!
  [conn table k v]
  (c/sql! conn
          (str "INSERT INTO " table " (id, val) VALUES (?, ?) "
               "ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val")
          k v))

(defn read-register
  [conn table k]
  (:val (first (c/sql! conn (str "SELECT val FROM " table " WHERE id = ?") k))))

(defn registers-client
  "Executes transactions of [:r k nil] and [:w k v]."
  [table]
  (c/client
    {:schema     (fn [_]
                   [(str "CREATE TABLE " table " (id int PRIMARY KEY, val int NOT NULL)")])
     :read-only? read-only-txn?
     :apply!     (fn [conn test op]
                   (c/txn! conn test op
                           (fn [conn]
                             (vec (for [[f k v] (:value op)]
                                    (case f
                                      :r [:r k (read-register conn table k)]
                                      :w (do (write-register! conn table k v)
                                             [f k v])))))))}))

(defn wr
  [opts]
  (let [t (wr/test {:key-count          (:key-count opts)
                    :min-txn-length     1
                    :max-txn-length     (:max-txn-length opts)
                    :max-writes-per-key (:max-writes-per-key opts)
                    :consistency-models [(model opts)]
                    ; Orders the versions of a key by the transactions that
                    ; read one and wrote the next.
                    :wfr-keys?          true})]
    (assoc t
           :final-generator (final-reads (:final-generator t))
           :client (registers-client "wr"))))

;; Long fork: two reads that disagree on the order of two writes

(defn long-fork
  [_]
  (assoc (long-fork/workload 3)
         :client (registers-client "long_fork")))

;; Bank: money moves between accounts, and every read sees all of it

(defn transfer!
  [conn {:keys [from to amount]}]
  (let [balance (fn [account]
                  (:val (first (c/sql! conn "SELECT val FROM bank WHERE id = ?" account))))
        from'   (- (balance from) amount)
        to'     (+ (balance to) amount)]
    (when (neg? from')
      (throw (c/aborted [:insufficient-funds])))
    (c/sql! conn "UPDATE bank SET val = ? WHERE id = ?" from' from)
    (c/sql! conn "UPDATE bank SET val = ? WHERE id = ?" to' to)))

(defn bank
  [_]
  (let [t (bank/test)]
    (assoc t
           :final-generator (gen/limit 20 (gen/repeat {:f :read}))
           :client
           (c/client
             {:schema     (fn [test]
                            (cons "CREATE TABLE bank (id int PRIMARY KEY, val int NOT NULL)"
                                  (for [account (:accounts test)]
                                    (str "INSERT INTO bank VALUES (" account ", "
                                         (if (= account (first (:accounts test)))
                                           (:total-amount test)
                                           0)
                                         ")"))))
              :read-only? (comp #{:read} :f)
              :apply!     (fn [conn test {:keys [f value] :as op}]
                            (c/txn! conn test op
                                    (fn [conn]
                                      (case f
                                        :read (into (sorted-map)
                                                    (map (juxt :id :val))
                                                    (c/sql! conn "SELECT id, val FROM bank"))
                                        :transfer (do (transfer! conn value) value)))))}))))

;; Causal reverse: a write visible without one that finished before it began

(defn causal-reverse!
  [conn test {:keys [f value] :as op}]
  (let [[k v] value
        table #(str "causal_reverse" (mod % 3))]
    (c/txn! conn test op
            (fn [conn]
              (case f
                :write (do (c/sql! conn (str "INSERT INTO " (table v) " VALUES (?, ?)") k v)
                           value)
                :read  (->> (range 3)
                            (mapcat #(c/sql! conn (str "SELECT v FROM " (table %) " WHERE k = ?") k))
                            (map :v)
                            (into (sorted-set))
                            (independent/tuple k)))))))

(defn causal-reverse
  "Jepsen's checker with a generator of our own: the one it comes with emits a
  single read per key."
  [opts]
  {:checker   (independent/checker (causal-reverse/checker))
   :generator (independent/concurrent-generator
                (count (:nodes opts))
                (range)
                (fn [_]
                  (gen/limit 200 (gen/mix [(gen/repeat {:f :read})
                                           (map (fn [x] {:f :write, :value x}) (range))]))))
   :client    (c/client
                {:schema     (fn [_]
                               (for [i (range 3)]
                                 (str "CREATE TABLE causal_reverse" i
                                      " (k int, v int, PRIMARY KEY (k, v))")))
                 :read-only? (comp #{:read} :f)
                 :apply!     causal-reverse!})})

;; Monotonic: a counter that no later transaction may see lower

(defn stale
  "Every completed operation that saw less than some operation which had
  completed before it began. An increment must see strictly more."
  [history]
  (loop [[op & more] (seq (h/client-ops history))
         newest {}     ; key -> the completed op that saw the most
         floors {}     ; process -> newest when its operation began
         errors []]
    (if-not op
      errors
      (let [{:keys [type process f]} op]
        (case type
          :invoke (recur more newest (assoc floors process newest) errors)
          :ok     (let [[k v] (:value op)
                        v     (or v 0)
                        prior (get-in floors [process k])
                        least (cond-> (if prior (second (:value prior)) 0)
                                (= :increment f) inc)]
                    (recur more
                           (cond-> newest
                             (< (or (second (:value (newest k))) 0) v)
                             (assoc k op))
                           floors
                           (cond-> errors
                             (< v least) (conj {:saw op, :after prior}))))
          (recur more newest floors errors))))))

(defn monotonic-checker
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [errors (stale history)
            behind (fn [{:keys [saw after]}]
                     (util/nanos->secs (- (:time saw) (:time after))))]
        {:valid?          (empty? errors)
         :stale-count     (count errors)
         :worst-lag-s     (when (seq errors) (apply max (map behind errors)))
         :stale-by-server (frequencies (map (comp :server :saw) errors))
         :first           (vec (take 3 errors))}))))

(defn monotonic
  [opts]
  (let [ks  (range (:key-count opts))
        op  (fn [f] (fn [_ _] {:f f, :value [(rand/nth (vec ks)) nil]}))]
    {:generator       (gen/mix [(op :increment) (op :read) (op :read)])
     :final-generator (gen/limit (* 4 (count ks)) (op :read))
     :checker         (monotonic-checker)
     :client
     (c/client
       {:schema     (fn [_] ["CREATE TABLE monotonic (id int PRIMARY KEY, val int NOT NULL)"])
        :read-only? (comp #{:read} :f)
        :apply!
        (fn [conn test {:keys [f value] :as op}]
          (let [[k _] value]
            (c/txn! conn test op
                    (fn [conn]
                      [k (case f
                           :read (read-register conn "monotonic" k)
                           :increment
                           (-> (c/sql! conn
                                       (str "INSERT INTO monotonic AS m (id, val) VALUES (?, 1) "
                                            "ON CONFLICT (id) DO UPDATE SET val = m.val + 1 "
                                            "RETURNING val")
                                       k)
                               first
                               :val))]))))})}))

;; Register: single statements, checked by Knossos for linearizability

(defn register!
  [conn {:keys [f value] :as op}]
  (let [[k v]  value
        server "host(inet_server_addr()) AS server"
        result (fn [f] (fn [rows] (independent/tuple k (f rows))))]
    (case f
      :read  (c/statement! conn op (result (comp :val first))
                           (str "SELECT " server
                                ", (SELECT val FROM register WHERE id = ?) AS val")
                           k)
      :write (c/statement! conn op (result (constantly v))
                           (str "INSERT INTO register (id, val) VALUES (?, ?) "
                                "ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val "
                                "RETURNING " server)
                           k v)
      ; A row comes back only if the value was the expected one.
      :cas   (let [[old new] v
                   op' (c/statement! conn op count
                                     (str "UPDATE register SET val = ? "
                                          "WHERE id = ? AND val = ? RETURNING " server)
                                     new k old)]
               (assoc op'
                      :type  (if (= 1 (:value op')) :ok :fail)
                      :value value)))))

(defn register
  [opts]
  (assoc (register/test {:nodes (:nodes opts), :per-key-limit 100})
         :client
         (c/client
           {:schema     (fn [_] ["CREATE TABLE register (id int PRIMARY KEY, val int NOT NULL)"])
            :read-only? (comp #{:read} :f)
            :apply!     (fn [conn _ op] (register! conn op))})))

(def workloads
  {:append         append
   :wr             wr
   :bank           bank
   :long-fork      long-fork
   :causal-reverse causal-reverse
   :monotonic      monotonic
   :register       register})
