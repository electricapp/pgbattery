(ns jepsen.pgbattery.client
  "Sessions, transactions, and what a failure means.

  An operation is :fail only when it certainly had no effect. Until COMMIT is
  sent a transaction cannot have committed, whatever broke, so every error
  before that is a :fail. Once COMMIT is sent only an ERROR from PostgreSQL
  itself settles it: a lost connection, a timeout, and a FATAL such as the
  gateway's 08006 all leave it in doubt, and an operation in doubt is :info.
  A transaction which only reads has no effect to be in doubt about."
  (:require [jepsen [client :as client]
                    [core :as jepsen]]
            [jepsen.pgbattery.db :as db]
            [next.jdbc :as j]
            [next.jdbc.result-set :as rs])
  (:import (java.sql Connection)
           (org.postgresql.util PSQLException)))

(defn endpoint
  "Which server a client bound to a node talks to."
  [test node]
  (case (:route test)
    ; The node's own gateway: on most nodes, a follower's.
    :gateway  [node db/gateway-port]
    ; The node's own PostgreSQL, which on most nodes is a hot standby.
    :standby  [node db/postgres-port]
    ; The control's one server.
    :single   [(jepsen/primary test) db/postgres-port]))

(defn connect
  ^Connection [test node]
  (let [[host port] (endpoint test node)]
    (j/get-connection
      {:dbtype         "postgresql"
       :dbname         "postgres"
       :host           host
       :port           port
       :user           "postgres"
       :sslmode        "disable"
       :connectTimeout 5
       :loginTimeout   10
       :socketTimeout  10
       ; Lets the driver put its session settings in the startup packet. Sent as
       ; SETs they are session state, and the gateway severs a session holding
       ; any instead of migrating it.
       :assumeMinServerVersion "13"
       :ApplicationName        "jepsen"})))

(defn sql!
  "Runs one statement and returns its rows, or its update count."
  [conn & sql-params]
  (j/execute! conn (vec sql-params) {:builder-fn rs/as-unqualified-lower-maps}))

;; What an error means

(defn error-summary
  [^PSQLException e]
  [(.getSQLState e) (.getMessage e)])

(defn refused?
  "Did PostgreSQL itself answer this statement with an ERROR? It then had no
  effect: anything PostgreSQL still means to say after a commit is at most a
  WARNING. SQLSTATE 40003 is the one that says it does not know. 25P02 is the
  driver's own word for a COMMIT that PostgreSQL answered with ROLLBACK."
  [^PSQLException e]
  (or (= "25P02" (.getSQLState e))
      (and (not= "40003" (.getSQLState e))
           (some-> (.getServerErrorMessage e) .getSeverity (= "ERROR")))))

(defn aborted
  [error]
  (ex-info "Transaction aborted" {:type ::aborted, :error error}))

(defn in-doubt
  [error]
  (ex-info "Outcome unknown" {:type ::in-doubt, :error error}))

;; Transactions

(def isolation-levels
  {:serializable    "SERIALIZABLE"
   :repeatable-read "REPEATABLE READ"
   :read-committed  "READ COMMITTED"})

(defn txn!
  "Runs (f conn) as one transaction at the test's isolation level, and returns
  op as :ok with the value f returned and the :server that ran it. Throws an
  aborted or in-doubt error otherwise.

  BEGIN carries the level, because setting it on the session would be session
  state; see connect."
  [conn test op f]
  (let [[server value]
        (try (sql! conn (str "BEGIN ISOLATION LEVEL "
                             (isolation-levels (:isolation test))))
             [(-> (sql! conn "SELECT host(inet_server_addr()) AS server")
                  first
                  :server)
              (f conn)]
             (catch PSQLException e
               (throw (aborted (into [:before-commit] (error-summary e))))))]
    (try (sql! conn "COMMIT")
         (catch PSQLException e
           (let [error (into [:commit] (error-summary e))]
             (throw (if (refused? e) (aborted error) (in-doubt error))))))
    (assoc op :type :ok, :value value, :server server)))

(defn statement!
  "Runs one statement as its own transaction, and returns op as :ok with
  (f rows) for a value and the :server its first row names."
  [conn op f & sql-params]
  (try (let [rows (apply sql! conn sql-params)]
         (assoc op :type :ok, :value (f rows), :server (:server (first rows))))
       (catch PSQLException e
         (let [error (into [:statement] (error-summary e))]
           (throw (if (refused? e) (aborted error) (in-doubt error)))))))

;; Sessions

(defn usable?
  "Is this connection fit for another operation? Rolls back whatever a failed
  one left open."
  [^Connection conn]
  (try (sql! conn "ROLLBACK")
       (not (.isClosed conn))
       (catch PSQLException _ false)))

(defn close!
  [^Connection conn]
  (try (.close conn) (catch Exception _)))

(def session-ids "Numbers sessions, so one can be followed across servers." (atom 0))

(defn new-session
  "A client's place to keep one connection, opened when it is first needed and
  again whenever it dies."
  [node]
  {:node node, :current (atom nil)})

(defn end!
  [{:keys [current]}]
  (when-let [{:keys [conn]} (first (reset-vals! current nil))]
    (close! conn)))

(defn current!
  [{:keys [node current]} test]
  (or @current
      (reset! current {:conn (connect test node)
                       :id   (swap! session-ids inc)})))

(defn attempt!
  "Completes op with (f conn), over this session."
  [session test op read-only? f]
  (try
    (let [{:keys [conn id]} (current! session test)
          op (assoc op :session id)]
      (try (f conn op)
           (catch clojure.lang.ExceptionInfo e
             (let [{:keys [type error]} (ex-data e)]
               (when-not (#{::aborted ::in-doubt} type)
                 (throw e))
               (when-not (usable? conn)
                 (end! session))
               (assoc op
                      :type  (if (or read-only? (= ::aborted type)) :fail :info)
                      :error error)))))
    (catch PSQLException e
      ; Only connecting throws this here, and no statement was sent.
      (Thread/sleep 100)
      (assoc op :type :fail, :error (into [:connect] (error-summary e))))))

(defrecord SqlClient [schema read-only? apply! session]
  client/Client
  (open! [this test node]
    (assoc this :session (new-session node)))

  (setup! [this test]
    (when (= (:node session) (jepsen/primary test))
      (let [{:keys [conn]} (current! session test)]
        (doseq [statement (schema test)]
          (sql! conn statement)))))

  (invoke! [this test op]
    (attempt! session test op (read-only? op)
              (fn [conn op] (apply! conn test op))))

  (teardown! [this test])

  (close! [this test]
    (end! session)))

(defn client
  "A client made of (schema test), the statements that create its tables,
  (read-only? op), and (apply! conn test op), which completes an operation with
  txn! or statement!."
  [{:keys [schema read-only? apply!]}]
  (map->SqlClient {:schema schema, :read-only? read-only?, :apply! apply!}))
