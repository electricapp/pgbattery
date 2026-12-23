(defproject pgbattery-jepsen "0.1.0"
  :description "Jepsen tests of pgbattery: strict serializability through the gateway, on five hosts, under faults."
  :url "https://github.com/electricapp/pgbattery"
  :dependencies [[org.clojure/clojure "1.12.7"]
                 [jepsen "0.3.16"]
                 [cheshire "5.13.0"]
                 [com.github.seancorfield/next.jdbc "1.4.72"]
                 [org.postgresql/postgresql "42.7.15"]]
  :main jepsen.pgbattery.cli
  ; A history with many anomalies takes Elle, and the printing of what it found,
  ; well past 1 GB.
  :jvm-opts ["-Xmx4g" "-Djava.awt.headless=true" "-server"])
