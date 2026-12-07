;; Elle pulls in rhizome (for cycle plotting), which touches java.awt.Toolkit
;; as soon as its namespace loads. This environment has no display, so we
;; force headless mode before any of that loads; must run before the ns form
;; below forces `require`.
(System/setProperty "java.awt.headless" "true")

(ns check
  "Reads a MiniSpanner chaos-history JSON file (Task 12's ExportJSON shape),
  converts it into Elle's expected history/operation format, runs Elle's
  rw-register (write-read register) consistency checker over it, and writes
  a {commit, opCount, partitionsInjected, violations} report as JSON.

  Usage:
    clojure -M check.clj <history.json> <report.json>"
  (:require [clojure.data.json :as json]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [jepsen.history :as h]
            [elle.rw-register :as rw])
  (:import (java.time Instant)))

(defn- parse-time->nanos
  "Parses an RFC3339Nano timestamp (as produced by Go's time.RFC3339Nano)
  into a long count of nanoseconds since the epoch."
  [^String s]
  (let [i (Instant/parse s)]
    (+ (* (.getEpochSecond i) 1000000000) (.getNano i))))

(defn- decode-value
  "Decodes a standard-base64 string into a readable value. Falls back to the
  raw base64 string if the bytes aren't valid UTF-8, since all the checker
  needs is a value that compares equal to itself."
  [^String b64]
  (if (str/blank? b64)
    nil
    (try
      (String. (.decode (java.util.Base64/getDecoder) b64) "UTF-8")
      (catch Exception _ b64))))

(defn- op->events
  "Converts one Task-12 JSON operation map (with :type, :key, :value, :start,
  :end, :ok) into a pair of Elle event maps: an :invoke and its matching
  :ok/:fail completion. `process` is a per-operation process id -- since the
  input history carries no client/process identity, we give every operation
  its own process, which trivially satisfies Elle's per-process invoke/
  completion pairing without asserting anything about concurrency we don't
  know."
  [process {:keys [type key value start end ok]}]
  (let [f            (keyword type) ; "read" -> :read, "write" -> :write
        v            (decode-value value)
        invoke-mop   (case f
                       :read  [:r key nil]
                       :write [:w key v])
        complete-mop (case f
                       :read  [:r key v]
                       :write [:w key v])
        start-t      (parse-time->nanos start)
        end-t        (parse-time->nanos end)]
    [{:type :invoke, :process process, :f f, :value [invoke-mop], :time start-t}
     {:type (if ok :ok :fail), :process process, :f f, :value [complete-mop], :time end-t}]))

(defn- ops->elle-history
  "Converts the full vector of Task-12 operations into a jepsen.history
  History, in true chronological order (invokes sorted by start time,
  completions by end time; ties break invoke-before-completion), which is
  what Elle's realtime-graph relies on -- it reads dependency order off the
  *position* of events in the history, not their :time values."
  [ops]
  (let [events (->> ops
                     (map-indexed (fn [idx op] (op->events idx op)))
                     (mapcat identity))
        rank   (fn [e] (if (= :invoke (:type e)) 0 1))
        sorted (sort-by (juxt :time rank) events)]
    (h/history sorted)))

(defn- anomalies->violations
  "Flattens Elle's {:anomalies {anomaly-key anomaly-value ...}} map into a
  plain JSON-serializable vector. Anomaly values can contain Elle/Jepsen
  records (ops, graphs) that clojure.data.json can't encode directly, so we
  render each one's detail with pr-str, which is always a string."
  [anomalies]
  (vec (for [[k v] anomalies]
         {:type (name k)
          :detail (pr-str v)})))

(defn -main [history-path report-path]
  (let [ops      (json/read-str (slurp history-path) :key-fn keyword)
        history  (ops->elle-history ops)
        ;; MiniSpanner's contract is per-key linearizability under a
        ;; strict-serializable transaction order, so we tell Elle to infer
        ;; each key's version order from realtime completion order; without
        ;; this, independent single-key writes with no connecting read carry
        ;; no inferable order and a stale read can slip through undetected.
        result   (rw/check {:consistency-models [:strict-serializable]
                             :linearizable-keys? true}
                            history)
        violations (if (true? (:valid? result))
                     []
                     (anomalies->violations (:anomalies result)))
        commit   (-> (shell/sh "git" "rev-parse" "HEAD") :out str/trim)
        report   {:commit commit
                  :opCount (count ops)
                  ;; Task 12's JSON history shape carries no fault-injection
                  ;; metadata, so this checker can't recover it from the
                  ;; input file; a future task that threads that info through
                  ;; would populate this properly.
                  :partitionsInjected 0
                  :violations violations}]
    (spit report-path (json/write-str report))
    (println (str "wrote " report-path ": "
                  (count violations) " violation(s), "
                  "valid?=" (:valid? result)))
    ;; Elle/tesser leave non-daemon executor threads running, which would
    ;; otherwise keep the JVM alive past a successful run.
    (System/exit 0)))

(apply -main *command-line-args*)
