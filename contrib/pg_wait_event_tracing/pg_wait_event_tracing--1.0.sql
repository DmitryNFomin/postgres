/* contrib/pg_wait_event_tracing/pg_wait_event_tracing--1.0.sql */

\echo Use "CREATE EXTENSION pg_wait_event_tracing" to load this file. \quit

CREATE FUNCTION pg_stat_get_wait_event_timing(
    IN pid int4 DEFAULT NULL,
    OUT pid integer,
    OUT backend_type text,
    OUT procnumber integer,
    OUT wait_event_type text,
    OUT wait_event text,
    OUT calls bigint,
    OUT total_time_ms double precision,
    OUT avg_time_us double precision,
    OUT max_time_us double precision,
    OUT histogram bigint[])
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_stat_get_wait_event_timing'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;

CREATE VIEW pg_stat_wait_event_timing AS
    SELECT
        t.pid,
        t.backend_type,
        t.procnumber,
        t.wait_event_type,
        t.wait_event,
        t.calls,
        t.total_time_ms,
        t.avg_time_us,
        t.max_time_us,
        t.histogram
    FROM pg_stat_get_wait_event_timing(NULL) t;
REVOKE ALL ON pg_stat_wait_event_timing FROM PUBLIC;
GRANT SELECT ON pg_stat_wait_event_timing TO pg_read_all_stats;

CREATE FUNCTION pg_stat_get_wait_event_timing_overflow(
    IN pid int4 DEFAULT NULL,
    OUT pid integer,
    OUT backend_type text,
    OUT procnumber integer,
    OUT lwlock_overflow_count bigint,
    OUT flat_overflow_count bigint,
    OUT reset_count bigint,
    OUT dropped_waits bigint,
    OUT dropped_ns bigint)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_stat_get_wait_event_timing_overflow'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;

CREATE VIEW pg_stat_wait_event_timing_overflow AS
    SELECT
        t.pid,
        t.backend_type,
        t.procnumber,
        t.lwlock_overflow_count,
        t.flat_overflow_count,
        t.reset_count,
        t.dropped_waits,
        t.dropped_ns
    FROM pg_stat_get_wait_event_timing_overflow(NULL) t;
REVOKE ALL ON pg_stat_wait_event_timing_overflow FROM PUBLIC;
GRANT SELECT ON pg_stat_wait_event_timing_overflow TO pg_read_all_stats;

-- Taxonomy for the histogram column on pg_stat_wait_event_timing.  The
-- histogram array has one entry per bucket, in ascending order.  This view
-- names them so callers do not have to memorise the layout; join against it
-- via unnest(histogram) WITH ORDINALITY.
--
-- WARNING: keep this list in lock-step with PWET_HISTOGRAM_BUCKETS and
-- pwet_timing_bucket() in pg_wait_event_tracing.c.  Bin edges are powers of
-- two in nanoseconds; labels are the approximate decimal-microsecond grid.
CREATE VIEW pg_wait_event_timing_histogram_buckets AS
    SELECT bucket_idx, lower_ns, upper_ns, label
    FROM (VALUES
        ( 0,             0::bigint,         1024::bigint,  '<1us'::text),
        ( 1,          1024::bigint,         2048::bigint,  '1-2us'),
        ( 2,          2048::bigint,         4096::bigint,  '2-4us'),
        ( 3,          4096::bigint,         8192::bigint,  '4-8us'),
        ( 4,          8192::bigint,        16384::bigint,  '8-16us'),
        ( 5,         16384::bigint,        32768::bigint,  '16-32us'),
        ( 6,         32768::bigint,        65536::bigint,  '32-64us'),
        ( 7,         65536::bigint,       131072::bigint,  '64-128us'),
        ( 8,        131072::bigint,       262144::bigint,  '128-256us'),
        ( 9,        262144::bigint,       524288::bigint,  '256-512us'),
        (10,        524288::bigint,      1048576::bigint,  '512us-1ms'),
        (11,       1048576::bigint,      2097152::bigint,  '1-2ms'),
        (12,       2097152::bigint,      4194304::bigint,  '2-4ms'),
        (13,       4194304::bigint,      8388608::bigint,  '4-8ms'),
        (14,       8388608::bigint,     16777216::bigint,  '8-16ms'),
        (15,      16777216::bigint,     33554432::bigint,  '16-32ms'),
        (16,      33554432::bigint,     67108864::bigint,  '32-64ms'),
        (17,      67108864::bigint,    134217728::bigint,  '64-128ms'),
        (18,     134217728::bigint,    268435456::bigint,  '128-256ms'),
        (19,     268435456::bigint,    536870912::bigint,  '256-512ms'),
        (20,     536870912::bigint,   1073741824::bigint,  '512ms-1s'),
        (21,    1073741824::bigint,   2147483648::bigint,  '1-2s'),
        (22,    2147483648::bigint,   4294967296::bigint,  '2-4s'),
        (23,    4294967296::bigint,   8589934592::bigint,  '4-8s'),
        (24,    8589934592::bigint,  17179869184::bigint,  '8-16s'),
        (25,   17179869184::bigint,  34359738368::bigint,  '16-32s'),
        (26,   34359738368::bigint,  68719476736::bigint,  '32-64s'),
        (27,   68719476736::bigint, 137438953472::bigint,  '64-128s'),
        (28,  137438953472::bigint, 274877906944::bigint,  '128-256s'),
        (29,  274877906944::bigint, 549755813888::bigint,  '256-512s'),
        (30,  549755813888::bigint, 1099511627776::bigint, '512s-1024s'),
        (31, 1099511627776::bigint, NULL::bigint,          '>=1024s')
    ) AS t(bucket_idx, lower_ns, upper_ns, label);

CREATE FUNCTION pg_stat_reset_wait_event_timing(pid int4 DEFAULT NULL)
RETURNS void
AS 'MODULE_PATHNAME', 'pg_stat_reset_wait_event_timing'
LANGUAGE C VOLATILE;

CREATE FUNCTION pg_stat_reset_wait_event_timing_all()
RETURNS void
AS 'MODULE_PATHNAME', 'pg_stat_reset_wait_event_timing_all'
LANGUAGE C VOLATILE;
REVOKE EXECUTE ON FUNCTION pg_stat_reset_wait_event_timing_all() FROM PUBLIC;

-- Per-class capacity of the dense timing table, for comparison against
-- "SELECT type, count(*) FROM pg_wait_events GROUP BY type" (see the
-- module's "capacity" regression test).
CREATE FUNCTION pg_wait_event_tracing_capacity(
    OUT type text,
    OUT capacity int4)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_wait_event_tracing_capacity'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;

-- Is any statement hook of this module installed in the calling backend?
-- Nothing is installed until the trace level is switched on; leaving it
-- removes each hook that is still the head of its chain (one that another
-- module chained on top of stays, inert, and keeps this true).  Reveals nothing
-- about any other backend, so it stays readable by everyone, like
-- pg_wait_event_tracing_capacity() above.
CREATE FUNCTION pg_wait_event_tracing_hooks_installed()
RETURNS boolean
AS 'MODULE_PATHNAME', 'pg_wait_event_tracing_hooks_installed'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;

-- What each process last published about its capture state.  A process that
-- has never enabled capture has published nothing and shows the defaults:
-- level off, not registered, no timing buffer, no hooks.  The calling
-- session reports its live state.
--
--   level            capture level in effect (off, stats, trace)
--   registered       the module's consumer is registered with core
--   timing_enabled   the process has a local wait event buffer
--   hooks            bitmask of installed statement hooks
--   drains, records  batches and records the consumer has accounted
--   dropped          waits core dropped because its buffer was full
--   markers_dropped  statement markers dropped (trace level)
--   reconcile_failed the last attempt to change the capture state failed
--                    and the process was left at off
--   pending          a capture change is waiting for a safe point
--   xact_callback    the transaction callback is registered in the process
CREATE FUNCTION pg_wait_event_tracing_get_processes(
    OUT pid integer,
    OUT backend_type text,
    OUT procnumber integer,
    OUT level text,
    OUT registered boolean,
    OUT timing_enabled boolean,
    OUT hooks integer,
    OUT drains bigint,
    OUT records bigint,
    OUT dropped bigint,
    OUT markers_dropped bigint,
    OUT reconcile_failed boolean,
    OUT pending boolean,
    OUT xact_callback boolean)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_wait_event_tracing_get_processes'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;

CREATE VIEW pg_wait_event_tracing_processes AS
    SELECT * FROM pg_wait_event_tracing_get_processes();
REVOKE ALL ON pg_wait_event_tracing_processes FROM PUBLIC;
GRANT SELECT ON pg_wait_event_tracing_processes TO pg_read_all_stats;
REVOKE EXECUTE ON FUNCTION pg_wait_event_tracing_get_processes() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_wait_event_tracing_get_processes() TO pg_read_all_stats;

-- Trace level (pg_wait_event_tracing.capture = trace): a per-session ring
-- buffer of individual completed waits plus query-attribution markers.
-- Reading a session's trace exposes its query_id and wait sequence, which
-- can leak across SECURITY DEFINER call chains, so the view AND both
-- underlying SRFs are locked to pg_read_all_stats, matching v6.
CREATE FUNCTION pg_get_backend_wait_event_trace(
    OUT seq int8,
    OUT timestamp_ns int8,
    OUT wait_event_type text,
    OUT wait_event text,
    OUT duration_us float8,
    OUT query_id int8,
    OUT depth int4)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_get_backend_wait_event_trace'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;

CREATE VIEW pg_backend_wait_event_trace AS
    SELECT
        t.seq,
        t.timestamp_ns,
        t.wait_event_type,
        t.wait_event,
        t.duration_us,
        t.query_id,
        t.depth
    FROM pg_get_backend_wait_event_trace() t;
REVOKE ALL ON pg_backend_wait_event_trace FROM PUBLIC;
GRANT SELECT ON pg_backend_wait_event_trace TO pg_read_all_stats;
-- Revoke the session-local SRF itself, not just the view, so a role that
-- can enable trace cannot read its own ring via the function and bypass
-- the view.
REVOKE EXECUTE ON FUNCTION pg_get_backend_wait_event_trace() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_get_backend_wait_event_trace() TO pg_read_all_stats;

-- Cross-backend reader, keyed by procnumber (reads ACTIVE and ORPHANED
-- rings alike -- fix 3 -- tagging every row with owner_pid, the ring's
-- producer, live or, for an orphan, its last-known pid; see
-- pg_stat_clear_orphaned_wait_event_rings() below for the orphan
-- lifecycle).
CREATE FUNCTION pg_get_wait_event_trace(
    procnumber int4,
    OUT owner_pid int4,
    OUT seq int8,
    OUT timestamp_ns int8,
    OUT wait_event_type text,
    OUT wait_event text,
    OUT duration_us float8,
    OUT query_id int8,
    OUT depth int4)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_get_wait_event_trace'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;
REVOKE EXECUTE ON FUNCTION pg_get_wait_event_trace(int4) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_get_wait_event_trace(int4) TO pg_read_all_stats;

-- Administrative sweep (fix 3): free every trace ring whose owner has
-- exited.  Cluster-scope and mutating, so -- like
-- pg_stat_reset_wait_event_timing_all() -- it is superuser-only in C and
-- NOT granted to pg_read_all_stats.
CREATE FUNCTION pg_stat_clear_orphaned_wait_event_rings()
RETURNS int8
AS 'MODULE_PATHNAME', 'pg_stat_clear_orphaned_wait_event_rings'
LANGUAGE C VOLATILE;
REVOKE EXECUTE ON FUNCTION pg_stat_clear_orphaned_wait_event_rings() FROM PUBLIC;

-- Query-attribution view over a procnumber's trace ring (fix 6).  Each
-- statement's waits are summed per wait event into a bucket named by the
-- statement's opening marker.  The rule, applied to the markers in seq
-- order:
--
--  * TxnCommit and TxnAbort with a nonzero depth were written inside a
--    running utility statement (COMMIT or ROLLBACK in a procedure or DO
--    block, the internal transactions of VACUUM or CREATE INDEX
--    CONCURRENTLY).  That statement goes on, so these markers are ignored
--    by every rule below.  "TxnCommit" and "TxnAbort" mean depth 0.
--
--  * IdleInTransaction is Idle written while a transaction that can still
--    commit is open (an explicit transaction block, or the implicit
--    transaction of the extended protocol waiting for its Sync).  Every
--    rule below that names Idle applies to it too, except where it is
--    named separately.
--
--  * Utility level L counts open top-level-or-nested utility statements:
--    UtilityStart adds one (after the marker), UtilityEnd subtracts one
--    but never below zero, Idle and TxnAbort reset it.  TxnCommit does
--    not.  UtilityEnd is written on error too, so L is exact as long as
--    the ring holds the whole utility statement (see the ambiguities
--    below for when it does not).  L at a
--    marker is the value before that marker is applied.  A marker is
--    "top-level" when its depth is 0 and L is 0: statements run by a
--    DO block, a CALL, an EXECUTE or CREATE TABLE AS then belong to the
--    outer statement, whose UtilityStart does not raise the executor
--    depth but does raise L.
--
--  * A top-level QueryStart always opens a statement bucket.  A top-level
--    UtilityStart or ExecStart opens one unless the nearest preceding
--    marker among the top-level QueryStart/UtilityStart/ExecStart, the
--    UtilityEnd at depth 0 that brings L back to 0 (UtilityEnd carries the
--    executor depth around the utility statement: a SHOW that a function
--    runs while a plan is made does not end anything), Idle, TxnCommit and
--    TxnAbort is a top-level QueryStart or UtilityStart (that statement is
--    already open).  So an EXECUTE of a prepared statement
--    over the extended protocol (ExecStart only, no QueryStart) opens a
--    bucket, and so does an ExecStart right after TxnCommit with no Idle
--    in between (the next message was already buffered), but a simple
--    query's QueryStart/ExecStart pair, or a plan revalidation, is one
--    bucket; a prepared statement executed right after a CALL in the same
--    pipeline (UtilityEnd, then ExecStart) is a bucket of its own.
--
--  * Idle and TxnAbort open the synthetic '<idle>' bucket.  Waits before
--    the first of these or of an opener are '<unattributed>'.
--
--  * Pre-statement phase.  Between the arrival of a request and its
--    opening marker the backend can already wait: plan cache locks in
--    Bind, relation locks in parse analysis.  Take an opener O and the
--    nearest closer C (Idle, TxnCommit or TxnAbort) before it; if no other
--    opener lies between them, the waits between C and O whose type is not
--    'Client' belong to O, with phase 'pre'.  Client waits (ClientRead and
--    the like) are idle time and stay in '<idle>'.
--
--  * Delayed commit.  An extended-protocol client can send its Sync only
--    after the backend has waited for input: the statement has ended, an
--    IdleInTransaction follows, and the commit that the Sync runs comes
--    after it.  When a statement opened between the closer before the
--    IdleInTransaction and the IdleInTransaction itself, and no opener
--    lies between the IdleInTransaction and the next TxnCommit, the waits
--    of that segment and of the segment from the TxnCommit to the next
--    closer (if it has no opener either) whose type is not 'Client' go to
--    the bucket of the latest opener, the transaction's last statement,
--    with phase 'statement': the same bucket they get when the Sync
--    arrives with the statement.  Client waits stay in '<idle>'.
--
--  * A request that fails before any statement starts (lock_timeout
--    during Bind, say) has the waits between its Idle and the following
--    TxnAbort or TxnCommit, with no opener in between and type other than
--    'Client', in the synthetic '<no-statement>' bucket.  After an
--    IdleInTransaction this applies to a following TxnAbort, and to a
--    TxnCommit that is not a delayed commit.
--
--  * Every other wait stays in the bucket of the latest opener, Idle or
--    TxnAbort, so the waits after ExecEnd (the commit WAL flush and
--    synchronous replication wait, which precede TxnCommit) and after
--    TxnCommit (cleanup after the commit) but before Idle stay with their
--    statement.
--
-- Output column phase: 'pre' for the moved waits, 'statement' for the
-- rest of a statement bucket, NULL for the synthetic buckets.
-- Every non-'Query' record in the ring is counted exactly once.
--
-- Known ambiguities: with no commit between two statements of an
-- explicit transaction or pipeline, waits between the end of one
-- statement and the start marker of the next stay with the earlier one;
-- when the next request was already buffered (no Idle), end-of-
-- transaction work after TxnCommit counts as the next statement's 'pre'
-- phase, and a request that fails before any statement starts (the
-- '<no-statement>' case) is not recognized, its waits staying with the
-- preceding statement, since only an Idle marker tells it from that
-- statement's end-of-transaction work; two Parse messages pipelined
-- ahead of their Executes (QueryStart, QueryStart, ExecStart, ExecStart)
-- attribute the first Execute to the second Parse; a commit that fails
-- at a delayed Sync (a deferred constraint, a serialization failure)
-- cannot be told from a request that fails, so its waits go to
-- '<no-statement>', while the same failure with the Sync sent at once
-- stays with the statement; a non-Client wait during the pause before a
-- delayed Sync (interrupt processing) goes with the commit to the last
-- statement; an extended-protocol SELECT keeps its executor open until
-- the commit or the next Bind, so no IdleInTransaction is written for it
-- and the pause before a delayed Sync (or between Executes with a row
-- limit) stays in its bucket, as Client waits; statements run by deferred
-- triggers at commit open buckets of their own; and when the ring holds
-- the inside of a utility statement but not its UtilityStart (capture was
-- switched to trace while it ran, or the ring wrapped past it), L is too
-- low until the next Idle or TxnAbort, so the statements it runs read as
-- top-level.
--
-- A Dropped record stands for waits that did not fit the process's local
-- buffer (query_id is their number, duration_us their total time).  It is
-- written after the last buffered record of its batch and before the markers
-- still queued, so its position is approximate; it is counted as that many
-- calls of a wait of type Dropped in the bucket open at that record.
--
-- The rule is pg_wait_event_trace_attribute(), applied to an array of
-- trace records; pg_wait_event_trace_by_statement() applies it to a
-- backend's ring.  The first works on its argument alone, so it keeps the
-- default EXECUTE grant (it is also how the rule is tested on fixed marker
-- streams).  The second has the grants of the underlying
-- pg_get_wait_event_trace(): PUBLIC revoked, pg_read_all_stats granted
-- (it is a read-only view over the same data, just pre-aggregated).
CREATE TYPE pg_wait_event_trace_record AS (
    seq int8,
    wait_event_type text,
    wait_event text,
    duration_us float8,
    query_id int8,
    depth int4);

CREATE FUNCTION pg_wait_event_trace_attribute(
    records pg_wait_event_trace_record[],
    OUT bucket text,
    OUT statement_seq int8,
    OUT query_id int8,
    OUT phase text,
    OUT wait_event_type text,
    OUT wait_event text,
    OUT calls int8,
    OUT total_time_us float8)
RETURNS SETOF record
LANGUAGE SQL
IMMUTABLE
PARALLEL SAFE
AS $$
WITH trace AS (
    SELECT seq, wait_event_type,
           -- a transaction end inside a running utility statement is not a
           -- statement boundary: give it a name no rule below looks at
           CASE WHEN wait_event_type = 'Query' AND depth > 0
                     AND wait_event IN ('TxnCommit', 'TxnAbort')
                THEN 'TxnInUtility' ELSE wait_event END AS wait_event,
           duration_us, query_id, depth,
           (wait_event_type = 'Query') AS is_marker
    FROM unnest(records)
),
-- Utility level L: a running sum clamped at zero, restarted at every
-- Idle/IdleInTransaction/TxnAbort.  For a walk clamped at zero,
-- L = P - min(0, min P) where P is the plain running sum.
lvl1 AS (
    SELECT t.*,
           count(*) FILTER (WHERE is_marker AND wait_event IN
                               ('Idle', 'IdleInTransaction', 'TxnAbort'))
               OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS ugrp,
           CASE WHEN is_marker AND wait_event = 'UtilityStart' THEN 1
                WHEN is_marker AND wait_event = 'UtilityEnd' THEN -1
                ELSE 0 END AS dl
    FROM trace t
),
lvl2 AS (
    SELECT l.*,
           sum(dl) OVER (PARTITION BY ugrp ORDER BY seq ROWS UNBOUNDED PRECEDING) AS p
    FROM lvl1 l
),
lvl3 AS (
    SELECT l.*,
           p - least(0, min(p) OVER (PARTITION BY ugrp ORDER BY seq
                                     ROWS UNBOUNDED PRECEDING)) AS l_after
    FROM lvl2 l
),
lvl4 AS (
    SELECT l.*,
           coalesce(lag(l_after) OVER (PARTITION BY ugrp ORDER BY seq), 0) AS l_before
    FROM lvl3 l
),
kinds AS (
    SELECT seq, wait_event_type, wait_event, duration_us, query_id, is_marker,
           (is_marker AND wait_event IN ('Idle', 'IdleInTransaction',
                                         'TxnCommit', 'TxnAbort')) AS is_closer,
           CASE WHEN is_marker AND depth = 0 AND l_before = 0
                THEN CASE wait_event WHEN 'QueryStart' THEN 'QS'
                                     WHEN 'UtilityStart' THEN 'US'
                                     WHEN 'ExecStart' THEN 'ES' END
           END AS start_kind,
           CASE WHEN is_marker AND wait_event IN ('Idle', 'IdleInTransaction',
                                                  'TxnCommit', 'TxnAbort')
                THEN wait_event END AS closer_kind,
           CASE WHEN is_marker AND wait_event = 'UtilityEnd' AND depth = 0
                     AND l_after = 0
                THEN 'UE' END AS end_kind
    FROM lvl4
),
-- The marker immediately before each reference marker (top-level start,
-- end of a top-level utility statement, or closer), among reference markers
-- only.
refs AS (
    SELECT seq,
           lag(coalesce(start_kind, end_kind, closer_kind)) OVER (ORDER BY seq)
               AS prev_ref
    FROM kinds
    WHERE start_kind IS NOT NULL OR end_kind IS NOT NULL
          OR closer_kind IS NOT NULL
),
opened AS (
    SELECT k.*,
           (k.start_kind = 'QS'
            OR (k.start_kind IN ('US', 'ES')
                AND coalesce(r.prev_ref, '') NOT IN ('QS', 'US'))) AS is_opener,
           (k.is_marker AND k.wait_event IN ('Idle', 'IdleInTransaction',
                                             'TxnAbort')) AS is_idle_open
    FROM kinds k
    LEFT JOIN refs r USING (seq)
),
-- bucket_group numbers the v11-style buckets (latest opener/Idle/
-- IdleInTransaction/TxnAbort);
-- cl_in/cl_ex number the closer-delimited segments, counting the closer
-- itself as the end (cl_ex) or the start (cl_in) of its segment.
grouped AS (
    SELECT o.*,
           count(*) FILTER (WHERE is_opener OR is_idle_open)
               OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS bucket_group,
           count(*) FILTER (WHERE is_closer)
               OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS cl_in
    FROM opened o
),
-- owner_group is the bucket of the latest opener, for the delayed commit
seg AS (
    SELECT g.*,
           cl_in - (CASE WHEN is_closer THEN 1 ELSE 0 END) AS cl_ex,
           max(bucket_group) FILTER (WHERE is_opener)
               OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS owner_group
    FROM grouped g
),
seg2 AS (
    SELECT s.*,
           min(bucket_group) FILTER (WHERE is_opener) OVER (PARTITION BY cl_ex)
               AS seg_opener_group,
           min(seq) FILTER (WHERE is_opener) OVER (PARTITION BY cl_ex)
               AS seg_opener_seq,
           max(closer_kind) OVER (PARTITION BY cl_in) AS seg_start_kind,
           max(closer_kind) OVER (PARTITION BY cl_ex) AS seg_end_kind
    FROM seg s
),
-- One row per closer.  A TxnCommit ends a delayed commit when the segment
-- it ends has no opener and starts with an IdleInTransaction that ends a
-- segment with an opener (the previous closer's own segment).
closers AS (
    SELECT cl_in, cl_ex,
           (wait_event = 'TxnCommit' AND seg_opener_seq IS NULL
            AND coalesce(lag(wait_event = 'IdleInTransaction'
                             AND seg_opener_seq IS NOT NULL)
                             OVER (ORDER BY seq), false)) AS ends_delayed_commit
    FROM seg2
    WHERE is_closer
),
-- For a wait: is its segment a delayed commit (the closer ending it says
-- so), or the opener-free segment right after one (the closer starting it
-- says so)?
seg3 AS (
    SELECT s.*,
           coalesce(ce.ends_delayed_commit, false) AS in_delayed_commit,
           coalesce(cs.ends_delayed_commit AND s.seg_opener_seq IS NULL, false)
               AS after_delayed_commit
    FROM seg2 s
    LEFT JOIN closers ce ON NOT s.is_marker AND ce.cl_ex = s.cl_in
    LEFT JOIN closers cs ON NOT s.is_marker AND cs.cl_in = s.cl_in
),
assigned AS (
    SELECT s.*,
           CASE
               WHEN NOT is_marker AND wait_event_type <> 'Client'
                    AND cl_ex >= 1 AND seg_opener_seq > seq
                   THEN seg_opener_group
               WHEN NOT is_marker AND wait_event_type <> 'Client'
                    AND (in_delayed_commit OR after_delayed_commit)
                   THEN coalesce(owner_group, 0)
               WHEN NOT is_marker AND wait_event_type <> 'Client'
                    AND seg_start_kind IN ('Idle', 'IdleInTransaction')
                    AND seg_opener_seq IS NULL
                    AND seg_end_kind IN ('TxnAbort', 'TxnCommit')
                   THEN -1
               ELSE bucket_group
           END AS eff_group,
           coalesce(NOT is_marker AND wait_event_type <> 'Client'
                    AND cl_ex >= 1 AND seg_opener_seq > seq, false) AS is_pre
    FROM seg3 s
),
bucket_labels AS (
    SELECT bucket_group,
           seq AS statement_seq,
           query_id AS bucket_query_id,
           is_idle_open
    FROM assigned
    WHERE is_opener OR is_idle_open
)
SELECT
    CASE
        WHEN a.eff_group = -1 THEN '<no-statement>'
        WHEN a.eff_group = 0 THEN '<unattributed>'
        WHEN bl.is_idle_open THEN '<idle>'
        ELSE bl.statement_seq::text
    END AS bucket,
    CASE WHEN NOT bl.is_idle_open THEN bl.statement_seq END AS statement_seq,
    CASE WHEN NOT bl.is_idle_open THEN bl.bucket_query_id END AS query_id,
    CASE WHEN a.eff_group > 0 AND NOT bl.is_idle_open
         THEN CASE WHEN a.is_pre THEN 'pre' ELSE 'statement' END
    END AS phase,
    a.wait_event_type,
    a.wait_event,
    sum(CASE WHEN a.wait_event_type = 'Dropped' THEN a.query_id ELSE 1 END)::int8
        AS calls,
    sum(a.duration_us) AS total_time_us
FROM assigned a
LEFT JOIN bucket_labels bl ON bl.bucket_group = a.eff_group
WHERE NOT a.is_marker
GROUP BY a.eff_group, bl.statement_seq, bl.bucket_query_id, bl.is_idle_open,
         (a.is_pre), a.wait_event_type, a.wait_event
ORDER BY min(a.seq), a.wait_event_type, a.wait_event;
$$;

CREATE FUNCTION pg_wait_event_trace_by_statement(
    procnumber int4,
    OUT bucket text,
    OUT statement_seq int8,
    OUT query_id int8,
    OUT phase text,
    OUT wait_event_type text,
    OUT wait_event text,
    OUT calls int8,
    OUT total_time_us float8)
RETURNS SETOF record
LANGUAGE SQL
VOLATILE
PARALLEL RESTRICTED
AS $$
SELECT *
FROM @extschema@.pg_wait_event_trace_attribute(ARRAY(
    SELECT ROW(t.seq, t.wait_event_type, t.wait_event, t.duration_us,
               t.query_id, t.depth)::@extschema@.pg_wait_event_trace_record
    FROM @extschema@.pg_get_wait_event_trace(procnumber) t
    ORDER BY t.seq));
$$;
REVOKE EXECUTE ON FUNCTION pg_wait_event_trace_by_statement(int4) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_wait_event_trace_by_statement(int4) TO pg_read_all_stats;

-- Microbenchmark of the stats drain callback: nanoseconds per record for
-- synthetic batches of n records fed k times to the callback on a private
-- payload.  fixed_ns_per_record repeats one batch with a regular pattern (a
-- lower bound: the branch predictor learns it); random_ns_per_record cycles
-- 64 distinct batches of random events, tranches and log-uniform durations,
-- and is the figure the design gate is judged on.  At n = 1536 the 64 batches
-- are about 2.3 MiB and stream from L3, where a real drain finds its buffer in
-- L1/L2, so the figure is slightly pessimistic for loads.  Superuser only.
CREATE FUNCTION pg_wait_event_tracing_bench_drain(
    n int4,
    k int4 DEFAULT 200,
    OUT fixed_ns_per_record float8,
    OUT random_ns_per_record float8)
RETURNS record
AS 'MODULE_PATHNAME', 'pg_wait_event_tracing_bench_drain'
LANGUAGE C VOLATILE;
REVOKE EXECUTE ON FUNCTION pg_wait_event_tracing_bench_drain(int4, int4) FROM PUBLIC;

-- The same for the trace path: statistics accounting plus the ring write of
-- every record, on a private ring of ring_records records (a power of two,
-- 256 to 4194304; 4096, a cache-resident 128 KiB, by default).  The ring of a
-- tracing backend has trace_ring_size KB (4 MiB, 131072 records, by default)
-- and its writes stream to L3 or memory: pass that count for the real cost.
-- Superuser only.
CREATE FUNCTION pg_wait_event_tracing_bench_trace(
    n int4,
    k int4 DEFAULT 200,
    ring_records int4 DEFAULT 4096,
    OUT fixed_ns_per_record float8,
    OUT random_ns_per_record float8)
RETURNS record
AS 'MODULE_PATHNAME', 'pg_wait_event_tracing_bench_trace'
LANGUAGE C VOLATILE;
REVOKE EXECUTE ON FUNCTION pg_wait_event_tracing_bench_trace(int4, int4, int4) FROM PUBLIC;

-- Instance-wide cumulative wait totals.  Unlike pg_stat_wait_event_timing,
-- which has one row set per live capturing process and forgets a process
-- when it exits, resets or stops capturing, these totals sum a lifetime
-- ledger kept per ProcNumber that has ever captured, so they include
-- processes that have already exited.  They start from zero at every server
-- start (including a crash restart); the incarnation in the info view
-- changes when they do.
--
-- event_key is the full 32-bit wait event code (the class in the top byte).
-- Three reserved negative keys stand for waits without an event of their
-- own: -1 is the LWLock overflow row (tranches beyond
-- pg_wait_event_tracing.max_tranches in a ledger), -2 the flat overflow row
-- (events outside the flat table), -3 the waits core dropped because a
-- process's wait event buffer was full.  All three keep calls and time and
-- are always present.
--
-- A ledger is about 20 kB at the default max_tranches (192) and about 3 MB at
-- its maximum (65534), per ProcNumber that has ever captured, and stays
-- allocated in dynamic shared memory while the server runs.  Reading the
-- totals reads every ledger, its tranche dictionary up to the last tranche
-- in use included, so the cost grows with the number of ledgers and with
-- max_tranches; the info view reads only the fixed part of each ledger and
-- shows how many ledgers there are.
--
-- The totals count from the last pg_stat_reset_wait_event_totals() (a
-- scan-based cut: a reset never modifies a ledger, it publishes the sums it
-- read as a baseline that readers subtract) or from server start.  The
-- snapshot, diff and report functions give interval reports with per-wait
-- and per-transaction ratios; transactions are captured transaction
-- completions (commit and abort; prepare is counted apart).
CREATE FUNCTION pg_stat_get_wait_event_totals(
    OUT wait_event_type text,
    OUT wait_event text,
    OUT event_key bigint,
    OUT calls bigint,
    OUT total_time_ms double precision,
    OUT avg_time_us double precision)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_stat_get_wait_event_totals'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;
REVOKE EXECUTE ON FUNCTION pg_stat_get_wait_event_totals() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_stat_get_wait_event_totals() TO pg_read_all_stats;

CREATE VIEW pg_stat_wait_event_totals AS
    SELECT
        t.wait_event_type,
        t.wait_event,
        t.event_key,
        t.calls,
        t.total_time_ms,
        t.avg_time_us
    FROM pg_stat_get_wait_event_totals() t;
REVOKE ALL ON pg_stat_wait_event_totals FROM PUBLIC;
GRANT SELECT ON pg_stat_wait_event_totals TO pg_read_all_stats;

-- One row: the incarnation (random, new at every server start, a crash
-- restart included), the pairs of the reserved rows, the number of invalid
-- ledgers, the number of ProcNumbers (ledger_slots), the processes capturing
-- now (advisory), the reset generation and the wall-clock times of the last
-- reset's scan (stats_reset is its end), the top-level transactions that
-- ended in capturing processes (parallel workers excluded), and how many
-- ProcNumbers have a ledger.  Never raises an error for invalid accounting;
-- a column whose value does not fit a bigint, or came out below the reset
-- baseline, is NULL.
CREATE FUNCTION pg_stat_get_wait_event_totals_info(
    OUT incarnation text,
    OUT lwlock_overflow_calls bigint,
    OUT lwlock_overflow_time_ms double precision,
    OUT flat_overflow_calls bigint,
    OUT flat_overflow_time_ms double precision,
    OUT invalid_ledgers integer,
    OUT ledger_slots integer,
    OUT capturing_backends integer,
    OUT reset_generation bigint,
    OUT stats_reset timestamptz,
    OUT reset_scan_start timestamptz,
    OUT xact_commit bigint,
    OUT xact_abort bigint,
    OUT xact_prepare bigint,
    OUT dropped_waits bigint,
    OUT dropped_time_ms double precision,
    OUT ledgers integer)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_stat_get_wait_event_totals_info'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;
REVOKE EXECUTE ON FUNCTION pg_stat_get_wait_event_totals_info() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_stat_get_wait_event_totals_info() TO pg_read_all_stats;

CREATE VIEW pg_stat_wait_event_totals_info AS
    SELECT
        t.incarnation,
        t.lwlock_overflow_calls,
        t.lwlock_overflow_time_ms,
        t.flat_overflow_calls,
        t.flat_overflow_time_ms,
        t.invalid_ledgers,
        t.ledger_slots,
        t.capturing_backends,
        t.reset_generation,
        t.stats_reset,
        t.reset_scan_start,
        t.xact_commit,
        t.xact_abort,
        t.xact_prepare,
        t.dropped_waits,
        t.dropped_time_ms,
        t.ledgers
    FROM pg_stat_get_wait_event_totals_info() t;
REVOKE ALL ON pg_stat_wait_event_totals_info FROM PUBLIC;
GRANT SELECT ON pg_stat_wait_event_totals_info TO pg_read_all_stats;

-- Superuser only, like pg_stat_reset_wait_event_timing_all().  Does not touch
-- the per-process statistics, and the per-process resets never touch these.
CREATE FUNCTION pg_stat_reset_wait_event_totals()
RETURNS void
AS 'MODULE_PATHNAME', 'pg_stat_reset_wait_event_totals'
LANGUAGE C VOLATILE;
REVOKE EXECUTE ON FUNCTION pg_stat_reset_wait_event_totals() FROM PUBLIC;

-- The totals as one jsonb document with exact integers.  scan_start and
-- scan_end are wall-clock microseconds since 2000-01-01 00:00:00 UTC, taken
-- before and after the scan, for information only; scan_start_mono_ns and
-- scan_end_mono_ns are a monotonic clock, in nanoseconds, that orders two
-- snapshots and measures the time between them.
CREATE FUNCTION pg_wait_event_snapshot()
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_wait_event_snapshot'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;
REVOKE EXECUTE ON FUNCTION pg_wait_event_snapshot() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_wait_event_snapshot() TO pg_read_all_stats;

-- Validate two snapshots for pg_wait_event_diff() and return the interval
-- length and the transactions between them.  The interval length is the
-- difference of the scan midpoints on the monotonic clock, in seconds.  The
-- counters are checked for a decrease before the transactions are summed,
-- and the sum is computed in numeric and checked against the bigint range.
CREATE FUNCTION pg_wait_event_diff_check(a jsonb, b jsonb,
    OUT interval_s double precision, OUT xacts bigint)
LANGUAGE plpgsql
PARALLEL RESTRICTED
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s jsonb;
    lbl text;
    i int;
    bad int;
    dups int;
    xacts_num numeric;
    counter_keys text[] := ARRAY['schema_version', 'reset_generation',
        'scan_start_mono_ns', 'scan_end_mono_ns', 'ledgers',
        'xact_commit', 'xact_abort', 'xact_prepare'];
    wall_keys text[] := ARRAY['scan_start', 'scan_end'];
    pair_keys text[] := ARRAY['lwlock_overflow', 'flat_overflow', 'dropped'];
BEGIN
    FOR i IN 1..2 LOOP
        s := CASE i WHEN 1 THEN a ELSE b END;
        lbl := CASE i WHEN 1 THEN 'first' ELSE 'second' END;

        IF s IS NULL OR jsonb_typeof(s) <> 'object'
           OR NOT (s ?& (counter_keys || wall_keys || pair_keys
                         || ARRAY['incarnation', 'events']))
           OR jsonb_typeof(s->'incarnation') <> 'string'
           OR jsonb_typeof(s->'events') <> 'array'
           OR EXISTS (SELECT 1 FROM unnest(pair_keys) k
                      WHERE jsonb_typeof(s->k) <> 'object'
                         OR NOT ((s->k) ?& ARRAY['calls', 'total_ns'])) THEN
            RAISE EXCEPTION 'the % argument is not a wait event snapshot', lbl;
        END IF;

        IF s->'schema_version' <> '1'::jsonb THEN
            RAISE EXCEPTION 'the % snapshot has unsupported schema_version %',
                lbl, s->'schema_version';
        END IF;

        IF EXISTS (SELECT 1 FROM jsonb_array_elements(s->'events') el
                   WHERE jsonb_typeof(el) <> 'object'
                      OR NOT (el ?& ARRAY['event_key', 'type', 'name',
                                          'calls', 'total_ns'])
                      OR jsonb_typeof(el->'type') <> 'string'
                      OR jsonb_typeof(el->'name') <> 'string') THEN
            RAISE EXCEPTION 'the % snapshot has a malformed event', lbl;
        END IF;

        -- Every counter must be an integer in 0 .. 2^63 - 1.
        SELECT count(*) INTO bad FROM (
            SELECT value AS v FROM jsonb_each(s) WHERE key = ANY (counter_keys)
            UNION ALL SELECT e.value FROM unnest(pair_keys) k,
                 jsonb_each(s->k) e WHERE e.key IN ('calls', 'total_ns')
            UNION ALL SELECT e.value FROM jsonb_array_elements(s->'events') el,
                 jsonb_each(el) e WHERE e.key IN ('event_key', 'calls', 'total_ns')
        ) q
        WHERE jsonb_typeof(v) <> 'number'
           OR (v #>> '{}')::numeric <> trunc((v #>> '{}')::numeric)
           OR (v #>> '{}')::numeric NOT BETWEEN 0 AND 9223372036854775807;
        IF bad > 0 THEN
            RAISE EXCEPTION 'the % snapshot has % value(s) that are not integers in the bigint range',
                lbl, bad;
        END IF;

        -- The wall-clock times are informational, but must be bigints too.
        IF EXISTS (SELECT 1 FROM unnest(wall_keys) k
                   WHERE jsonb_typeof(s->k) <> 'number'
                      OR (s->>k)::numeric <> trunc((s->>k)::numeric)
                      OR (s->>k)::numeric NOT BETWEEN -9223372036854775808
                                                  AND 9223372036854775807) THEN
            RAISE EXCEPTION 'the % snapshot has a wall-clock time that is not a bigint', lbl;
        END IF;

        -- Event keys are full wait event codes: integers in 0 .. 2^32 - 1.
        IF EXISTS (SELECT 1 FROM jsonb_array_elements(s->'events') el
                   WHERE (el->>'event_key')::numeric NOT BETWEEN 0 AND 4294967295) THEN
            RAISE EXCEPTION 'the % snapshot has an event key outside the 32-bit range', lbl;
        END IF;

        SELECT count(*) INTO dups FROM (
            SELECT el->'event_key' FROM jsonb_array_elements(s->'events') el
            GROUP BY 1 HAVING count(*) > 1) d;
        IF dups > 0 THEN
            RAISE EXCEPTION 'the % snapshot has duplicate event keys', lbl;
        END IF;

        IF (s->>'scan_end_mono_ns')::numeric < (s->>'scan_start_mono_ns')::numeric THEN
            RAISE EXCEPTION 'the % snapshot ends before it starts', lbl;
        END IF;
    END LOOP;

    IF a->>'incarnation' <> b->>'incarnation' THEN
        RAISE EXCEPTION 'the snapshots are from different server incarnations (% and %)',
            a->>'incarnation', b->>'incarnation';
    END IF;
    IF a->'reset_generation' <> b->'reset_generation' THEN
        RAISE EXCEPTION 'the totals were reset between the snapshots (reset_generation % and %)',
            a->'reset_generation', b->'reset_generation';
    END IF;
    IF (b->>'scan_start_mono_ns')::numeric < (a->>'scan_end_mono_ns')::numeric THEN
        RAISE EXCEPTION 'the snapshots overlap or are in the wrong order (the second scan started before the first one ended)';
    END IF;

    -- Decreasing counters first: only then are the differences non-negative.
    IF (b->>'xact_commit')::numeric < (a->>'xact_commit')::numeric
       OR (b->>'xact_abort')::numeric < (a->>'xact_abort')::numeric
       OR (b->>'xact_prepare')::numeric < (a->>'xact_prepare')::numeric THEN
        RAISE EXCEPTION 'a transaction counter decreased between the snapshots';
    END IF;
    xacts_num := ((b->>'xact_commit')::numeric - (a->>'xact_commit')::numeric)
               + ((b->>'xact_abort')::numeric - (a->>'xact_abort')::numeric);
    IF xacts_num > 9223372036854775807 THEN
        RAISE EXCEPTION 'the number of transactions between the snapshots (%) exceeds the bigint range',
            xacts_num;
    END IF;
    xacts := xacts_num;
    interval_s := (((b->>'scan_start_mono_ns')::numeric + (b->>'scan_end_mono_ns')::numeric)
                 - ((a->>'scan_start_mono_ns')::numeric + (a->>'scan_end_mono_ns')::numeric))
                  / 2 / 1000000000;
END;
$$;
REVOKE EXECUTE ON FUNCTION pg_wait_event_diff_check(jsonb, jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_wait_event_diff_check(jsonb, jsonb) TO pg_read_all_stats;

-- What happened between two snapshots, per event.
--   waits           completed waits in the interval
--   wait_time_ms    their total time
--   ms_per_wait     wait_time_ms / waits
--   waits_per_xact  waits / xacts
--   ms_per_xact     wait_time_ms / xacts
--   xacts           captured transaction completions, commit + abort
--                   (prepare is not counted), over all processes
-- Ratios are NULL when their denominator is zero.  Rows with no change are
-- omitted.  The three reserved rows (keys -1, -2 and -3) are included.
-- Unless include_idle, the wait event type Activity and the Client event
-- ClientRead are left out; the transaction denominator is never filtered.
-- An event missing from the first snapshot counts from zero; one missing
-- from the second, or any counter that decreased, is an error.
CREATE FUNCTION pg_wait_event_diff(a jsonb, b jsonb, include_idle boolean DEFAULT false)
RETURNS TABLE (
    event_key bigint,
    wait_event_type text,
    wait_event text,
    waits bigint,
    wait_time_ms double precision,
    ms_per_wait double precision,
    waits_per_xact double precision,
    ms_per_xact double precision,
    interval_s double precision,
    xacts bigint)
LANGUAGE plpgsql
PARALLEL RESTRICTED
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    chk record;
    r record;
BEGIN
    SELECT * INTO chk FROM @extschema@.pg_wait_event_diff_check(a, b);

    FOR r IN
        WITH ea AS (
            SELECT (el->>'event_key')::bigint AS k, el->>'type' AS t, el->>'name' AS n,
                   (el->>'calls')::numeric AS c, (el->>'total_ns')::numeric AS ns
            FROM jsonb_array_elements(a->'events') el
            UNION ALL SELECT -1, 'LWLock', '(overflow)',
                   (a->'lwlock_overflow'->>'calls')::numeric,
                   (a->'lwlock_overflow'->>'total_ns')::numeric
            UNION ALL SELECT -2, '(overflow)', '(overflow)',
                   (a->'flat_overflow'->>'calls')::numeric,
                   (a->'flat_overflow'->>'total_ns')::numeric
            UNION ALL SELECT -3, '(dropped)', '(dropped)',
                   (a->'dropped'->>'calls')::numeric,
                   (a->'dropped'->>'total_ns')::numeric
        ), eb AS (
            SELECT (el->>'event_key')::bigint AS k, el->>'type' AS t, el->>'name' AS n,
                   (el->>'calls')::numeric AS c, (el->>'total_ns')::numeric AS ns
            FROM jsonb_array_elements(b->'events') el
            UNION ALL SELECT -1, 'LWLock', '(overflow)',
                   (b->'lwlock_overflow'->>'calls')::numeric,
                   (b->'lwlock_overflow'->>'total_ns')::numeric
            UNION ALL SELECT -2, '(overflow)', '(overflow)',
                   (b->'flat_overflow'->>'calls')::numeric,
                   (b->'flat_overflow'->>'total_ns')::numeric
            UNION ALL SELECT -3, '(dropped)', '(dropped)',
                   (b->'dropped'->>'calls')::numeric,
                   (b->'dropped'->>'total_ns')::numeric
        )
        SELECT eb.k, eb.t, eb.n, eb.c - coalesce(ea.c, 0) AS dc,
               eb.ns - coalesce(ea.ns, 0) AS dns, NULL::bigint AS missing
        FROM eb LEFT JOIN ea USING (k)
        UNION ALL
        SELECT ea.k, ea.t, ea.n, 0, 0, ea.k
        FROM ea WHERE ea.k NOT IN (SELECT k FROM eb)
        ORDER BY 1
    LOOP
        IF r.missing IS NOT NULL THEN
            RAISE EXCEPTION 'event % of the first snapshot is missing from the second', r.missing;
        END IF;
        IF r.dc < 0 OR r.dns < 0 THEN
            RAISE EXCEPTION 'the counters of event % decreased between the snapshots', r.k;
        END IF;
        CONTINUE WHEN r.dc = 0 AND r.dns = 0;
        CONTINUE WHEN include_idle IS NOT TRUE
                      AND (r.t = 'Activity' OR (r.t = 'Client' AND r.n = 'ClientRead'));

        event_key := r.k;
        wait_event_type := r.t;
        wait_event := r.n;
        waits := r.dc;
        wait_time_ms := (r.dns / 1000000)::double precision;
        ms_per_wait := CASE WHEN r.dc > 0
                            THEN (r.dns / 1000000 / r.dc)::double precision END;
        waits_per_xact := CASE WHEN chk.xacts > 0
                               THEN (r.dc / chk.xacts)::double precision END;
        ms_per_xact := CASE WHEN chk.xacts > 0
                            THEN (r.dns / 1000000 / chk.xacts)::double precision END;
        interval_s := chk.interval_s;
        xacts := chk.xacts;
        RETURN NEXT;
    END LOOP;
END;
$$;
REVOKE EXECUTE ON FUNCTION pg_wait_event_diff(jsonb, jsonb, boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_wait_event_diff(jsonb, jsonb, boolean) TO pg_read_all_stats;

-- Snapshot, sleep, snapshot, diff.  (The plpgsql functions here use a fixed
-- search_path and reach the extension's own functions through @extschema@,
-- which is why the extension is not relocatable.)  Raises a NOTICE with the
-- interval, the transactions and the transactions per second; that is the
-- only place a result without rows shows them.  Run it from a session with
-- capture off, or its own sleep is counted.
CREATE FUNCTION pg_wait_event_report(seconds integer DEFAULT 10, include_idle boolean DEFAULT false)
RETURNS TABLE (
    event_key bigint,
    wait_event_type text,
    wait_event text,
    waits bigint,
    wait_time_ms double precision,
    ms_per_wait double precision,
    waits_per_xact double precision,
    ms_per_xact double precision,
    interval_s double precision,
    xacts bigint)
LANGUAGE plpgsql
STRICT
PARALLEL RESTRICTED
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    s1 jsonb;
    s2 jsonb;
    chk record;
BEGIN
    IF seconds < 1 THEN
        RAISE EXCEPTION 'seconds must be at least 1';
    END IF;
    s1 := @extschema@.pg_wait_event_snapshot();
    PERFORM pg_catalog.pg_sleep(seconds);
    s2 := @extschema@.pg_wait_event_snapshot();
    SELECT * INTO chk FROM @extschema@.pg_wait_event_diff_check(s1, s2);
    RAISE NOTICE 'interval % s, % transactions, % transactions per second',
        round(chk.interval_s::numeric, 3), chk.xacts,
        CASE WHEN chk.interval_s > 0
             THEN round((chk.xacts / chk.interval_s)::numeric, 2) END;
    RETURN QUERY SELECT * FROM @extschema@.pg_wait_event_diff(s1, s2, include_idle);
END;
$$;
REVOKE EXECUTE ON FUNCTION pg_wait_event_report(integer, boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_wait_event_report(integer, boolean) TO pg_read_all_stats;
