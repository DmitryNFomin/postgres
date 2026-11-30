--
-- PG_WAIT_EVENT_TRACING
--
-- Exercises the statistics level: the capture GUC, the stats surface
-- (pg_stat_get_wait_event_timing(), the pg_stat_wait_event_timing and
-- histogram-buckets views, overflow counters), the process view, reset
-- (self and authorization), and the per-class capacity table.
--
-- The module accounts waits when core hands it a batch, at a safe point.  A
-- session's own readers deliver everything buffered first, so a session
-- always sees its own latest waits.
--
CREATE EXTENSION pg_wait_event_tracing;

-- Statistics are per backend: a parallel worker records its waits under
-- its own pid.  CI forces parallel query on some platforms
-- (debug_parallel_query = regress), which would move pg_sleep() below into
-- a worker, so keep this session's statements in this session.
SET debug_parallel_query = off;

-- Default is off.
SHOW pg_wait_event_tracing.capture;
SHOW pg_wait_event_tracing.drain_at_idle;

-- With capture off the module has registered nothing in this session: no
-- consumer, no timing buffer, no statement hook.
SELECT level, registered, timing_enabled, hooks, pending
FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid();
SELECT pg_wait_event_tracing_hooks_installed();

-- The taxonomy view is pure SQL.
SELECT count(*) AS buckets FROM pg_wait_event_timing_histogram_buckets;
SELECT bucket_idx, lower_ns, upper_ns, label
FROM pg_wait_event_timing_histogram_buckets
WHERE bucket_idx IN (0, 1, 31)
ORDER BY bucket_idx;

-- Enable stats capture and generate a deterministic wait: pg_sleep emits a
-- Timeout / PgSleep wait.
SET pg_wait_event_tracing.capture = stats;

SELECT level, registered, timing_enabled, hooks, pending, reconcile_failed
FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid();

SELECT pg_sleep(0.1);

-- PgSleep must now be recorded for this backend, with the per-event
-- invariants holding.  We print only booleans so the output is stable.
SELECT calls >= 1 AS calls_ok,
       calls = (SELECT sum(h) FROM unnest(histogram) AS h) AS hist_sum_eq_calls,
       total_time_ms > 0 AS total_positive,
       max_time_us > 0 AS max_positive,
       array_length(histogram, 1)
         = (SELECT count(*)::int FROM pg_wait_event_timing_histogram_buckets)
         AS histogram_len_ok
FROM pg_stat_get_wait_event_timing(pg_backend_pid())
WHERE wait_event = 'PgSleep';

-- The view surfaces the same row, with backend_type attached.
SELECT backend_type, wait_event_type, wait_event
FROM pg_stat_wait_event_timing
WHERE pid = pg_backend_pid() AND wait_event = 'PgSleep';

-- The process view counts what the consumer accounted.
SELECT drains > 0 AS drained, records > 0 AS has_records, dropped
FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid();

-- A non-NULL pid that does not exist yields no rows (silent, not an
-- error).
SELECT count(*) AS rows_for_bogus_pid
FROM pg_stat_get_wait_event_timing(-1);

-- Overflow/reset counters for this backend.  A plain test backend uses few
-- LWLock tranches and no out-of-range classes, so the overflow counters are
-- zero, no wait was dropped by a full buffer, and a fresh backend has not
-- been reset.
SELECT lwlock_overflow_count, flat_overflow_count, reset_count,
       dropped_waits, dropped_ns
FROM pg_stat_wait_event_timing_overflow
WHERE pid = pg_backend_pid();

-- Resetting our own backend is synchronous: the PgSleep row is cleared and
-- reset_count advances.
SELECT pg_stat_reset_wait_event_timing(NULL);
SELECT count(*) AS pgsleep_rows_after_reset
FROM pg_stat_wait_event_timing
WHERE pid = pg_backend_pid() AND wait_event = 'PgSleep';
SELECT reset_count
FROM pg_stat_wait_event_timing_overflow
WHERE pid = pg_backend_pid();

-- A wait completed earlier in the same statement stream is visible to a
-- query of the same session at once, with nothing else needed.
SELECT pg_stat_reset_wait_event_timing();
SELECT pg_sleep(0.02);
SELECT calls >= 1 AS pgsleep_visible_immediately_in_same_session
FROM pg_stat_get_wait_event_timing(pg_backend_pid())
WHERE wait_event = 'PgSleep';

-- A reset requested for every backend is applied by the owner at its next
-- drain (here, the next reader call); reset_count advances by exactly one.
SELECT reset_count AS reset_count_before
FROM pg_stat_wait_event_timing_overflow
WHERE pid = pg_backend_pid() \gset
SELECT pg_stat_reset_wait_event_timing_all();
SELECT reset_count - :reset_count_before AS reset_count_advanced_by_exactly_one
FROM pg_stat_wait_event_timing_overflow
WHERE pid = pg_backend_pid();

-- Switching capture off right after a wait, in the same statement stream,
-- releases the payload without error; the next capture cycle starts clean.
SET pg_wait_event_tracing.capture = stats;
SELECT pg_sleep(0.02); SET pg_wait_event_tracing.capture = off;
SELECT count(*) AS rows_after_wait_then_immediate_disable
FROM pg_stat_wait_event_timing
WHERE pid = pg_backend_pid();
SET pg_wait_event_tracing.capture = stats;
SELECT count(*) AS rows_are_clean_on_next_cycle
FROM pg_stat_wait_event_timing
WHERE pid = pg_backend_pid() AND wait_event = 'PgSleep';

-- trace is accepted and shown as such; it behaves as stats for now.
SET pg_wait_event_tracing.capture = trace;
SELECT level, registered, timing_enabled
FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid();
SELECT pg_sleep(0.01);
SELECT calls >= 1 AS recorded_at_trace
FROM pg_stat_get_wait_event_timing(pg_backend_pid())
WHERE wait_event = 'PgSleep';

-- The pid argument defaults to NULL, so a no-argument call resets the
-- caller's own backend.
SELECT pg_stat_reset_wait_event_timing();

-- Resetting an unknown pid is a WARNING, not an ERROR, matching
-- pg_signal_backend()'s own wording; the reset itself is a no-op.
SELECT pg_stat_reset_wait_event_timing(2147483647);

-- Disabling capture releases the payload: even though the pid is unchanged,
-- every row for it disappears, because the reader checks ownership, not
-- just "is there a payload here".  Everything is switched off again.
RESET pg_wait_event_tracing.capture;
SELECT pg_sleep(0.05);
SELECT count(*) AS rows_after_disable
FROM pg_stat_wait_event_timing
WHERE pid = pg_backend_pid();
SELECT level, registered, timing_enabled, hooks, pending
FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid();
SELECT pg_wait_event_tracing_hooks_installed();

--
-- Reset authorization.  The pg_signal_backend-member-vs-ordinary-target and
-- non-superuser-vs-superuser-target cases need a second, real backend with a
-- different owning role; those live in the TAP test t/003_reset_acl.pl.
-- What is single-session-testable is _all()'s superuser requirement, which
-- holds even for a role granted EXECUTE directly, not just relying on the
-- extension script's default REVOKE EXECUTE FROM PUBLIC.
--
CREATE ROLE regress_pwet_signaler;
GRANT EXECUTE ON FUNCTION pg_stat_reset_wait_event_timing_all()
    TO regress_pwet_signaler;
SET ROLE regress_pwet_signaler;
SELECT pg_stat_reset_wait_event_timing_all();
RESET ROLE;
REVOKE EXECUTE ON FUNCTION pg_stat_reset_wait_event_timing_all()
    FROM regress_pwet_signaler;
DROP ROLE regress_pwet_signaler;

-- The benchmark is superuser-only.
CREATE ROLE regress_pwet_nobody;
SET ROLE regress_pwet_nobody;
SELECT pg_wait_event_tracing_bench_drain(16, 1);
RESET ROLE;
DROP ROLE regress_pwet_nobody;
SELECT fixed_ns_per_record > 0 AND random_ns_per_record > 0 AS bench_runs
  FROM pg_wait_event_tracing_bench_drain(1536, 2);

--
-- Per-class capacity.  Every class pg_wait_events knows about must have a
-- capacity row large enough for all of its events: the table is sized from
-- the running binary.
--
SELECT count(*) AS classes_missing_capacity
FROM (SELECT DISTINCT type FROM pg_wait_events) t
WHERE NOT EXISTS (
    SELECT 1 FROM pg_wait_event_tracing_capacity() c WHERE c.type = t.type);

SELECT bool_and(cap.capacity >= cnt.n) AS capacity_ok
FROM (SELECT type, count(*) AS n FROM pg_wait_events GROUP BY type) cnt
JOIN pg_wait_event_tracing_capacity() cap USING (type);

RESET pg_wait_event_tracing.capture;
