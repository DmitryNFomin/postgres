--
-- PG_WAIT_EVENT_TRACING_TOTALS
--
-- Extension version 1.1: the instance-wide totals views.  Installation and
-- upgrade, the shape of the views, the reserved keys and the privileges.
-- Counting itself is exercised by the TAP tests (017, 020, 021, 022), where
-- a dedicated wait event makes exact assertions possible; here only things
-- that hold whatever other tests did to this server are asserted.
--

-- Version handling: 1.0 has no totals objects, the update adds them, and a
-- fresh install of the default version has the same objects.
DROP EXTENSION IF EXISTS pg_wait_event_tracing;
CREATE EXTENSION pg_wait_event_tracing VERSION '1.0';
SELECT extversion FROM pg_extension WHERE extname = 'pg_wait_event_tracing';
SELECT count(*) AS totals_objects_in_1_0
FROM pg_proc WHERE proname LIKE 'pg_stat_get_wait_event_totals%';

ALTER EXTENSION pg_wait_event_tracing UPDATE TO '1.1';
SELECT extversion FROM pg_extension WHERE extname = 'pg_wait_event_tracing';
SELECT count(*) AS totals_objects_after_update
FROM pg_proc WHERE proname LIKE 'pg_stat_get_wait_event_totals%';

DROP EXTENSION pg_wait_event_tracing;
CREATE EXTENSION pg_wait_event_tracing;
SELECT extversion FROM pg_extension WHERE extname = 'pg_wait_event_tracing';
SELECT count(*) AS totals_objects_fresh
FROM pg_proc WHERE proname LIKE 'pg_stat_get_wait_event_totals%';

-- Keep this session's statements in this session (CI may force parallel
-- query), so that its own waits are counted when it reads.
SET debug_parallel_query = off;

-- Columns of the two views.
SELECT attname, format_type(atttypid, atttypmod) AS type
FROM pg_attribute
WHERE attrelid = 'pg_stat_wait_event_totals'::regclass AND attnum > 0
ORDER BY attnum;

SELECT attname, format_type(atttypid, atttypmod) AS type
FROM pg_attribute
WHERE attrelid = 'pg_stat_wait_event_totals_info'::regclass AND attnum > 0
ORDER BY attnum;

-- Capture something in this session, so that at least one ledger exists.
SET pg_wait_event_tracing.capture = stats;
SELECT pg_sleep(0.01);

-- One info row; this session has a ledger and captures.
SELECT count(*) AS info_rows FROM pg_stat_wait_event_totals_info;
SELECT invalid_ledgers,
       ledger_slots > 0 AS has_slots,
       ledgers BETWEEN 1 AND ledger_slots AS has_ledgers,
       capturing_backends >= 1 AS has_capturing,
       lwlock_overflow_calls >= 0 AND flat_overflow_calls >= 0
         AND dropped_waits >= 0 AS pairs_ok,
       xact_commit >= 0 AND xact_abort >= 0 AND xact_prepare >= 0 AS xacts_ok
FROM pg_stat_wait_event_totals_info;

-- This session's own sleep is in the totals without any delay: a reader
-- delivers its own buffered waits first.
SELECT calls >= 1 AS own_sleep_counted
FROM pg_stat_wait_event_totals
WHERE wait_event_type = 'Timeout' AND wait_event = 'PgSleep';

-- The three reserved rows exist with their keys, and no other row has a
-- negative key; every other key is a full wait event code, which carries
-- the wait event class in its top byte.
SELECT event_key, wait_event_type, wait_event, calls >= 0 AS calls_ok
FROM pg_stat_wait_event_totals
WHERE event_key < 0
ORDER BY event_key;

SELECT count(*) AS bad_keys
FROM pg_stat_wait_event_totals
WHERE event_key >= 0 AND (event_key >= 4294967296 OR event_key < 16777216);

SELECT count(*) AS duplicate_keys
FROM (SELECT event_key FROM pg_stat_wait_event_totals
      GROUP BY event_key HAVING count(*) > 1) d;

-- The reserved rows carry the same numbers as the info view.
SELECT t.calls = i.lwlock_overflow_calls AS lwlock_overflow_same
FROM pg_stat_wait_event_totals t, pg_stat_wait_event_totals_info i
WHERE t.event_key = -1;
SELECT t.calls = i.flat_overflow_calls AS flat_overflow_same
FROM pg_stat_wait_event_totals t, pg_stat_wait_event_totals_info i
WHERE t.event_key = -2;
SELECT t.calls = i.dropped_waits AS dropped_same
FROM pg_stat_wait_event_totals t, pg_stat_wait_event_totals_info i
WHERE t.event_key = -3;

-- Counters are never negative, and the average is NULL exactly when there
-- are no calls; only the reserved rows can have no calls.
SELECT count(*) AS bad_rows
FROM pg_stat_wait_event_totals
WHERE calls < 0 OR total_time_ms < 0 OR (calls = 0) <> (avg_time_us IS NULL)
   OR (calls = 0 AND event_key >= 0);

-- Every event row has a name and a type.
SELECT count(*) AS unnamed_rows
FROM pg_stat_wait_event_totals
WHERE wait_event IS NULL OR wait_event_type IS NULL;

SET pg_wait_event_tracing.capture = off;

-- Privileges: not readable by PUBLIC, neither the views nor the functions
-- behind them; readable with pg_read_all_stats.
CREATE ROLE regress_pwet_plain;
CREATE ROLE regress_pwet_stats IN ROLE pg_read_all_stats;

SELECT has_function_privilege('regress_pwet_plain',
                              'pg_stat_get_wait_event_totals()', 'EXECUTE') AS plain_totals_fn,
       has_function_privilege('regress_pwet_plain',
                              'pg_stat_get_wait_event_totals_info()', 'EXECUTE') AS plain_info_fn,
       has_function_privilege('regress_pwet_stats',
                              'pg_stat_get_wait_event_totals()', 'EXECUTE') AS stats_totals_fn,
       has_function_privilege('regress_pwet_stats',
                              'pg_stat_get_wait_event_totals_info()', 'EXECUTE') AS stats_info_fn;

SET ROLE regress_pwet_plain;
SELECT count(*) FROM pg_stat_wait_event_totals;
SELECT count(*) FROM pg_stat_wait_event_totals_info;
SELECT count(*) FROM pg_stat_get_wait_event_totals();
SELECT count(*) FROM pg_stat_get_wait_event_totals_info();
RESET ROLE;

SET ROLE regress_pwet_stats;
SELECT count(*) > 3 AS totals_visible FROM pg_stat_wait_event_totals;
SELECT count(*) AS info_visible FROM pg_stat_wait_event_totals_info;
RESET ROLE;

DROP ROLE regress_pwet_plain;
DROP ROLE regress_pwet_stats;
