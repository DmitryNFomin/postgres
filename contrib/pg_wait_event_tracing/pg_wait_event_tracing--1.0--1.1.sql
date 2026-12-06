/* contrib/pg_wait_event_tracing/pg_wait_event_tracing--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_wait_event_tracing UPDATE TO '1.1'" to load this file. \quit

-- Instance-wide cumulative wait totals.  Unlike pg_stat_wait_event_timing,
-- which has one row set per live capturing process and forgets a process
-- when it exits, resets or stops capturing, these totals sum a lifetime
-- ledger kept per ProcNumber that has ever captured, so they include
-- processes that have already exited.  They start from zero at every server
-- start (including a crash restart).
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
-- NOTE: version 1.1 is not final.  The remaining objects of this version
-- (reset, snapshot, diff and report) are added to this same script before it
-- is released.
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

-- One row: the pairs of the three reserved rows, the number
-- of invalid ledgers, the number of ProcNumbers (ledger_slots) and how many
-- of them have a ledger, the processes capturing now (advisory), and the
-- top-level transactions that ended in capturing processes (parallel workers
-- excluded).  Never raises an error for invalid accounting; a column whose
-- sum does not fit a bigint is NULL.
CREATE FUNCTION pg_stat_get_wait_event_totals_info(
    OUT lwlock_overflow_calls bigint,
    OUT lwlock_overflow_time_ms double precision,
    OUT flat_overflow_calls bigint,
    OUT flat_overflow_time_ms double precision,
    OUT dropped_waits bigint,
    OUT dropped_time_ms double precision,
    OUT invalid_ledgers bigint,
    OUT ledger_slots integer,
    OUT ledgers integer,
    OUT capturing_backends integer,
    OUT xact_commit bigint,
    OUT xact_abort bigint,
    OUT xact_prepare bigint)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_stat_get_wait_event_totals_info'
LANGUAGE C VOLATILE PARALLEL RESTRICTED;
REVOKE EXECUTE ON FUNCTION pg_stat_get_wait_event_totals_info() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_stat_get_wait_event_totals_info() TO pg_read_all_stats;

CREATE VIEW pg_stat_wait_event_totals_info AS
    SELECT
        t.lwlock_overflow_calls,
        t.lwlock_overflow_time_ms,
        t.flat_overflow_calls,
        t.flat_overflow_time_ms,
        t.dropped_waits,
        t.dropped_time_ms,
        t.invalid_ledgers,
        t.ledger_slots,
        t.ledgers,
        t.capturing_backends,
        t.xact_commit,
        t.xact_abort,
        t.xact_prepare
    FROM pg_stat_get_wait_event_totals_info() t;
REVOKE ALL ON pg_stat_wait_event_totals_info FROM PUBLIC;
GRANT SELECT ON pg_stat_wait_event_totals_info TO pg_read_all_stats;
