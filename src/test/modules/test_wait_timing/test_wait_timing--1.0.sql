/* src/test/modules/test_wait_timing/test_wait_timing--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION test_wait_timing" to load this file. \quit

-- Register the test consumer and enable timing with the given capacity.
CREATE FUNCTION wt_enable(capacity int) RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;

-- Disable timing and unregister the test consumer.
CREATE FUNCTION wt_disable() RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;

-- Run the slow paths for one wait of the given event, context and duration.
CREATE FUNCTION wt_record(event_info int8, ctx int8, duration_us int) RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;

-- Record n such waits; returns whether a drain was requested as a result.
CREATE FUNCTION wt_record_n(event_info int8, ctx int8, n int, duration_us int)
  RETURNS bool AS 'MODULE_PATHNAME' LANGUAGE C STRICT;

-- Split form of the above, for testing an aborted wait.
CREATE FUNCTION wt_begin(event_info int8, ctx int8) RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
CREATE FUNCTION wt_end() RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
CREATE FUNCTION wt_end_abort() RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;

CREATE FUNCTION wt_set_context(ctx int8) RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
CREATE FUNCTION wt_set_interval_ns(ns int8) RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
CREATE FUNCTION wt_set_throw(throw bool) RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;

-- Drain explicitly / via CHECK_FOR_INTERRUPTS().
CREATE FUNCTION wt_drain() RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
CREATE FUNCTION wt_check_interrupts() RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;

-- Forget what the consumer has seen so far.
CREATE FUNCTION wt_reset_seen() RETURNS void
  AS 'MODULE_PATHNAME' LANGUAGE C STRICT;

-- What the consumer has been handed since wt_reset_seen().
CREATE FUNCTION wt_seen(OUT callbacks int, OUT records int,
                        OUT dropped_count int8, OUT dropped_ns_positive bool)
  RETURNS record AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
CREATE FUNCTION wt_seen_records(OUT wait_event_info int8, OUT context int8,
                                OUT duration_ok bool, OUT end_ns_ordered bool)
  RETURNS SETOF record AS 'MODULE_PATHNAME' LANGUAGE C STRICT;

-- State of the core buffer.
CREATE FUNCTION wt_buffer(OUT allocated bool, OUT buffered int, OUT draining bool,
                          OUT drain_pending bool, OUT in_flight bool)
  RETURNS record AS 'MODULE_PATHNAME' LANGUAGE C STRICT;
