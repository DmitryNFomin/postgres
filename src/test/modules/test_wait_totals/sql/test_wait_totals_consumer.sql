--
-- The waits emitted by test_wait_totals go through the plain
-- pgstat_report_wait_start()/pgstat_report_wait_end() pair, so a consumer of
-- the local wait event buffer must receive them.  Check it with the consumer
-- of test_wait_timing, in the same session.
--
-- test_wait_timing's consumer keeps only its own four custom events, so the
-- waits are emitted under one of those codes with test_wait_totals_emit_event();
-- waits of the dedicated TestWaitTotals event must not show up there.
--
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS test_wait_totals;
RESET client_min_messages;
CREATE EXTENSION test_wait_timing;

SET debug_parallel_query = off;

-- a huge time trigger keeps the drains below under the test's control
SELECT wt_set_interval_ns(1000000000000000);

CREATE FUNCTION dump_seen(c int DEFAULT 1) RETURNS text LANGUAGE sql AS
$$ SELECT format('c%s: callbacks=%s records=%s', c, callbacks, records)
   FROM wt_seen(c) $$;

-- timing disabled: nothing is delivered
SELECT wt_reset_seen();
SELECT test_wait_totals_emit_event(wt_code(1), 3);
SELECT dump_seen();

-- enabled: exactly the three emitted waits arrive, with positive durations
SELECT wt_enable(2048);
SELECT wt_reset_seen();
SELECT test_wait_totals_emit_event(wt_code(1), 3);
SELECT wt_drain();
SELECT dump_seen();
SELECT count(*) AS records, bool_and(event = 1) AS all_event_1,
       bool_and(duration_ok) AS durations_ok, bool_and(end_ns_ordered) AS ordered
  FROM wt_seen_records(1);

-- the dedicated TestWaitTotals event is not one of the observed events
SELECT wt_reset_seen();
SELECT test_wait_totals_emit(5);
SELECT test_wait_totals_emit_lwlock(test_wait_totals_new_tranches(2, 'consumer'), 2);
SELECT wt_drain();
SELECT dump_seen();

-- a second batch is delivered separately
SELECT test_wait_totals_emit_event(wt_code(2), 2);
SELECT wt_drain();
SELECT dump_seen();

SELECT wt_disable();
