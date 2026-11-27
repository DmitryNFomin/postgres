CREATE EXTENSION test_wait_timing;

-- Every real wait site is timed, so a backend that is enabled records its own
-- waits too (for instance waiting for the next client command).  Each
-- scenario below therefore runs inside one function call, where no client
-- wait can intervene, and starts from a freshly enabled buffer.

CREATE FUNCTION dump_buffer() RETURNS text LANGUAGE sql AS
$$ SELECT format('allocated=%s buffered=%s draining=%s drain_pending=%s in_flight=%s',
                 allocated, buffered, draining, drain_pending, in_flight)
   FROM wt_buffer() $$;

CREATE FUNCTION dump_seen() RETURNS text LANGUAGE sql AS
$$ SELECT format('callbacks=%s records=%s dropped_count=%s dropped_ns_positive=%s',
                 callbacks, records, dropped_count, dropped_ns_positive)
   FROM wt_seen() $$;

CREATE FUNCTION dump_records() RETURNS text LANGUAGE sql AS
$$ SELECT coalesce(string_agg(format('%s/%s/%s/%s', wait_event_info, context,
                                     duration_ok, end_ns_ordered), ' '), '(none)')
   FROM wt_seen_records() $$;

-- A huge time trigger keeps the drains below under the test's control.
SELECT wt_set_interval_ns(1000000000000000);

-- Disabled by default: no buffer, and timed waits leave no trace.
CREATE FUNCTION scen_disabled() RETURNS SETOF text LANGUAGE plpgsql AS $$
BEGIN
  RETURN NEXT dump_buffer();
  PERFORM wt_record(1, 0, 100);
  RETURN NEXT dump_seen();
END $$;
SELECT * FROM scen_disabled();

-- Enable, record N completed waits, drain: exactly N records arrive, each
-- with the context in force when its wait started.  A context changed after
-- the wait began must not affect its record.
CREATE FUNCTION scen_basic() RETURNS SETOF text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM wt_enable(64);
  RETURN NEXT dump_buffer();
  PERFORM wt_reset_seen();
  PERFORM wt_record(16777217, 111, 1000);	-- 0x01000001
  PERFORM wt_record(16777218, 222, 1000);
  PERFORM wt_record(16777219, 333, 1000);
  PERFORM wt_begin(16777220, 444);
  RETURN NEXT 'one in flight, three buffered: ' || dump_buffer();
  PERFORM wt_set_context(555);
  PERFORM wt_end();
  RETURN NEXT 'four buffered, nothing in flight: ' || dump_buffer();
  PERFORM wt_drain();
  RETURN NEXT dump_seen();
  RETURN NEXT dump_records();
  RETURN NEXT dump_buffer();

  -- Draining an empty buffer calls no consumer.
  PERFORM wt_reset_seen();
  PERFORM wt_drain();
  RETURN NEXT dump_seen();

  -- An aborted wait leaves no record, and its in-flight state is forgotten.
  PERFORM wt_begin(16777221, 666);
  PERFORM wt_end_abort();
  RETURN NEXT dump_buffer();
  PERFORM wt_end();						-- no matching start: ignored
  PERFORM wt_drain();
  RETURN NEXT dump_seen();
  PERFORM wt_disable();
END $$;
SELECT * FROM scen_basic();

-- Overflow: records beyond capacity are counted, and their time is kept.
CREATE FUNCTION scen_overflow() RETURNS SETOF text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM wt_enable(16);
  PERFORM wt_reset_seen();
  RETURN NEXT 'drain_requested=' || wt_record_n(16777222, 7, 20, 100);
  PERFORM wt_drain();
  RETURN NEXT dump_seen();
  RETURN NEXT dump_buffer();
  PERFORM wt_disable();
END $$;
SELECT * FROM scen_overflow();

-- High-water mark: the drain is requested and served at a safe point.
CREATE FUNCTION scen_high_water() RETURNS SETOF text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM wt_enable(16);
  PERFORM wt_reset_seen();
  RETURN NEXT 'below_high_water=' || wt_record_n(16777223, 8, 11, 100);
  RETURN NEXT 'above_high_water=' || wt_record_n(16777223, 8, 2, 100);
  PERFORM wt_check_interrupts();
  RETURN NEXT dump_seen();
  RETURN NEXT dump_buffer();
  PERFORM wt_disable();
END $$;
SELECT * FROM scen_high_water();

-- Time trigger: with a zero interval a single wait requests a drain.
CREATE FUNCTION scen_time_trigger() RETURNS SETOF text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM wt_enable(16);
  PERFORM wt_reset_seen();
  PERFORM wt_set_interval_ns(0);
  RETURN NEXT 'drain_requested=' || wt_record_n(16777224, 9, 1, 100);
  PERFORM wt_check_interrupts();
  RETURN NEXT dump_seen();
  PERFORM wt_set_interval_ns(1000000000000000);
  PERFORM wt_disable();
END $$;
SELECT * FROM scen_time_trigger();

-- A consumer that raises ERROR must not wedge the buffer.
CREATE FUNCTION scen_consumer_error() RETURNS SETOF text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM wt_enable(16);
  PERFORM wt_reset_seen();
  PERFORM wt_set_throw(true);
  RETURN NEXT 'drain_requested=' || wt_record_n(16777225, 10, 3, 100);
  BEGIN
    PERFORM wt_drain();
  EXCEPTION WHEN OTHERS THEN
    RETURN NEXT 'error: ' || SQLERRM;
  END;
  RETURN NEXT 'not draining, emptied: ' || dump_buffer();
  RETURN NEXT 'consumer saw the batch: ' || dump_seen();
  PERFORM wt_set_throw(false);
  RETURN NEXT 'drain_requested=' || wt_record_n(16777226, 11, 2, 100);
  RETURN NEXT 'recording works again: ' || dump_buffer();
  PERFORM wt_drain();
  RETURN NEXT dump_seen();
  PERFORM wt_disable();
END $$;
SELECT * FROM scen_consumer_error();

-- Disabling delivers what is left, then drops the buffer.
CREATE FUNCTION scen_disable() RETURNS SETOF text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM wt_enable(16);
  PERFORM wt_reset_seen();
  RETURN NEXT 'drain_requested=' || wt_record_n(16777227, 12, 2, 100);
  PERFORM wt_disable();
  RETURN NEXT dump_seen();
  RETURN NEXT dump_buffer();
END $$;
SELECT * FROM scen_disable();

DROP FUNCTION scen_disabled(), scen_basic(), scen_overflow(),
  scen_high_water(), scen_time_trigger(), scen_consumer_error(),
  scen_disable(), dump_buffer(), dump_seen(), dump_records();
DROP EXTENSION test_wait_timing;
