CREATE EXTENSION test_wait_timing;

-- A huge time trigger keeps the drains below under the test's control.
SELECT wt_set_interval_ns(1000000000000000);

-- Disabled by default: no buffer, and timed waits leave no trace.
SELECT * FROM wt_buffer();
SELECT wt_record(1, 0, 100);
SELECT * FROM wt_seen();

-- Enable, record N completed waits, drain: exactly N records arrive, each
-- with the context in force when its wait started.
SELECT wt_enable(64);
SELECT * FROM wt_buffer();
SELECT wt_reset_seen();
SELECT wt_record(16777217, 111, 1000);	-- 0x01000001
SELECT wt_record(16777218, 222, 1000);
SELECT wt_record(16777219, 333, 1000);
-- context changed after the wait began must not affect its record
SELECT wt_begin(16777220, 444);
SELECT * FROM wt_buffer();				-- one wait in flight, three buffered
SELECT wt_set_context(555);
SELECT wt_end();
SELECT * FROM wt_buffer();				-- four buffered, nothing in flight
SELECT wt_drain();
SELECT * FROM wt_seen();
SELECT * FROM wt_seen_records();
SELECT * FROM wt_buffer();

-- Draining an empty buffer calls no consumer.
SELECT wt_reset_seen();
SELECT wt_drain();
SELECT callbacks FROM wt_seen();

-- An aborted wait leaves no record, and its in-flight state is forgotten.
SELECT wt_begin(16777221, 666);
SELECT wt_end_abort();
SELECT * FROM wt_buffer();
SELECT wt_end();						-- no matching start: ignored
SELECT wt_drain();
SELECT * FROM wt_seen();

-- Overflow: records beyond capacity are counted, and their time is kept.
SELECT wt_disable();
SELECT wt_enable(16);
SELECT wt_reset_seen();
SELECT wt_record_n(16777222, 7, 20, 100) AS drain_requested;
SELECT wt_drain();
SELECT * FROM wt_seen();
SELECT * FROM wt_buffer();

-- High-water mark: the drain is requested and served at a safe point.
SELECT wt_reset_seen();
SELECT wt_record_n(16777223, 8, 11, 100) AS below_high_water;
SELECT wt_record_n(16777223, 8, 2, 100) AS above_high_water;
SELECT wt_check_interrupts();
SELECT * FROM wt_seen();
SELECT * FROM wt_buffer();

-- Time trigger: with a zero interval a single wait requests a drain.
SELECT wt_reset_seen();
SELECT wt_set_interval_ns(0);
SELECT wt_record_n(16777224, 9, 1, 100) AS drain_requested;
SELECT wt_check_interrupts();
SELECT callbacks, records FROM wt_seen();
SELECT wt_set_interval_ns(1000000000000000);

-- A consumer that raises ERROR must not wedge the buffer.
SELECT wt_reset_seen();
SELECT wt_set_throw(true);
SELECT wt_record_n(16777225, 10, 3, 100) AS drain_requested;
SELECT wt_drain();
SELECT * FROM wt_buffer();				-- not draining, emptied
SELECT * FROM wt_seen();				-- the consumer did see the batch
SELECT wt_set_throw(false);
SELECT wt_record_n(16777226, 11, 2, 100) AS drain_requested;
SELECT * FROM wt_buffer();				-- recording works again
SELECT wt_drain();
SELECT records FROM wt_seen();

-- Disabling delivers what is left, then drops the buffer.
SELECT wt_reset_seen();
SELECT wt_record_n(16777227, 12, 2, 100) AS drain_requested;
SELECT wt_disable();
SELECT * FROM wt_seen();
SELECT * FROM wt_buffer();

DROP EXTENSION test_wait_timing;
