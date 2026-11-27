/*-------------------------------------------------------------------------
 *
 * test_wait_timing.c
 *		Tests for the local wait event buffer and its safe-point drain.
 *
 * A fake consumer records what it is handed.  The tests call the slow paths
 * of the timed wait-event pair directly, so that they do not depend on any
 * real wait site.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *		src/test/modules/test_wait_timing/test_wait_timing.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "funcapi.h"
#include "miscadmin.h"
#include "utils/wait_event.h"
#include "utils/wait_event_timing.h"

PG_MODULE_MAGIC;

#define MAX_SEEN	4096

static WaitEventRecord seen[MAX_SEEN];
static int	seen_records = 0;
static int	seen_callbacks = 0;
static uint64 seen_dropped_count = 0;
static uint64 seen_dropped_ns = 0;
static bool consumer_throws = false;

/* the argument value only has to be unique to this consumer */
static int	consumer_arg;

static void
test_consumer(const WaitEventRecord *records, int nrecords,
			  uint64 dropped_count, uint64 dropped_ns, void *arg)
{
	Assert(arg == &consumer_arg);

	seen_callbacks++;
	for (int i = 0; i < nrecords && seen_records < MAX_SEEN; i++)
		seen[seen_records++] = records[i];
	seen_dropped_count += dropped_count;
	seen_dropped_ns += dropped_ns;

	if (consumer_throws)
		elog(ERROR, "test consumer error");
}

PG_FUNCTION_INFO_V1(wt_enable);
Datum
wt_enable(PG_FUNCTION_ARGS)
{
	pgstat_register_wait_event_consumer(test_consumer, &consumer_arg);
	pgstat_set_wait_event_timing_enabled(true, PG_GETARG_INT32(0));
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_disable);
Datum
wt_disable(PG_FUNCTION_ARGS)
{
	pgstat_set_wait_event_timing_enabled(false, 0);
	pgstat_unregister_wait_event_consumer(test_consumer, &consumer_arg);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_begin);
Datum
wt_begin(PG_FUNCTION_ARGS)
{
	pgstat_set_wait_event_context((uint32) PG_GETARG_INT64(1));
	pgstat_report_wait_start_timed((uint32) PG_GETARG_INT64(0));
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_end);
Datum
wt_end(PG_FUNCTION_ARGS)
{
	pgstat_report_wait_end_timed();
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_end_abort);
Datum
wt_end_abort(PG_FUNCTION_ARGS)
{
	pgstat_report_wait_end_abort();
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_record);
Datum
wt_record(PG_FUNCTION_ARGS)
{
	pgstat_set_wait_event_context((uint32) PG_GETARG_INT64(1));

	/* call the slow paths directly, as the inline wrappers would */
	pgstat_wait_timing_begin_slow((uint32) PG_GETARG_INT64(0));
	pg_usleep(PG_GETARG_INT32(2));
	pgstat_wait_timing_end_slow();
	PG_RETURN_VOID();
}

/*
 * Record n identical waits, then report whether a drain has been requested.
 * Doing it in one call keeps the answer from being changed by an interrupt
 * check between SQL statements.
 */
PG_FUNCTION_INFO_V1(wt_record_n);
Datum
wt_record_n(PG_FUNCTION_ARGS)
{
	int			n = PG_GETARG_INT32(2);

	pgstat_set_wait_event_context((uint32) PG_GETARG_INT64(1));
	for (int i = 0; i < n; i++)
	{
		pgstat_wait_timing_begin_slow((uint32) PG_GETARG_INT64(0));
		pg_usleep(PG_GETARG_INT32(3));
		pgstat_wait_timing_end_slow();
	}
	PG_RETURN_BOOL(WaitEventDrainPending);
}

PG_FUNCTION_INFO_V1(wt_set_context);
Datum
wt_set_context(PG_FUNCTION_ARGS)
{
	pgstat_set_wait_event_context((uint32) PG_GETARG_INT64(0));
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_set_interval_ns);
Datum
wt_set_interval_ns(PG_FUNCTION_ARGS)
{
	pgstat_set_wait_event_drain_interval(PG_GETARG_INT64(0));
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_set_throw);
Datum
wt_set_throw(PG_FUNCTION_ARGS)
{
	consumer_throws = PG_GETARG_BOOL(0);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_drain);
Datum
wt_drain(PG_FUNCTION_ARGS)
{
	pgstat_drain_wait_events();
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_check_interrupts);
Datum
wt_check_interrupts(PG_FUNCTION_ARGS)
{
	CHECK_FOR_INTERRUPTS();
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_reset_seen);
Datum
wt_reset_seen(PG_FUNCTION_ARGS)
{
	seen_records = 0;
	seen_callbacks = 0;
	seen_dropped_count = 0;
	seen_dropped_ns = 0;
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(wt_seen);
Datum
wt_seen(PG_FUNCTION_ARGS)
{
	TupleDesc	tupdesc;
	Datum		values[4];
	bool		nulls[4] = {false, false, false, false};

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	values[0] = Int32GetDatum(seen_callbacks);
	values[1] = Int32GetDatum(seen_records);
	values[2] = Int64GetDatum((int64) seen_dropped_count);
	values[3] = BoolGetDatum(seen_dropped_ns > 0);

	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

PG_FUNCTION_INFO_V1(wt_seen_records);
Datum
wt_seen_records(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;

	InitMaterializedSRF(fcinfo, 0);

	for (int i = 0; i < seen_records; i++)
	{
		Datum		values[4];
		bool		nulls[4] = {false, false, false, false};

		values[0] = Int64GetDatum((int64) seen[i].wait_event_info);
		values[1] = Int64GetDatum((int64) seen[i].context);
		values[2] = BoolGetDatum(seen[i].duration_ns > 0);
		values[3] = BoolGetDatum(i == 0 ||
								 seen[i].end_ns >= seen[i - 1].end_ns);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	return (Datum) 0;
}

PG_FUNCTION_INFO_V1(wt_buffer);
Datum
wt_buffer(PG_FUNCTION_ARGS)
{
	WaitEventLocalBuffer *buf = wait_event_report_state.buf;
	TupleDesc	tupdesc;
	Datum		values[5];
	bool		nulls[5] = {false, false, false, false, false};

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	values[0] = BoolGetDatum(buf != NULL);
	values[1] = Int32GetDatum(buf ? buf->count : 0);
	values[2] = BoolGetDatum(buf ? buf->draining : false);
	values[3] = BoolGetDatum(WaitEventDrainPending);
	values[4] = BoolGetDatum(buf ? buf->current_event != 0 : false);

	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}
