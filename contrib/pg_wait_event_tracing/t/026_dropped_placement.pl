# Copyright (c) 2026, PostgreSQL Global Development Group

# Waits that did not fit core's local buffer: one Dropped record per batch,
# written after the batch's last buffered record and before the markers still
# queued, counted in the bucket open at the last record by the attribution
# rule.  The buffer is 16 records; one statement emits 200 waits without any
# interrupt check in between (test_wait_totals_emit_burst), so everything past the buffer's capacity is
# dropped, and the statement's own ExecEnd is queued after them.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', q(
shared_preload_libraries = 'pg_wait_event_tracing'
pg_wait_event_tracing.trace_buffer_records = 16
debug_parallel_query = off
));
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');
$node->safe_psql('postgres', 'CREATE EXTENSION test_wait_totals');

my $S = $node->background_psql('postgres');
$S->query_safe('SET pg_wait_event_tracing.capture = trace');
$S->query_safe('SELECT test_wait_totals_emit_burst(200)');
my $proc = $S->query_safe(
	q(SELECT procnumber FROM pg_wait_event_tracing_processes
	  WHERE pid = pg_backend_pid()));

# what the ring holds, in order: markers by name, the emitted waits as W,
# other waits as w, the Dropped record as D<count>
my $ring = $S->query_safe(qq(
SELECT string_agg(CASE WHEN wait_event = 'TestWaitTotals' THEN 'W'
					   WHEN wait_event = 'Dropped' THEN 'D' || query_id
					   WHEN wait_event_type = 'Query' THEN wait_event
					   ELSE 'w' END, ',' ORDER BY seq)
FROM pg_get_wait_event_trace($proc)));
like($ring,
	qr/ExecStart(?:,w)*(?:,W)+,D(\d+),ExecEnd,/,
	'the Dropped record follows the last buffered wait and precedes ExecEnd')
  or diag($ring);
my ($dropped_first) = $ring =~ /\bD(\d+)\b/;
my $dropped = 0;
$dropped += $_ for $ring =~ /\bD(\d+)\b/g;
my $kept = () = $ring =~ /\bW\b/g;
# other waits of the same batch (the ClientRead of the arrival, say) are in or
# out of the buffer too, so the emitted waits are a lower bound
cmp_ok($kept + $dropped, '>=', 200,
	"buffered ($kept) plus dropped ($dropped) waits cover the 200 emitted");

# the statistics count the dropped waits too
is($S->query_safe(q(SELECT dropped_waits >= ) . $dropped . q( FROM
	pg_stat_wait_event_timing_overflow WHERE pid = pg_backend_pid())),
	't', 'the overflow view counts them');

# the attribution rule counts the Dropped record as calls of its own type
my $rule = $S->query_safe(qq(
SELECT sum(calls) FROM pg_wait_event_trace_by_statement($proc)
WHERE wait_event = 'Dropped'));
is($rule, "$dropped", 'pg_wait_event_trace_by_statement() counts it as that many calls');

$S->quit;
$node->stop;
done_testing();
