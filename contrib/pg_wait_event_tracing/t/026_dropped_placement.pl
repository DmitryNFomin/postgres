# Copyright (c) 2026, PostgreSQL Global Development Group

# Waits that did not fit core's local buffer: one Dropped record per batch,
# written after the batch's last buffered record and before the markers still
# queued, counted in the bucket open at the last record by the attribution
# rule.  The buffer is 16 records; one statement emits 200 waits without any
# interrupt check in between (test_wait_totals_emit_burst), so everything past the buffer's capacity is
# dropped, and the statement's own ExecEnd is queued after them.
#
# Then the capacity is changed by a reload while the session stays at trace:
# the trace_buffer_records assign hook marks a reconcile pending in a process
# at trace only, and the next reconcile point (the commit of the next
# statement) resizes core's buffer, without any change of the capture level.
# From then on the same burst drops nothing.  (An auxiliary process at trace
# has no statements: it resizes when a reload applies the capture setting
# from the configuration files, in the same reload if that line comes later,
# and not before a restart if capture is set on the command line; not
# tested here.)

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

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

# The capacity changes by a reload, the level stays trace.  A backend
# processes a reload after it has read its next command and before it
# executes it, so the first statement that shows the new value is one that
# was read after the reload came; poll until the session shows it.  That
# statement's commit is the reconcile point that resizes the buffer.
sub dropped_now
{
	return $S->query_safe(q(SELECT dropped_waits FROM
		pg_stat_wait_event_timing_overflow WHERE pid = pg_backend_pid()));
}
my $level_before = $S->query_safe(q(SELECT level || ' ' || hooks FROM
	pg_wait_event_tracing_processes WHERE pid = pg_backend_pid()));
$node->append_conf('postgresql.conf',
	"pg_wait_event_tracing.trace_buffer_records = 4096\n");
$node->reload;
my $seen = 0;
foreach (1 .. 20 * $PostgreSQL::Test::Utils::timeout_default)
{
	if ($S->query_safe('SHOW pg_wait_event_tracing.trace_buffer_records') eq
		'4096')
	{
		$seen = 1;
		last;
	}
	usleep(50_000);
}
ok($seen, 'the session took the reloaded capacity');
my $d0 = dropped_now();
$S->query_safe('SELECT test_wait_totals_emit_burst(200)');
is(dropped_now(), $d0,
	'after a reload at trace the next reconcile point resized the buffer: nothing dropped');
is( $S->query_safe(q(SELECT level || ' ' || hooks || ' ' || pending FROM
		pg_wait_event_tracing_processes WHERE pid = pg_backend_pid())),
	"$level_before false",
	'the level did not change, and nothing is pending');

# The same reload back at stats: no reconcile is marked (the assign hook does
# nothing below trace).  The session at stats takes the value and stays
# unchanged; a later switch to trace uses it.
$S->query_safe('SET pg_wait_event_tracing.capture = stats');
$node->append_conf('postgresql.conf',
	"pg_wait_event_tracing.trace_buffer_records = 16\n");
$node->reload;
$seen = 0;
foreach (1 .. 20 * $PostgreSQL::Test::Utils::timeout_default)
{
	if ($S->query_safe('SHOW pg_wait_event_tracing.trace_buffer_records') eq
		'16')
	{
		$seen = 1;
		last;
	}
	usleep(50_000);
}
ok($seen, 'at stats the session took the reloaded capacity');
is( $S->query_safe(q(SELECT level || ' ' || pending FROM
		pg_wait_event_tracing_processes WHERE pid = pg_backend_pid())),
	'stats false', 'at stats nothing is pending');
$S->query_safe('SET pg_wait_event_tracing.capture = trace');
$d0 = dropped_now();
$S->query_safe('SELECT test_wait_totals_emit_burst(200)');
cmp_ok(dropped_now(), '>', $d0,
	'the next switch to trace uses the capacity set at stats');

$S->quit;
$node->stop;
done_testing();
