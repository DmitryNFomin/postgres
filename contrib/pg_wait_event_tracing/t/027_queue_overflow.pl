# Copyright (c) 2026, PostgreSQL Global Development Group

# The marker queue overflowing at a point that cannot drain.  A hook that runs
# with interrupts held (an ExecutorEnd called from an abort, say) may only
# queue its marker: when the queue of 256 markers is full the marker is
# dropped and counted in markers_dropped, and the epoch still advances so that
# later records merge after every marker that is queued.  What is checked:
# markers were dropped; the markers in the ring keep the order of their
# clock; the statement that held the interrupts still has its own ExecEnd,
# and the one after it all its markers (the first hook after such a stretch
# drains before it queues: with the queue at its limit the marker would
# otherwise be lost).
#
# No SQL statement reaches this state in the core of this tree: abort runs
# ExecutorEnd only for portals that are neither failed nor done, and a portal
# is marked done, with its executor shut down, when its Execute completes
# (MarkPortalDone() runs the cleanup at once), and a cursor still open at an
# abort is marked failed first (AtAbort_Portals()).  So the test calls the
# hook's marker function with interrupts held through an assert-build entry
# point.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => 'the entry point exists only in assert-enabled builds'
  unless check_pg_config('#define USE_ASSERT_CHECKING 1');

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', q(
shared_preload_libraries = 'pg_wait_event_tracing'
pg_wait_event_tracing.trace_ring_size = 32768
debug_parallel_query = off
));
$node->start;
$node->safe_psql(
	'postgres', q(
CREATE EXTENSION pg_wait_event_tracing;
CREATE FUNCTION pwet_test_hold_markers(int) RETURNS void
	AS 'pg_wait_event_tracing', 'pwet_test_hold_markers' LANGUAGE C STRICT;
));

my $S = $node->background_psql('postgres');
$S->query_safe('SET pg_wait_event_tracing.capture = trace');
my $pid = $S->query_safe('SELECT pg_backend_pid()');

# 300 markers with interrupts held, in one statement
$S->query_safe('SELECT pwet_test_hold_markers(300)');

# The next statement reads the session's own ring, which delivers everything
# and writes the queued markers.
$S->query_safe('SELECT count(*) FROM pg_backend_wait_event_trace');

my $dropped = $S->query_safe(
	qq(SELECT markers_dropped FROM pg_wait_event_tracing_processes
	   WHERE pid = $pid));
cmp_ok($dropped, '>=', 44,
	"markers were dropped while the interrupts were held ($dropped of 300)");

# The markers in the ring keep the order of their clock, whatever was dropped
# (Idle markers are stamped with the start of their wait).
is( $S->query_safe(
		q(SELECT count(*) FROM (
		    SELECT timestamp_ns - lag(timestamp_ns) OVER (ORDER BY seq) AS d
		    FROM pg_backend_wait_event_trace
		    WHERE wait_event_type = 'Query' AND wait_event NOT LIKE 'Idle%') t
		  WHERE d < 0)),
	'0', 'the markers in the ring are in the order of their clock');

# The statement that held the interrupts ended after them: its own ExecEnd at
# depth 0 follows the last held marker (at depth 1) directly.  The hook that
# wrote it found the queue full and drained before it queued.
is( $S->query_safe(
		q(SELECT nxt FROM (
		    SELECT seq, wait_event || ':' || depth AS me,
		           lead(wait_event || ':' || depth) OVER (ORDER BY seq) AS nxt
		    FROM pg_backend_wait_event_trace
		    WHERE wait_event_type = 'Query') t
		  WHERE me = 'ExecEnd:1' ORDER BY seq DESC LIMIT 1)),
	'ExecEnd:0',
	'the statement that held the interrupts has its own ExecEnd behind the held ones');

# And the statements after it have all their markers.
like($S->query_safe(
		q(SELECT string_agg(wait_event, ',' ORDER BY seq)
		  FROM (SELECT * FROM pg_backend_wait_event_trace
		        WHERE wait_event_type = 'Query' AND wait_event NOT LIKE 'Idle%'
		        ORDER BY seq DESC LIMIT 6) t)),
	qr/ExecEnd.*QueryStart,ExecStart/,
	'the statements after the stretch have their QueryStart and ExecStart');

# Ordinary statements drop nothing more.
$S->query_safe('SELECT 1');
is( $S->query_safe(
		qq(SELECT markers_dropped FROM pg_wait_event_tracing_processes
		   WHERE pid = $pid)),
	$dropped, 'no further marker is dropped by ordinary statements');

$S->quit;
$node->stop;
done_testing();
