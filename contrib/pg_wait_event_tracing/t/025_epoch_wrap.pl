# Copyright (c) 2026, PostgreSQL Global Development Group

# The 16-bit epoch of the context tag wraps; the Idle that a ClientRead record
# produces is de-duplicated on 64-bit epochs.  A session at trace runs a
# statement that queues exactly 65536 markers, so that the ClientRead before
# it and the one after it have the same 16-bit epoch but differ in their
# 64-bit epoch: the second must still produce its Idle marker.
#
# The statement is a DO block whose loop runs a SQL statement per iteration
# (two markers each: ExecStart and ExecEnd of the nested executor), padded to
# a multiple of 65536 markers in total, which is measured first with an empty
# loop.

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
pg_wait_event_tracing.trace_ring_size = 32768
debug_parallel_query = off
));
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');

my $S = $node->background_psql('postgres', on_error_stop => 0);
$S->query_safe('SET pg_wait_event_tracing.capture = trace');

my $pid = $S->query_safe('SELECT pg_backend_pid()');

my $done = 0;

# An Idle or IdleInTransaction marker is written only when the backend really
# blocks in ClientRead.  If the next statement is already in the socket when
# the backend goes to read it, there is no wait and no marker, so a step waits
# until the backend is blocked in ClientRead before the next one is sent.
# Same condition as idle_condition() in 012_trace_markers.pl.
sub wait_client_read
{
	$node->poll_query_until(
		'postgres', qq(
		SELECT wait_event = 'ClientRead'
			   AND state IN ('idle', 'idle in transaction', 'idle in transaction (aborted)')
		FROM pg_stat_activity WHERE pid = $pid;
	)) or die "backend $pid did not return to ClientRead";
}

sub step
{
	my ($sql) = @_;
	my $token = 'pwet_step_' . ++$done;

	$S->query_until(qr/^$token\r?$/m, "$sql\n\\echo $token\n");
	wait_client_read();
}

sub loop_sql
{
	my ($n) = @_;
	# the two statements before the loop make the fixed part of the count right
	return "DO \$\$ BEGIN EXECUTE 'SHOW work_mem'; PERFORM count(*) FROM pg_namespace; FOR i IN 1..$n LOOP PERFORM count(*) FROM pg_class; END LOOP; END \$\$;";
}

# The markers (idle markers aside) and the Idle markers that lie between the
# end of the previous read of the ring and the QueryStart of the next one,
# around one statement.  The first read leaves its ExecEnd and its TxnCommit
# (two markers) behind, which are written after the mark is taken.
sub measure
{
	my ($sql) = @_;
	my $before = $S->query_safe('SELECT max(seq) FROM pg_backend_wait_event_trace');
	# the gap before the statement must be a real wait too
	wait_client_read();

	step($sql);
	my $r = $S->query_safe(qq(
WITH t AS (SELECT seq, wait_event_type, wait_event FROM pg_backend_wait_event_trace),
	 q AS (SELECT max(seq) AS seq FROM t WHERE wait_event = 'QueryStart')
SELECT (SELECT count(*) FROM t, q
		WHERE wait_event_type = 'Query' AND wait_event NOT LIKE 'Idle%'
		  AND t.seq > $before AND t.seq < q.seq)
	|| '|' || (SELECT count(*) FROM t, q
		WHERE wait_event LIKE 'Idle%' AND t.seq > $before AND t.seq < q.seq)));
	my ($m, $idles) = split /\|/, $r;

	return ($m - 2, $idles);
}

my ($m0, $idles0) = measure(loop_sql(0));
cmp_ok($m0, '>', 0, "an empty loop queues $m0 markers");

my $per_iter = 2;
# the first iteration also parses its statement: one more QueryStart
my $n = (65536 - ($m0 + 1)) / $per_iter;
plan skip_all => "marker count $m0 leaves no whole number of iterations"
  unless $n == int($n) && $n > 0;

my ($m1, $idles1) = measure(loop_sql($n));
is($m1, 65536, "the loop of $n iterations queues exactly 65536 markers");

# The session idled before the statement arrived and once more after it,
# before the read arrived: that ClientRead has the same 16-bit epoch as the
# one before the loop, and still must produce its Idle.
is($idles1, '2',
	'an Idle after a statement whose markers wrapped the 16-bit epoch exactly');

$S->quit;
$node->stop;
done_testing();
