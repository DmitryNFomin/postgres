# Copyright (c) 2026, PostgreSQL Global Development Group

# pg_wait_event_tracing: what a process captured reaches its ledger and its
# ring when it exits, whatever the way it exits.  The exit callback runs after
# core's final drain (it is registered before the consumer, and exit callbacks
# run last in, first out), adds the pending transaction ends, closes the
# ledger, writes the queued markers (or drops and counts them without a ring),
# orphans the ring and releases the payload, all before the ProcNumber is
# given back.
#
#  - a session at trace emits N waits and disconnects with no further
#    statement: the ledgers gain exactly N, its orphaned ring holds the N
#    waits followed by ExecEnd and the final TxnCommit;
#  - a background worker that emits N waits and exits (capture configured at
#    server start, so it captures from its start);
#  - a session terminated by pg_terminate_backend() (the FATAL path);
#  - the same session cases with capture configured at server start (the
#    exit callback registered at process start, by the statistics kind) and
#    switched on by SET (registered at the first capture).
#
# The ledgers are read through the assert-build test wrapper (TODO, gate for
# C5: through pg_stat_wait_event_totals instead); without assertions only the
# ring and process checks run.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $assert = check_pg_config('#define USE_ASSERT_CHECKING 1');
my $N = 300;

sub new_node
{
	my ($name, $capture) = @_;
	my $node = PostgreSQL::Test::Cluster->new($name);
	$node->init;
	$node->append_conf(
		'postgresql.conf', qq(
shared_preload_libraries = 'pg_wait_event_tracing'
pg_wait_event_tracing.capture = '$capture'
autovacuum = off
debug_parallel_query = off
));
	$node->start;
	$node->safe_psql('postgres',
		'CREATE EXTENSION pg_wait_event_tracing; CREATE EXTENSION test_wait_totals;'
	);
	$node->safe_psql(
		'postgres', q(
CREATE FUNCTION pwet_test_ledger_read(int, bigint, OUT ledgers int,
  OUT calls numeric, OUT total_ns numeric, OUT xact_commit numeric,
  OUT xact_abort numeric, OUT xact_prepare numeric, OUT invalid int)
  AS 'pg_wait_event_tracing', 'pwet_test_ledger_read' LANGUAGE C;
)) if $assert;
	return $node;
}

# Sum of all ledgers for the producer's event, and of all transaction ends.
sub totals
{
	my ($node, $key) = @_;
	return $node->safe_psql('postgres',
		"SELECT calls || ' ' || xact_commit FROM pwet_test_ledger_read(NULL, $key)"
	);
}

# Wait until no backend with this pid is left.
sub wait_gone
{
	my ($node, $pid) = @_;
	$node->poll_query_until('postgres',
		"SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = $pid")
	  or die "backend $pid did not exit";
}

# What ring $pn holds after the last marker before the emitted waits: W for
# each emitted wait, marker names, other waits left out.
sub ring_tail
{
	my ($node, $pn) = @_;
	return $node->safe_psql(
		'postgres', qq(
SELECT string_agg(CASE WHEN wait_event = 'TestWaitTotals' THEN 'W'
					   ELSE wait_event END, ',' ORDER BY seq)
FROM pg_get_wait_event_trace($pn)
WHERE wait_event = 'TestWaitTotals' OR wait_event_type = 'Query'));
}

foreach my $capture ('trace', 'off')
{
	my $node = new_node("n_$capture", $capture);
	my $how = $capture eq 'trace' ? 'capture at start' : 'capture by SET';
	my $key = $node->safe_psql('postgres', 'SELECT test_wait_totals_event_key()');

	# a session that disconnects right after its statement
	my ($before, $after);
	$before = totals($node, $key) if $assert;
	my $s = $node->background_psql('postgres');
	$s->query_safe('SET pg_wait_event_tracing.capture = trace')
	  if $capture eq 'off';
	my $pid = $s->query_safe('SELECT pg_backend_pid()');
	my $pn = $s->query_safe('SELECT test_wait_totals_procnumber()');
	$s->query_safe("SELECT test_wait_totals_emit($N)");
	$s->quit;
	wait_gone($node, $pid);

	SKIP:
	{
		skip 'ledgers are read through an assert-build entry point', 2
		  unless $assert;
		$after = totals($node, $key);
		my ($c0, $x0) = split / /, $before;
		my ($c1, $x1) = split / /, $after;
		is($c1 - $c0, $N, "$how, disconnect: the ledgers gained exactly $N waits");

		# the session's four statements committed while capturing; with
		# capture at start the readers of this test capture too (their own
		# start-up and reading transactions), so only a lower bound there
		if ($capture eq 'off')
		{
			is($x1 - $x0, 4,
				"$how, disconnect: its transaction ends were counted");
		}
		else
		{
			cmp_ok($x1 - $x0, '>=', 4,
				"$how, disconnect: its transaction ends were counted");
		}
	}
	my $tail = ring_tail($node, $pn);
	my $nw = () = $tail =~ /\bW\b/g;
	is($nw, $N, "$how, disconnect: the orphaned ring holds the $N waits");
	like($tail, qr/W,ExecEnd,TxnCommit(?:,Idle)?$/,
		"$how, disconnect: the ring ends with the statement's ExecEnd and TxnCommit")
	  or diag($tail);
	is( $node->safe_psql('postgres',
			"SELECT count(*) FROM pg_wait_event_tracing_processes WHERE pid = $pid"),
		'0', "$how, disconnect: the process is gone from the process view");

	# a session terminated while idle (FATAL path)
	$before = totals($node, $key) if $assert;
	$s = $node->background_psql('postgres', on_error_stop => 0);
	$s->query_safe('SET pg_wait_event_tracing.capture = trace')
	  if $capture eq 'off';
	$pid = $s->query_safe('SELECT pg_backend_pid()');
	$pn = $s->query_safe('SELECT test_wait_totals_procnumber()');
	$s->query_safe("SELECT test_wait_totals_emit($N)");
	$node->safe_psql('postgres', "SELECT pg_terminate_backend($pid)");
	wait_gone($node, $pid);
	$s->quit;

	SKIP:
	{
		skip 'ledgers are read through an assert-build entry point', 1
		  unless $assert;
		$after = totals($node, $key);
		my ($c0) = split / /, $before;
		my ($c1) = split / /, $after;
		is($c1 - $c0, $N,
			"$how, pg_terminate_backend: the ledgers gained exactly $N waits");
	}
	$tail = ring_tail($node, $pn);
	$nw = () = $tail =~ /\bW\b/g;
	is($nw, $N, "$how, pg_terminate_backend: the orphaned ring holds the $N waits");
	like($tail, qr/W,ExecEnd,TxnCommit/,
		"$how, pg_terminate_backend: ExecEnd and TxnCommit follow the waits")
	  or diag($tail);

	# a background worker that emits and exits; it captures only when capture
	# is configured at server start
	if ($capture eq 'trace')
	{
		$before = totals($node, $key) if $assert;
		$node->safe_psql('postgres', "SELECT test_wait_totals_bgworker($N)");
		SKIP:
		{
			skip 'ledgers are read through an assert-build entry point', 1
			  unless $assert;
			$after = totals($node, $key);
			my ($c0) = split / /, $before;
			my ($c1) = split / /, $after;
			is($c1 - $c0, $N,
				"$how, background worker: the ledgers gained exactly $N waits");
		}
		my $wpn = $node->safe_psql('postgres',
			'SELECT test_wait_totals_bgworker_procnumber()');
		$tail = ring_tail($node, $wpn);
		$nw = () = $tail =~ /\bW\b/g;
		is($nw, $N, "$how, background worker: its orphaned ring holds the $N waits");
	}

	# the server log has no crash or assertion failure
	my $log = slurp_file($node->logfile);
	unlike($log, qr/TRAP|terminated by signal|all server processes terminated/,
		"$how: no crash in the server log");
	$node->stop;
}

done_testing();
