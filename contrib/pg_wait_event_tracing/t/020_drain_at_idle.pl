# Copyright (c) 2026, PostgreSQL Global Development Group

# pg_wait_event_tracing.drain_at_idle: the only test that depends on the
# setting (every other test passes with it on or off).
#
# With drain_at_idle = on, a session that goes idle after a committing
# statement has its last waits drained before it blocks in ClientRead: the
# commit arms core's drain interval at 0, so the end of the commit's WAL wait
# requests a drain, which the backend serves at its last interrupt check
# before reading from the client.  At trace the end of a top-level statement
# also drains, and writes the markers queued so far.  So another session sees,
# without the idle session doing anything:
#
#  - stats: all N emitted waits and the commit's WAL write in its statistics
#    and in its ledger, and its transaction end counted;
#  - trace: its markers through ExecEnd; TxnCommit only when the commit
#    waited (a read-only commit raises no drain: its TxnCommit appears with
#    the next statement, documented); the Idle marker only after the next
#    statement (it is written when the idle period ends).
#
# With drain_at_idle = off the tail is not visible until the session's next
# statement.  That part needs the drain interval set out of reach (an
# assert-build entry point), because with the default of 10 ms any wait that
# ends 10 ms after the last drain requests one; without assertions it is
# skipped.  With drain_at_idle = on the interval cannot be kept out of reach
# (every commit puts the default back), so the trace check that a read-only
# commit leaves TxnCommit and the Idle undrained is skipped when something
# woke the idle session before its ring was read.  The ledger checks read
# the totals views (pg_stat_wait_event_totals and its info view), which sum
# all ledgers: only the session under test captures while they are taken.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $assert = check_pg_config('#define USE_ASSERT_CHECKING 1');
my $N = 200;

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', q(
shared_preload_libraries = 'pg_wait_event_tracing'
autovacuum = off
debug_parallel_query = off
));
$node->start;
$node->safe_psql(
	'postgres', q(
CREATE EXTENSION pg_wait_event_tracing;
CREATE EXTENSION test_wait_totals;
CREATE TABLE pwet_idle_t (a int);
));
$node->safe_psql(
	'postgres', q(
CREATE FUNCTION pwet_test_set_interval(int8) RETURNS void
  AS 'pg_wait_event_tracing', 'pwet_test_set_interval' LANGUAGE C;
)) if $assert;

my $key = $node->safe_psql('postgres', 'SELECT test_wait_totals_event_key()');

# Block until session $pid is idle in ClientRead (the condition of 012's
# idle_condition()).  The drain of drain_at_idle runs before the backend
# reports the ClientRead wait, so once this holds it has run.
sub wait_idle
{
	my ($pid) = @_;
	$node->poll_query_until(
		'postgres', qq(
		SELECT wait_event = 'ClientRead' AND state IN ('idle', 'idle in transaction')
		FROM pg_stat_activity WHERE pid = $pid))
	  or die "session $pid did not go idle";
}

# A session at the given level and drain_at_idle.  With assertions its drain
# interval is put out of reach, so that only explicit drains drain it; that
# holds for the off sessions only.  With drain_at_idle = on the transaction
# callback arms the interval at 0 at every commit and puts the default
# (10 ms) back when the commit ends, so after the commit of the
# pwet_test_set_interval() call below the default is in force again.
sub session
{
	my ($level, $idle) = @_;
	my $s = $node->background_psql('postgres');
	$s->query_safe("SET pg_wait_event_tracing.capture = $level");
	$s->query_safe("SET pg_wait_event_tracing.drain_at_idle = $idle");
	$s->query_safe('SELECT pwet_test_set_interval(3600000000000)') if $assert;
	my $pid = $s->query_safe('SELECT pg_backend_pid()');
	my $pn = $s->query_safe('SELECT test_wait_totals_procnumber()');
	# everything up to here delivered, so the counts below start from it
	$s->query_safe(
		"SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid())");
	return ($s, $pid, $pn);
}

# What another session sees of session $pid's statistics
sub seen
{
	my ($pid, $event) = @_;
	return $node->safe_psql('postgres',
		"SELECT coalesce(sum(calls), 0) FROM pg_stat_wait_event_timing
		 WHERE pid = $pid AND wait_event = '$event'");
}

# What another session sees in the totals: the calls of the producer's event
# and the transaction ends that were committed while capturing
sub ledger
{
	return $node->safe_psql(
		'postgres', qq(
		SELECT (SELECT coalesce(sum(calls), 0) FROM pg_stat_wait_event_totals
				WHERE event_key = $key)
			   || ' ' || xact_commit
		FROM pg_stat_wait_event_totals_info));
}

# ---------------------------------------------------------------------
# stats, drain_at_idle = on
# ---------------------------------------------------------------------
{
	my ($s, $pid, $pn) = session('stats', 'on');
	my $before = ledger();
	my $wal_before = seen($pid, 'WalWrite');
	$s->query_safe(
		"BEGIN;\nSELECT test_wait_totals_emit($N);\nINSERT INTO pwet_idle_t VALUES (1);\nCOMMIT;"
	);
	wait_idle($pid);
	is(seen($pid, 'TestWaitTotals'), $N,
		'stats, on: another session sees all the waits of the idle session');
	cmp_ok(seen($pid, 'WalWrite'), '>', $wal_before,
		'stats, on: and the WAL write of its commit');
	my ($c0, $x0) = split / /, $before;
	my ($c1, $x1) = split / /, ledger();
	is($c1 - $c0, $N, 'stats, on: the totals have the waits');
	cmp_ok($x1 - $x0, '>=', 1, 'stats, on: and its commit');
	$s->quit;
}

# ---------------------------------------------------------------------
# stats, drain_at_idle = off
# ---------------------------------------------------------------------
{
	my ($s, $pid, $pn) = session('stats', 'off');
	$s->query_safe(
		"BEGIN;\nSELECT test_wait_totals_emit($N);\nINSERT INTO pwet_idle_t VALUES (1);\nCOMMIT;"
	);
	wait_idle($pid);
	SKIP:
	{
		skip 'needs the drain interval out of reach (assert build)', 1
		  unless $assert;
		is(seen($pid, 'TestWaitTotals'), '0',
			'stats, off: the idle session\'s tail is not visible');
	}
	# the session's next statement (one of the module's readers drains it)
	$s->query_safe(
		"SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid())");
	is(seen($pid, 'TestWaitTotals'), $N,
		'stats, off: visible after the session\'s next statement');
	$s->quit;
}

# ---------------------------------------------------------------------
# trace
# ---------------------------------------------------------------------

# Markers and emitted waits of ring $pn after the last QueryStart that came
# before $since_seq, as a string: W for an emitted wait, marker names.
sub ring
{
	my ($pn) = @_;
	return $node->safe_psql(
		'postgres', qq(
SELECT string_agg(CASE WHEN wait_event = 'TestWaitTotals' THEN 'W'
					   ELSE wait_event END, ',' ORDER BY seq)
FROM (SELECT * FROM pg_get_wait_event_trace($pn)
	  WHERE wait_event = 'TestWaitTotals' OR wait_event_type = 'Query') r));
}

sub squeeze
{
	my ($str) = @_;
	$str =~ s/(?:W,)+W/W*/g;
	return $str;
}

{
	my ($s, $pid, $pn) = session('trace', 'on');
	my $start = ring($pn) // '';

	# a read-only statement: ExecEnd drains, the commit raises nothing
	$s->query_safe("SELECT test_wait_totals_emit($N)");
	wait_idle($pid);
	my $r = substr(ring($pn), length($start));
	SKIP:
	{
		# The default interval is in force (see session()), so anything that
		# ends the session's ClientRead wait before the ring is read drains
		# it, for instance the idle-stats timeout, which an earlier idle start
		# may have armed up to 10 s before.  That drain writes the TxnCommit
		# and the Idle, which is written when a ClientRead wait ends; a drain
		# raised by the read-only commit itself would come before the wait
		# and show the TxnCommit without the Idle, which the check catches.
		skip 'the idle session was woken up before its ring was read', 1
		  if $r =~ /ExecEnd,TxnCommit,Idle$/;
		like(squeeze($r), qr/,?QueryStart,ExecStart,W\*,ExecEnd$/,
			'trace, on: the markers through ExecEnd are visible, TxnCommit of a read-only commit and the Idle are not'
		) or diag($r);
	}

	# a committing statement: its commit waited, so TxnCommit is drained too;
	# the earlier TxnCommit and the Idle before this statement appear now
	$s->query_safe('INSERT INTO pwet_idle_t VALUES (2)');
	wait_idle($pid);
	$r = substr(ring($pn), length($start));
	like(squeeze($r),
		qr/ExecEnd,TxnCommit,Idle,QueryStart,ExecStart,ExecEnd,TxnCommit$/,
		'trace, on: the read-only TxnCommit and the Idle appear with the next statement, its own TxnCommit at once'
	) or diag($r);
	$s->quit;
}

SKIP:
{
	skip 'needs the drain interval out of reach (assert build)', 2
	  unless $assert;
	my ($s, $pid, $pn) = session('trace', 'off');
	my $start = ring($pn) // '';

	$s->query_safe("SELECT test_wait_totals_emit($N)");
	# the Idle between the statements is written only if the INSERT ends a
	# ClientRead wait; one already buffered is read without a wait
	wait_idle($pid);
	$s->query_safe('INSERT INTO pwet_idle_t VALUES (3)');
	wait_idle($pid);
	my $r = substr(ring($pn) // '', length($start));
	unlike($r, qr/W/, 'trace, off: nothing of the idle session\'s tail is visible')
	  or diag($r);
	$s->query_safe(
		"SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid())");
	$r = substr(ring($pn), length($start));
	like(squeeze($r), qr/W\*,ExecEnd,TxnCommit,Idle,QueryStart,ExecStart,ExecEnd,TxnCommit,Idle/,
		'trace, off: visible after the session\'s next statement')
	  or diag($r);
	$s->quit;
}

$node->stop;
done_testing();
