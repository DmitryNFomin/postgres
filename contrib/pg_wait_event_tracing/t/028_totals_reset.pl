# Copyright (c) 2026, PostgreSQL Global Development Group

# pg_wait_event_tracing: pg_stat_reset_wait_event_totals(), the incarnation,
# and the interval report (pg_wait_event_snapshot(), pg_wait_event_diff(),
# pg_wait_event_report()) on a running server.  Capture is off for the
# server and switched on per session; assertions are on the dedicated wait
# event of test_wait_totals only.
#
# On every build:
#  - before any reset the generation is 0 and there are no reset times; the
#    incarnation is 16 hex digits and stable;
#  - a reset restarts the totals of the event from zero, advances the
#    generation by one and publishes its scan times; counting continues;
#  - the per-process resets do not touch the totals, and the totals' reset
#    does not touch the per-process view;
#  - a diff of two snapshots of a session shows its waits and transactions
#    exactly; a diff across a reset is an error;
#  - resets concurrent with writers and a snapshot reader: no error, the
#    generation never goes back, counts never decrease within a generation,
#    every reset is applied, the totals never exceed what was emitted;
#  - a report while a writer runs shows the writer's waits, and its NOTICE;
#  - a restart and a crash restart each give a new incarnation, generation 0
#    and no reset times; a diff across them is an error.
#
# With assertions, through assert-build-only entry points (declared here,
# never in the installed script):
#  - waits a process had not delivered when the reset read its ledger are
#    counted after the reset (scan-based cut);
#  - a reader suspended between its scan and its generation check while a
#    reset publishes starts over and returns the new generation;
#  - two racing resets, over several rounds: the one suspended in its scan
#    loses, frees the baseline it built and reads again; both are applied,
#    only the published baseline stays allocated, and the stats DSA area
#    does not grow;
#  - sums over two ledgers beyond bigint: a reset accepts them as its
#    baseline, and the totals after it are exact and readable;
#  - a sum below the baseline (a ledger set back, which only a bug could
#    do) makes the totals raise an error and the info view show NULL;
#  - one transaction count beyond bigint is NULL in the info view while the
#    other two keep their values, and the snapshot raises an error.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $assert = check_pg_config('#define USE_ASSERT_CHECKING 1');

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', q(
shared_preload_libraries = 'pg_wait_event_tracing'
max_connections = 20
autovacuum = off
debug_parallel_query = off
restart_after_crash = on
));
$node->start;
$node->safe_psql(
	'postgres', q(
CREATE EXTENSION pg_wait_event_tracing;
CREATE EXTENSION test_wait_totals;
));
$node->safe_psql(
	'postgres', q(
CREATE FUNCTION pwet_test_set_interval(bigint) RETURNS void
  AS 'pg_wait_event_tracing', 'pwet_test_set_interval' LANGUAGE C;
CREATE FUNCTION pwet_test_ledger_set(bigint, bigint, bigint) RETURNS void
  AS 'pg_wait_event_tracing', 'pwet_test_ledger_set' LANGUAGE C;
CREATE FUNCTION pwet_test_ledger_add_xacts(bigint, bigint, bigint) RETURNS void
  AS 'pg_wait_event_tracing', 'pwet_test_ledger_add_xacts' LANGUAGE C;
CREATE FUNCTION pwet_test_totals_arm() RETURNS void
  AS 'pg_wait_event_tracing', 'pwet_test_totals_arm' LANGUAGE C;
CREATE FUNCTION pwet_test_totals_waiting() RETURNS bool
  AS 'pg_wait_event_tracing', 'pwet_test_totals_waiting' LANGUAGE C;
CREATE FUNCTION pwet_test_totals_release() RETURNS void
  AS 'pg_wait_event_tracing', 'pwet_test_totals_release' LANGUAGE C;
CREATE FUNCTION pwet_test_totals_retries() RETURNS bigint
  AS 'pg_wait_event_tracing', 'pwet_test_totals_retries' LANGUAGE C;
CREATE FUNCTION pwet_test_totals_baselines() RETURNS bigint
  AS 'pg_wait_event_tracing', 'pwet_test_totals_baselines' LANGUAGE C;
)) if $assert;

my $key = $node->safe_psql('postgres', 'SELECT test_wait_totals_event_key()');

# The totals of the event since the last reset.  Read from a session, the
# reading session's own buffered waits are delivered first.
my $CALLS = "SELECT coalesce(sum(calls), 0) FROM pg_stat_wait_event_totals
			 WHERE event_key = $key";

sub info
{
	my ($col) = @_;
	return $node->safe_psql('postgres',
		"SELECT $col FROM pg_stat_wait_event_totals_info");
}

sub reset_totals
{
	$node->safe_psql('postgres', 'SELECT pg_stat_reset_wait_event_totals()');
}

# A capturing session; drain_at_idle off whatever the configuration says,
# so that its drain interval is what the test sets.
sub session
{
	my $s = $node->background_psql('postgres');
	$s->query_safe('SET pg_wait_event_tracing.capture = stats');
	$s->query_safe('SET pg_wait_event_tracing.drain_at_idle = off');
	return $s;
}

# A diff of two snapshots given as text, from a fresh session
sub diff
{
	my ($a, $b, $cols, $where) = @_;
	return $node->psql('postgres',
			"SELECT $cols FROM pg_wait_event_diff(\$pwet\$$a\$pwet\$::jsonb, "
		  . "\$pwet\$$b\$pwet\$::jsonb) $where");
}

# ---------------------------------------------------------------------
# Before any reset; the first reset
# ---------------------------------------------------------------------
is( info(
		q(reset_generation || ' ' || (stats_reset IS NULL) || ' '
		  || (reset_scan_start IS NULL))),
	'0 true true',
	'no reset yet: generation 0, no reset times');
my $inc = info('incarnation');
like($inc, qr/^[0-9a-f]{16}$/, 'the incarnation is 16 hex digits');
is(info('incarnation'), $inc, 'and stays the same');

my $w = session();
$w->query_safe('SELECT test_wait_totals_emit(5)');
is($w->query_safe($CALLS), '5', 'five waits before the reset');

reset_totals();
is(info('reset_generation'), '1', 'the generation advanced by one');
is($w->query_safe($CALLS), '0',
	'the totals of the event restarted from zero');
is(info('stats_reset IS NOT NULL AND reset_scan_start <= stats_reset'),
	't', 'the reset scan times are published');
is(info('incarnation'), $inc, 'a reset keeps the incarnation');
$w->query_safe('SELECT test_wait_totals_emit(3)');
is($w->query_safe($CALLS), '3', 'counting continues from zero');

# ---------------------------------------------------------------------
# Independence from the per-process resets, both ways
# ---------------------------------------------------------------------
my $OWN = "SELECT coalesce(sum(calls), 0) FROM pg_stat_wait_event_timing
		   WHERE pid = pg_backend_pid() AND wait_event = 'TestWaitTotals'";
$w->query_safe('SELECT test_wait_totals_emit(2)');
is($w->query_safe($CALLS), '5', 'two more');
$w->query_safe('SELECT pg_stat_reset_wait_event_timing()');
$node->safe_psql('postgres', 'SELECT pg_stat_reset_wait_event_timing_all()');
is($w->query_safe($OWN), '0', 'the per-process statistics were reset');
is($w->query_safe($CALLS),
	'5', 'the per-process resets do not change the totals');
is(info('reset_generation'), '1', '...nor the generation');

$w->query_safe('SELECT test_wait_totals_emit(4)');
is($w->query_safe($OWN), '4', 'four waits in the per-process view');
reset_totals();
is($w->query_safe($OWN),
	'4', 'the totals reset does not touch the per-process view');
is($w->query_safe($CALLS), '0', 'while the totals restarted');

# ---------------------------------------------------------------------
# Snapshots and their diff
# ---------------------------------------------------------------------
my $sa = $w->query_safe('SELECT pg_wait_event_snapshot()');
$w->query_safe('SELECT test_wait_totals_emit(7)');
$w->query_safe('SELECT 1');
my $sb = $w->query_safe('SELECT pg_wait_event_snapshot()');
my ($ret, $out, $err) = diff(
	$sa, $sb, q(waits || ' ' || (xacts >= 3)
		|| ' ' || (interval_s > 0) || ' ' || (ms_per_wait >= 0)),
	"WHERE event_key = $key");
is($ret, 0, 'the diff of two snapshots works') or diag $err;
is( $out,
	'7 true true true',
	'it shows the seven waits, the transactions between the snapshots and the interval'
);
is( $node->safe_psql(
		'postgres',
		"SELECT (\$pwet\$$sb\$pwet\$::jsonb->>'ledgers')::int >= 1
		    AND \$pwet\$$sb\$pwet\$::jsonb->>'incarnation' = '$inc'"),
	't',
	'the snapshot has the ledgers and the incarnation');

reset_totals();
my $sc = $w->query_safe('SELECT pg_wait_event_snapshot()');
($ret, $out, $err) = diff($sb, $sc, '*', '');
isnt($ret, 0, 'a diff across a reset fails');
like($err, qr/reset between the snapshots/, '...with the reset message');

# ---------------------------------------------------------------------
# Assert builds: scan-based cut, a reader during a reset, racing resets
# ---------------------------------------------------------------------
SKIP:
{
	skip 'test entry points exist only in assert-enabled builds', 9
	  unless $assert;

	# Waits that $w has not delivered when the reset reads its ledger: the
	# drain interval out of reach, a few waits stay in its buffer.
	is($w->query_safe($CALLS), '0', 'nothing since the reset');
	$w->query_safe('SELECT pwet_test_set_interval(3600000000000)');
	$w->query_safe('SELECT test_wait_totals_emit(4)');
	reset_totals();
	is($w->query_safe($CALLS),
		'4',
		'waits not delivered when the reset read the ledger count after it');
	$w->query_safe('SELECT pwet_test_set_interval(10000000)');

	# A reader suspended after reading the ledgers while a reset publishes.
	my $gen = info('reset_generation');
	my $retries =
	  $node->safe_psql('postgres', 'SELECT pwet_test_totals_retries()');
	$node->safe_psql('postgres', 'SELECT pwet_test_totals_arm()');
	my $r = $node->background_psql('postgres');
	$r->query_until(
		qr/reading/, q(\echo reading
CREATE TEMP TABLE sn AS SELECT pg_wait_event_snapshot() AS s;
));
	$node->poll_query_until('postgres', 'SELECT pwet_test_totals_waiting()')
	  or die 'the reader never suspended';
	reset_totals();
	$node->safe_psql('postgres', 'SELECT pwet_test_totals_release()');
	is($r->query_safe(q(SELECT s->>'reset_generation' FROM sn)),
		$gen + 1,
		'a reader suspended during a reset returns the new generation');
	is( $node->safe_psql('postgres', 'SELECT pwet_test_totals_retries()'),
		$retries + 1,
		'...because it noticed the reset and started over');
	$r->quit;

	# Two resets race, round after round: the first is suspended in its scan
	# while the second publishes, so the first finds the generation moved,
	# frees the baseline it built and never published, and reads again.
	my $rounds = 20;
	my $dsa_size = q(SELECT size FROM pg_dsm_registry_allocations
		WHERE name = 'pg_wait_event_tracing_stats');
	$gen = info('reset_generation');
	$retries =
	  $node->safe_psql('postgres', 'SELECT pwet_test_totals_retries()');
	my $size = $node->safe_psql('postgres', $dsa_size);
	my $r1 = $node->background_psql('postgres');

	for my $i (1 .. $rounds)
	{
		$node->safe_psql('postgres', 'SELECT pwet_test_totals_arm()');
		$r1->query_until(
			qr/resetting/, q(\echo resetting
DO $$ BEGIN PERFORM pg_stat_reset_wait_event_totals(); END $$;
));
		$node->poll_query_until('postgres',
			'SELECT pwet_test_totals_waiting()')
		  or die 'the first reset never suspended';
		reset_totals();
		$node->safe_psql('postgres', 'SELECT pwet_test_totals_release()');
		# the first reset finishes; fails on its error
		$r1->query_safe('SELECT 1');
	}
	$r1->quit;
	is( info('reset_generation'),
		$gen + 2 * $rounds,
		"both resets of each of $rounds races were applied");
	is( $node->safe_psql('postgres', 'SELECT pwet_test_totals_baselines()'),
		'1',
		'the losers freed their baselines: only the published one is left');
	is($node->safe_psql('postgres', $dsa_size),
		$size, 'the stats DSA area did not grow');
	is($node->safe_psql('postgres', 'SELECT pwet_test_totals_retries()'),
		$retries, 'no reader started over: the suspended scans were resets');
	is($w->query_safe($CALLS), '0',
		'the totals are readable after the races');
}

# ---------------------------------------------------------------------
# Resets concurrent with writers and a snapshot reader.  Writers run until
# told to stop; the resetter and the reader wait for writer progress between
# their steps, so that every step happens while the writers run.
# ---------------------------------------------------------------------
my $resets = 30;
my $nsamples = 200;
$node->safe_psql('postgres', 'SELECT test_wait_totals_gate_reset()');
my $gen_start = info('reset_generation');

my @writers;
for my $i (1 .. 2)
{
	my $s = session();
	$s->query_until(
		qr/started/, q(\echo started
CREATE TEMP TABLE emitted AS SELECT test_wait_totals_emit_until_stopped(1) AS n;
));
	push @writers, $s;
}

my $resetter = $node->background_psql('postgres');
$resetter->query_safe('SELECT test_wait_totals_wait_writers(2)');
$resetter->query_until(
	qr/resetting/, qq(\\echo resetting
DO \$\$
DECLARE p bigint := 0;
BEGIN
	FOR i IN 1..$resets LOOP
		p := test_wait_totals_wait_progress(p);
		PERFORM pg_stat_reset_wait_event_totals();
	END LOOP;
END \$\$;
));

my $reader = $node->background_psql('postgres');
$reader->query_safe('SELECT test_wait_totals_wait_writers(2)');
$reader->query_safe(
	qq(
CREATE TEMP TABLE snap (i int, gen bigint, calls bigint);
DO \$\$
DECLARE
	p bigint := 0;
	s jsonb;
BEGIN
	FOR i IN 1..$nsamples LOOP
		p := test_wait_totals_wait_progress(p);
		s := pg_wait_event_snapshot();
		INSERT INTO snap
		SELECT i, (s->>'reset_generation')::bigint,
		       coalesce((SELECT (e->>'calls')::bigint
		                 FROM jsonb_array_elements(s->'events') e
		                 WHERE (e->>'event_key')::bigint = $key), 0);
	END LOOP;
END \$\$;
));
# joins the reset loop; fails on any error
$resetter->query_safe('SELECT 1');

is($reader->query_safe('SELECT count(*) FROM snap'),
	$nsamples, 'the reader took all its samples without an error');
is( $reader->query_safe(
		'SELECT count(*) FROM (SELECT gen, calls,
		   lag(gen) OVER (ORDER BY i) AS pg, lag(calls) OVER (ORDER BY i) AS pc
		 FROM snap) x
		 WHERE gen < pg OR (gen = pg AND calls < pc)'),
	'0',
	'the generation never goes back and counts never decrease within a generation'
);
$reader->quit;

$node->safe_psql('postgres', 'SELECT test_wait_totals_stop()');
my $emitted = 0;
foreach my $s (@writers)
{
	$emitted += $s->query_safe('SELECT n FROM emitted');
	# deliver what is still buffered
	$s->query_safe($CALLS);
}
$resetter->quit;
is( info('reset_generation'),
	$gen_start + $resets,
	"all $resets resets were applied");
my $after = $node->safe_psql('postgres', $CALLS);
cmp_ok($after, '<=', $emitted,
	"the totals since the last reset ($after) do not exceed what was emitted ($emitted)"
);

# ---------------------------------------------------------------------
# A report while a writer runs
# ---------------------------------------------------------------------
my $writer = $writers[0];
$node->safe_psql('postgres', 'SELECT test_wait_totals_gate_reset()');
$writer->query_until(
	qr/started/, q(\echo started
DROP TABLE emitted;
CREATE TEMP TABLE emitted AS SELECT test_wait_totals_emit_until_stopped(1) AS n;
));
$node->safe_psql('postgres', 'SELECT test_wait_totals_wait_writers(1)');
($ret, $out, $err) = $node->psql(
	'postgres',
	"SELECT waits > 0 AND interval_s > 0.5 AND ms_per_wait >= 0
	 FROM pg_wait_event_report(1) WHERE event_key = $key");
$node->safe_psql('postgres', 'SELECT test_wait_totals_stop()');
is($ret, 0, 'a report runs') or diag $err;
is($out, 't', "the report shows the writer's waits over about a second");
like(
	$err,
	qr/NOTICE:  interval [0-9.]+ s, [0-9]+ transactions, [0-9.]+ transactions per second/,
	'and gives the interval and the transactions in a NOTICE');
$writer->query_safe('SELECT n FROM emitted');
$_->quit foreach @writers;

# ---------------------------------------------------------------------
# Assert builds: sums beyond bigint before the baseline is subtracted, and
# a sum below the baseline
# ---------------------------------------------------------------------
SKIP:
{
	skip 'test entry points exist only in assert-enabled builds', 12
	  unless $assert;

	my $s1 = session();
	my $s2 = session();
	foreach my $s ($s1, $s2)
	{
		$s->query_safe(
			"SELECT pwet_test_ledger_set($key, 4611686018427387904, 5)");
		$s->query_safe(
			'SELECT pwet_test_ledger_set(-1, 4611686018427387904, 5)');
	}
	($ret, $out, $err) =
	  $node->psql('postgres', 'SELECT * FROM pg_stat_wait_event_totals');
	like(
		$err,
		qr/exceed the bigint range/,
		'two ledgers sum beyond bigint: the totals raise an error');
	($ret, $out, $err) =
	  $node->psql('postgres', 'SELECT pg_stat_reset_wait_event_totals()');
	is($ret, 0, 'a reset takes such sums as its baseline') or diag $err;
	is($s1->query_safe($CALLS), '0',
		'after it the totals are readable again');
	$s1->query_safe('SELECT test_wait_totals_emit(3)');
	is($s1->query_safe($CALLS),
		'3', 'and exact: the sum beyond bigint minus the baseline');
	is(info('lwlock_overflow_calls'),
		'0', 'the info view shows the overflow pair since the reset');
	my $snap = $s1->query_safe('SELECT pg_wait_event_snapshot()');
	is( $node->safe_psql(
			'postgres',
			"SELECT e->>'calls' FROM jsonb_array_elements(
			   \$pwet\$$snap\$pwet\$::jsonb->'events') e
			 WHERE (e->>'event_key')::bigint = $key"),
		'3',
		'the snapshot too');

	# A ledger pair set back below what the baseline holds.
	$s2->query_safe('SELECT pwet_test_ledger_set(-1, 0, 0)');
	($ret, $out, $err) =
	  $node->psql('postgres', 'SELECT * FROM pg_stat_wait_event_totals');
	like(
		$err,
		qr/went below the reset baseline/,
		'a sum below the baseline: the totals raise an error');
	is( info(
			'(lwlock_overflow_calls IS NULL)::text || \' \' || invalid_ledgers'
		),
		'true 0',
		'the info view shows NULL and still works');
	reset_totals();
	is($s1->query_safe($CALLS),
		'0', 'a new reset makes the totals readable again');

	# The commits of two ledgers sum beyond bigint; the aborts and prepares
	# do not.
	$s1->query_safe(
		'SELECT pwet_test_ledger_add_xacts(4611686018427387904, 1099511627776, 5)'
	);
	$s2->query_safe(
		'SELECT pwet_test_ledger_add_xacts(4611686018427387904, 0, 0)');
	is( info(
			q((xact_commit IS NULL) || ' ' || (xact_abort >= 1099511627776)
			  || ' ' || xact_prepare)),
		'true true 5',
		'a transaction count beyond bigint is NULL in the info view, and only it'
	);
	($ret, $out, $err) =
	  $node->psql('postgres', 'SELECT pg_wait_event_snapshot()');
	like(
		$err,
		qr/transaction counts exceed the bigint range/,
		'the snapshot raises an error');
	reset_totals();
	is(info(q((xact_commit < 1000) || ' ' || xact_prepare)),
		'true 0', 'a reset takes those sums as its baseline');
	$s1->quit;
	$s2->quit;
}

# ---------------------------------------------------------------------
# Restart and crash restart: a new incarnation each time
# ---------------------------------------------------------------------
$w->quit;
my $before = $node->safe_psql('postgres', 'SELECT pg_wait_event_snapshot()');
$node->restart;
my $inc2 = info('incarnation');
isnt($inc2, $inc, 'a restart gives a new incarnation');
is( info(
		q(reset_generation || ' ' || (stats_reset IS NULL) || ' ' || ledgers)
	),
	'0 true 0',
	'generation 0, no reset times and no ledger after the restart');
my $restarted =
  $node->safe_psql('postgres', 'SELECT pg_wait_event_snapshot()');
($ret, $out, $err) = diff($before, $restarted, '*', '');
like($err, qr/different server incarnations/,
	'a diff across a restart fails');

my $c = session();
$c->query_safe('SELECT test_wait_totals_emit(2)');
is($c->query_safe($CALLS), '2', 'a session captures again');
reset_totals();
my $cpid = $c->query_safe('SELECT pg_backend_pid()');
my $log_offset = -s $node->logfile;
$ret = PostgreSQL::Test::Utils::system_log('pg_ctl', 'kill', 'KILL', $cpid);
is($ret, 0, 'killed the capturing backend with KILL');
$node->wait_for_log(qr/all server processes terminated; reinitializing/,
	$log_offset);
$node->poll_query_until('postgres', 'SELECT true')
  or die 'the server did not come back after the crash';
my $inc3 = info('incarnation');
isnt($inc3, $inc2, 'a crash restart gives a new incarnation');
is( info(
		q(reset_generation || ' ' || (stats_reset IS NULL) || ' ' || ledgers)
	),
	'0 true 0',
	'generation 0, no reset times and no ledger after the crash restart');
eval { $c->quit; };

$node->stop;
done_testing();
