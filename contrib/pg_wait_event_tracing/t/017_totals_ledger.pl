# Copyright (c) 2026, PostgreSQL Global Development Group

# pg_wait_event_tracing: the lifetime ledgers, read through the totals views
# pg_stat_wait_event_totals and pg_stat_wait_event_totals_info.
#
# On every build:
#  - with no ledger the views show only the three reserved rows and no
#    ledger, and a reader creates no stats DSA area;
#  - a session sees its own waits in the totals at once, another session's
#    once that session has delivered them;
#  - a ledger outlives its capture and its process: the totals keep what a
#    session at off and an exited session captured, and the next process
#    with the same ProcNumber continues the same ledger (no new one);
#  - LWLock tranches have rows of their own, in id order; tranches beyond
#    max_tranches go to the LWLock overflow row (-1) with count and time;
#  - waits core dropped (a burst with no interrupt check) are in the dropped
#    row (-3) and in the info view, and with the kept ones cover the burst;
#  - an unregistered custom wait event gets a placeholder name, the unnamed
#    built-in Extension event its core name, in the totals, in the
#    per-process view and in the trace readers (own ring and another
#    process's ring), without an error;
#  - a dictionary of 2048 cells, read in two parts: tranches with cells in
#    both parts, and a ledger whose only tranche is in the first part.
#
# With assertions, through assert-build-only entry points (declared here,
# never in the installed script):
#  - dictionary: 16 colliding keys admitted, all still found when full, one
#    more goes to overflow with count and time, nothing moves;
#  - a complete writer bracket landing inside the reader's copy makes the
#    reader reject and retry the copy exactly once;
#  - an odd changecount makes the reader retry until the writer finishes;
#  - a writer stalled for good (odd count) cannot make a totals reader
#    uncancellable;
#  - counters crossing 2^32, changecount rollover;
#  - sums over several ledgers beyond bigint: the totals raise an error that
#    names the key, the info view shows NULL for such a sum;
#  - a counter that would exceed bigint makes the ledger invalid: the totals
#    and a snapshot raise an error, the info view still shows it, a
#    statistics reset does not repair it, and a reset of the totals refuses
#    to run.
# No production code path is blocked or instrumented; timing is never
# asserted.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $assert = check_pg_config('#define USE_ASSERT_CHECKING 1');

# Capture is off for the server and switched on per session, so no process
# other than the test's sessions writes a ledger (no autovacuum either).
my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', q(
shared_preload_libraries = 'pg_wait_event_tracing'
pg_wait_event_tracing.max_tranches = 16
max_connections = 10
autovacuum = off
debug_parallel_query = off
));
$node->start;
$node->safe_psql(
	'postgres', q(
CREATE EXTENSION pg_wait_event_tracing;
CREATE EXTENSION test_wait_totals;
));
$node->safe_psql(
	'postgres', q(
CREATE FUNCTION pwet_test_ledger_dictionary() RETURNS void
  AS 'pg_wait_event_tracing', 'pwet_test_ledger_dictionary' LANGUAGE C;
CREATE FUNCTION pwet_test_ledger_set(bigint, bigint, bigint) RETURNS void
  AS 'pg_wait_event_tracing', 'pwet_test_ledger_set' LANGUAGE C;
CREATE FUNCTION pwet_test_ledger_changecount(int, bigint) RETURNS bigint
  AS 'pg_wait_event_tracing', 'pwet_test_ledger_changecount' LANGUAGE C;
CREATE FUNCTION pwet_test_ledger_torn_read(bigint, OUT retries int, OUT calls bigint)
  AS 'pg_wait_event_tracing', 'pwet_test_ledger_torn_read' LANGUAGE C;
CREATE FUNCTION pwet_test_ledger_odd_read(bigint, int, OUT retries int, OUT calls bigint)
  AS 'pg_wait_event_tracing', 'pwet_test_ledger_odd_read' LANGUAGE C;
)) if $assert;

my $key = $node->safe_psql('postgres', 'SELECT test_wait_totals_event_key()');

# The totals of one event key, and one column of the info view.  Read from
# a session, the reading session's own buffered waits are delivered first.
sub total_sql
{
	my ($k) = @_;
	return "SELECT coalesce(sum(calls), 0) FROM pg_stat_wait_event_totals
			WHERE event_key = $k";
}
my $TOTAL = total_sql($key);

sub info
{
	my ($col) = @_;
	return $node->safe_psql('postgres',
		"SELECT $col FROM pg_stat_wait_event_totals_info");
}

# ---------------------------------------------------------------------
# Every build
# ---------------------------------------------------------------------

is( $node->safe_psql(
		'postgres',
		'SELECT string_agg(event_key || wait_event, \',\' ORDER BY event_key)
		 FROM pg_stat_wait_event_totals'),
	'-3(dropped),-2(overflow),-1(overflow)',
	'no ledger yet: only the three reserved rows');
is(info("ledgers || ' ' || invalid_ledgers || ' ' || capturing_backends"),
	'0 0 0', 'no ledger, nothing invalid, nobody captures');
# A reader creates the small segment of the totals' shared state (the
# incarnation), but not the stats DSA area that ledgers live in.
is( $node->safe_psql(
		'postgres',
		q(SELECT string_agg(name || ':' || (size < 8192), ',' ORDER BY name)
		  FROM pg_dsm_registry_allocations
		  WHERE name LIKE 'pg_wait_event_tracing%')),
	'pg_wait_event_tracing_totals:true',
	'reading both views without a ledger creates no stats DSA area, only the small totals segment'
);

my $s = $node->background_psql('postgres');
$s->query_safe('SET pg_wait_event_tracing.capture = stats');
$s->query_safe('SELECT test_wait_totals_emit(4)');
is($s->query_safe($TOTAL),
	'4', 'the reading session sees its own four waits at once');
is(info('ledgers || \' \' || capturing_backends'),
	'1 1', 'one ledger, one capturing process');

my $t = $node->background_psql('postgres');
$t->query_safe('SET pg_wait_event_tracing.capture = stats');
$t->query_safe('SELECT test_wait_totals_emit(2)');
my $tpn = $t->query_safe('SELECT test_wait_totals_procnumber()');
my $tpid = $t->query_safe('SELECT pg_backend_pid()');
is($t->query_safe($TOTAL), '6', 'a second session adds its two');
$t->query_safe('SET pg_wait_event_tracing.capture = off');
is($node->safe_psql('postgres', $TOTAL),
	'6', 'the waits of a session that went off stay in the totals');
is(info('ledgers || \' \' || capturing_backends'),
	'2 1', 'two ledgers, one capturing process');

# The ledger outlives the process.
$t->quit;
$node->poll_query_until('postgres',
	"SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = $tpid")
  or die "backend $tpid did not exit";
is($node->safe_psql('postgres', $TOTAL),
	'6', 'the waits of an exited session stay in the totals');

# A free PGPROC goes to the tail of the free list: connect until a session
# gets that ProcNumber again (max_connections is small).
my $u;
for (1 .. 40)
{
	my $c = $node->background_psql('postgres');
	if ($c->query_safe('SELECT test_wait_totals_procnumber()') eq $tpn)
	{
		$u = $c;
		last;
	}
	$c->quit;
}
ok(defined $u, 'a later session got the same ProcNumber');
$u->query_safe('SET pg_wait_event_tracing.capture = stats');
$u->query_safe('SELECT test_wait_totals_emit(3)');
is($u->query_safe($TOTAL), '9', 'its waits are added');
is(info('ledgers'), '2',
	'and no ledger was added: the next process with that ProcNumber continues the ledger'
);

# LWLock tranches: a row each, in id order.  20 new tranches on top of
# whatever this session's ledger holds: at most 16 fit, the rest go to the
# overflow row, with count and time.
my $tranches = $u->query_safe(
	q(SELECT array_to_string(test_wait_totals_new_tranches(20, 'pwet017'), ','))
);
my $TR = q(SELECT coalesce(sum(calls), 0) FROM pg_stat_wait_event_totals
		   WHERE wait_event LIKE 'pwet017\_%');
my $OVF = 'SELECT calls FROM pg_stat_wait_event_totals WHERE event_key = -1';
my $ovf0 = $u->query_safe($OVF);
$u->query_safe("SELECT test_wait_totals_emit_lwlock('{$tranches}', 2)");
my $tr = $u->query_safe($TR);
my $ovf = $u->query_safe($OVF) - $ovf0;
cmp_ok($tr + $ovf, '>=', 40,
	"tranche rows ($tr) and the overflow row ($ovf) hold all 40 waits");
cmp_ok($ovf, '>=', 8, "tranches beyond max_tranches overflowed ($ovf waits)");
is( $u->query_safe(
		qq(SELECT bool_and(t.wait_event_type = 'LWLock' AND t.calls = 2
						  AND t.event_key = 16777216 + a.id)
				  AND 2 * count(*) = $tr
		   FROM pg_stat_wait_event_totals t
		   JOIN unnest('{$tranches}'::int[]) WITH ORDINALITY a(id, n)
			 ON t.wait_event = 'pwet017_' || (a.n - 1))),
	't',
	'each admitted tranche has a LWLock row of its own, keyed by its id, with both waits'
);
is( $u->query_safe(
		q(SELECT string_agg(e::text, ',') = string_agg(e::text, ',' ORDER BY e)
		  FROM (SELECT event_key AS e FROM pg_stat_wait_event_totals
				WHERE wait_event_type = 'LWLock' AND event_key >= 0) r)),
	't',
	'the tranche rows come in id order');

# Waits core dropped: a burst with no interrupt check overflows the buffer
# of 2048 records.
my $DROPPED =
  'SELECT calls FROM pg_stat_wait_event_totals WHERE event_key = -3';
my $k0 = $u->query_safe($TOTAL);
my $d0 = $u->query_safe($DROPPED);
$u->query_safe('SELECT test_wait_totals_emit_burst(2100)');
my $kept = $u->query_safe($TOTAL) - $k0;
my $dropped = $u->query_safe($DROPPED) - $d0;
cmp_ok($dropped, '>=', 52, "the burst dropped waits ($dropped)");
cmp_ok($kept + $dropped,
	'>=', 2100, "kept ($kept) and dropped ($dropped) waits cover the burst");
is( $u->query_safe(
		'SELECT t.calls = i.dropped_waits AND i.dropped_time_ms > 0
		 FROM pg_stat_wait_event_totals t, pg_stat_wait_event_totals_info i
		 WHERE t.event_key = -3'),
	't',
	'the info view shows the same dropped waits, with their time');

# Names of custom events: an id nobody registered gets a placeholder, the
# unnamed built-in Extension event (id 0) is "Extension".
$u->query_safe('SELECT test_wait_totals_emit_event(117440512 + 100, 2)');
$u->query_safe('SELECT test_wait_totals_emit_event(117440512, 1)');
is( $u->query_safe(
		'SELECT string_agg(wait_event_type || \'/\' || wait_event || \':\' || calls, \',\' ORDER BY event_key)
		 FROM pg_stat_wait_event_totals
		 WHERE event_key IN (117440512, 117440612)'),
	'Extension/Extension:1,Extension/unknown_100:2',
	'an unregistered custom event has a placeholder name');
is( $u->query_safe(
		q(SELECT string_agg(wait_event_type || '/' || wait_event || ':' || calls, ',' ORDER BY wait_event)
		  FROM pg_stat_wait_event_timing
		  WHERE pid = pg_backend_pid()
		    AND wait_event IN ('Extension', 'unknown_100'))),
	'Extension/Extension:1,Extension/unknown_100:2',
	'the per-process view names it the same way, without an error');

# The trace readers: the session's own ring and, from another session, the
# ring of its ProcNumber.
my $tracer = $node->background_psql('postgres');
$tracer->query_safe('SET pg_wait_event_tracing.capture = trace');
$tracer->query_safe('SELECT test_wait_totals_emit_event(117440512 + 100, 2)');
is( $tracer->query_safe(
		q(SELECT wait_event_type || '/' || wait_event || ':' || count(*)
		  FROM pg_get_backend_wait_event_trace()
		  WHERE wait_event = 'unknown_100'
		  GROUP BY wait_event_type, wait_event)),
	'Extension/unknown_100:2',
	'the own trace ring names it with the placeholder, without an error');
my $trpn = $tracer->query_safe('SELECT test_wait_totals_procnumber()');
is( $node->safe_psql(
		'postgres',
		qq(SELECT wait_event_type || '/' || wait_event || ':' || count(*)
		   FROM pg_get_wait_event_trace($trpn)
		   WHERE wait_event = 'unknown_100'
		   GROUP BY wait_event_type, wait_event)),
	'Extension/unknown_100:2',
	"another session's reader of that ring too");
$tracer->query_safe('SET pg_wait_event_tracing.capture = off');
$tracer->quit;

# Go off: the ledger stays, and nothing writes it any more (used below).
$u->query_safe('SET pg_wait_event_tracing.capture = off');
my $upn = $tpn;

# ---------------------------------------------------------------------
# Assert builds: the ledger protocol through the test entry points
# ---------------------------------------------------------------------
SKIP:
{
	skip 'test entry points exist only in assert-enabled builds', 29
	  unless $assert;

	my ($ret, $out, $err) =
	  $node->psql('postgres', 'SELECT pwet_test_ledger_dictionary()');
	is($ret, 0, 'ledger dictionary: collisions, full table, overflow')
	  or diag $err;

	# The own pair of $s starts from zero; $others is what the other ledgers
	# hold for the key.
	$s->query_safe("SELECT pwet_test_ledger_set($key, 0, 0)");
	my $others = $s->query_safe($TOTAL);

	# Torn copy: one complete writer bracket lands inside the copy.
	$s->query_safe('SELECT test_wait_totals_emit(4)');
	is( $s->query_safe(
			"SELECT retries || ',' || calls FROM pwet_test_ledger_torn_read($key)"
		),
		'1,5',
		'torn copy rejected once; the accepted copy has the extra call');

	# Odd count: the reader retries until the stalled writer finishes.
	is( $s->query_safe(
			"SELECT retries || ',' || calls FROM pwet_test_ledger_odd_read($key, 7)"
		),
		'7,5',
		'odd changecount: reader retried until the writer finished');
	is($s->query_safe("SELECT ($TOTAL) - $others"),
		'5', 'the totals show the extra call too');

	# A writer stalled for good: the ledger of the session at off (nothing
	# writes it any more) gets an odd count.  The totals reader retries but
	# stays cancellable.
	my $cc = $node->safe_psql('postgres',
		"SELECT pwet_test_ledger_changecount($upn, -1)");
	is($cc % 2, 0, 'the count of a ledger nobody writes is even');
	$node->safe_psql('postgres',
		"SELECT pwet_test_ledger_changecount($upn, " . ($cc + 1) . ")");
	# The external timeout makes a reader that lost its interrupt check fail
	# fast instead of hanging; the count is put back before anything else.
	my $timed_out = 0;
	my ($r2, $o2, $e2) = $node->psql(
		'postgres',
		'SET statement_timeout = 500; SELECT count(*) FROM pg_stat_wait_event_totals',
		timeout => 60,
		timed_out => \$timed_out);
	$node->safe_psql('postgres',
		"SELECT pwet_test_ledger_changecount($upn, " . ($cc + 2) . ")");
	ok(!$timed_out,
		'the reader of a stalled ledger returns instead of hanging');
	isnt($r2, 0, 'the reader of a stalled ledger fails');
	like($e2, qr/statement timeout/, 'it was cancelled by statement_timeout');
	is($node->safe_psql('postgres', "SELECT ($TOTAL) - $others"),
		'5', 'reads work again once the writer finished');

	# Counters crossing 2^32.
	$s->query_safe(
		"SELECT pwet_test_ledger_set($key, 4294967290, 4294967290000)");
	$s->query_safe('SELECT test_wait_totals_emit(10)');
	is($s->query_safe("SELECT ($TOTAL) - $others"),
		'4294967300', 'calls cross 2^32 exactly');
	cmp_ok(
		$s->query_safe(
			"SELECT total_time_ms FROM pg_stat_wait_event_totals WHERE event_key = $key"
		),
		'>',
		4294967.29,
		'total time crosses 2^32 ns too');

	# changecount rollover.
	my $spn = $s->query_safe('SELECT test_wait_totals_procnumber()');
	$s->query_safe("SELECT pwet_test_ledger_set($key, 0, 0)");
	$s->query_safe("SELECT pwet_test_ledger_changecount($spn, 4294967292)");
	$s->query_safe('SELECT test_wait_totals_emit(6)');
	is($s->query_safe("SELECT ($TOTAL) - $others"),
		'6', 'counts right across the rollover');
	my $after =
	  $s->query_safe("SELECT pwet_test_ledger_changecount($spn, -1)");
	cmp_ok($after, '<', 100, "changecount wrapped around (now $after)");
	is($after % 2, 0, 'changecount even after rollover');

	# Sums over two ledgers beyond bigint, each ledger valid: an event's sum
	# and the sum of an overflow pair.
	my $w = $node->background_psql('postgres');
	$w->query_safe('SET pg_wait_event_tracing.capture = stats');
	foreach my $sess ($s, $w)
	{
		$sess->query_safe(
			"SELECT pwet_test_ledger_set($key, 4611686018427387904, 5)");
	}
	($ret, $out, $err) =
	  $node->psql('postgres', 'SELECT * FROM pg_stat_wait_event_totals');
	isnt($ret, 0, 'an event sum beyond bigint: the totals raise an error');
	like($err, qr/exceed the bigint range/, '...saying so');
	like($err, qr/is that of event key $key\./, '...naming the key');
	foreach my $sess ($s, $w)
	{
		$sess->query_safe("SELECT pwet_test_ledger_set($key, 0, 0)");
		$sess->query_safe(
			'SELECT pwet_test_ledger_set(-1, 4611686018427387904, 5)');
	}
	($ret, $out, $err) =
	  $node->psql('postgres', 'SELECT * FROM pg_stat_wait_event_totals');
	isnt($ret, 0,
		'an overflow-row sum beyond bigint: the totals raise an error');
	like($err, qr/is that of event key -1\./, '...naming the overflow row');
	is( info(
			'(lwlock_overflow_calls IS NULL AND lwlock_overflow_time_ms IS NULL)::text
			 || \' \' || (flat_overflow_calls IS NOT NULL) || \' \' || invalid_ledgers'
		),
		'true true 0',
		'the info view shows NULL for that sum, the rest, and no invalid ledger'
	);
	foreach my $sess ($s, $w)
	{
		$sess->query_safe('SELECT pwet_test_ledger_set(-1, 0, 0)');
	}
	is($node->safe_psql('postgres', "SELECT ($TOTAL) - $others"),
		'0', 'the totals are readable again once the sums fit');
	$w->quit;

	# Invalid ledger: a counter would exceed bigint.  This stays until the
	# server restarts, so it comes last.
	$s->query_safe(
		"SELECT pwet_test_ledger_set($key, 9223372036854775807, 0)");
	$s->query_safe('SELECT test_wait_totals_emit(1)');
	# deliver the wait: the info view reads like the totals but never fails
	$s->query_safe('SELECT count(*) FROM pg_stat_wait_event_totals_info');
	($ret, $out, $err) =
	  $node->psql('postgres', 'SELECT * FROM pg_stat_wait_event_totals');
	isnt($ret, 0, 'an invalid ledger: the totals raise an error');
	like(
		$err,
		qr/1 lifetime ledger\(s\) exceeded the bigint range/,
		'...naming the invalid ledger');
	is(info('invalid_ledgers'), '1',
		'the info view still works and shows the invalid ledger');
	$node->safe_psql('postgres',
		'SELECT pg_stat_reset_wait_event_timing_all()');
	$s->query_safe('SELECT pg_stat_reset_wait_event_timing()');
	$s->query_safe('SELECT test_wait_totals_emit(1)');
	$s->query_safe('SELECT count(*) FROM pg_stat_wait_event_totals_info');
	is(info('invalid_ledgers'), '1',
		'a statistics reset does not repair an invalid ledger');
	($ret) =
	  $node->psql('postgres', 'SELECT * FROM pg_stat_wait_event_totals');
	isnt($ret, 0, 'the totals still raise an error after the resets');
	($ret, $out, $err) =
	  $node->psql('postgres', 'SELECT pg_wait_event_snapshot()');
	like(
		$err,
		qr/1 lifetime ledger\(s\) exceeded the bigint range/,
		'a snapshot raises the same error');
	my $gen = info('reset_generation');
	($ret, $out, $err) =
	  $node->psql('postgres', 'SELECT pg_stat_reset_wait_event_totals()');
	like(
		$err,
		qr/1 lifetime ledger\(s\) exceeded the bigint range/,
		'a reset of the totals refuses to run');
	is(info('reset_generation'), $gen, '...and publishes nothing');
}

$u->quit;
$s->quit;

# ---------------------------------------------------------------------
# Every build: a dictionary read in parts
# ---------------------------------------------------------------------
# With max_tranches = 1024 a ledger has 2048 dictionary cells, which the
# totals read 1024 at a time.  Tranche id t has its home cell at
# t * 2654435761 modulo 2048.  The restart also ends the invalid ledger.
$node->append_conf('postgresql.conf',
	'pg_wait_event_tracing.max_tranches = 1024');
$node->restart;
my $v = $node->background_psql('postgres');
$v->query_safe('SET pg_wait_event_tracing.capture = stats');
my $wide = $v->query_safe(
	q(SELECT array_to_string(test_wait_totals_new_tranches(40, 'pwet017w'), ','))
);
is( $v->query_safe(
		qq(SELECT count(DISTINCT (id::bigint * 2654435761 % 2048) / 1024)
		   FROM unnest('{$wide}'::int[]) id)),
	'2',
	'the 40 new tranches have their home cells in both parts');
$v->query_safe("SELECT test_wait_totals_emit_lwlock('{$wide}', 3)");
my $WIDE = qq(SELECT count(*) || ' ' || sum(t.calls)
			  FROM pg_stat_wait_event_totals t
			  JOIN unnest('{$wide}'::int[]) a(id)
				ON t.event_key = 16777216 + a.id);
is($v->query_safe($WIDE),
	'40 120', 'all 40 tranches have their rows, with their waits');

# A second ledger whose only tranche has its cell in the first part.
my $first = $v->query_safe(
	qq(SELECT id FROM unnest('{$wide}'::int[]) id
	   WHERE id::bigint * 2654435761 % 2048 < 1024 LIMIT 1));
my $x = $node->background_psql('postgres');
$x->query_safe('SET pg_wait_event_tracing.capture = stats');
$x->query_safe("SELECT test_wait_totals_emit_lwlock('{$first}', 5)");
is( $x->query_safe(
		qq(SELECT calls FROM pg_stat_wait_event_totals
		   WHERE event_key = 16777216 + $first)),
	'8',
	'the second ledger adds its five waits on that tranche');
is($x->query_safe($WIDE), '40 125', 'the 40 rows now hold 125 waits');
$x->quit;
$v->quit;
$node->stop;

done_testing();
