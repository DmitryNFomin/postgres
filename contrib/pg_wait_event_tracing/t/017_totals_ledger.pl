# Copyright (c) 2026, PostgreSQL Global Development Group

# pg_wait_event_tracing: the lifetime ledger and its seqlock reader, checked
# deterministically through assert-build-only entry points (declared here,
# never in the installed script; skipped on builds without assertions).  No
# production code path is blocked or instrumented; timing is never asserted.
#
#  - dictionary: 16 colliding keys admitted, all still found when full, one
#    more goes to overflow with count and time, nothing moves;
#  - a complete writer bracket landing inside the reader's copy makes the
#    reader reject and retry the copy exactly once;
#  - an odd changecount makes the reader retry until the writer finishes;
#  - a writer stalled for good (odd count) cannot make a reader uncancellable;
#  - counters crossing 2^32, changecount rollover;
#  - a counter that would exceed bigint makes the ledger invalid, and a
#    statistics reset does not repair it;
#  - a ledger outlives its process and its capture: the next process with the
#    same ProcNumber continues it, nothing is freed at off.
#
# The ledgers are read through the test wrapper pwet_test_ledger_read(), which
# calls the reader the totals views will use.  TODO (gate for C5): the checks
# that need the views themselves -- totals raise an error while a ledger is
# invalid, sums over ledgers beyond bigint, snapshot and reset of the totals
# with an invalid ledger -- come with those views (C5, C6), and the reads here
# move onto them.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => 'test entry points exist only in assert-enabled builds'
  unless check_pg_config('#define USE_ASSERT_CHECKING 1');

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
CREATE FUNCTION pwet_test_ledger_read(int, bigint, OUT ledgers int,
  OUT calls numeric, OUT total_ns numeric, OUT xact_commit numeric,
  OUT xact_abort numeric, OUT xact_prepare numeric, OUT invalid int)
  AS 'pg_wait_event_tracing', 'pwet_test_ledger_read' LANGUAGE C;
));

my ($ret, $out, $err) =
  $node->psql('postgres', 'SELECT pwet_test_ledger_dictionary()');
is($ret, 0, 'ledger dictionary: collisions, full table, overflow') or diag $err;

my $s = $node->background_psql('postgres');
$s->query_safe('SET pg_wait_event_tracing.capture = stats');
my $key = $s->query_safe('SELECT test_wait_totals_event_key()');
my $mypn = $s->query_safe('SELECT test_wait_totals_procnumber()');
my $MINE = "SELECT calls FROM pwet_test_ledger_read($mypn, $key)";

# Torn copy: one complete writer bracket lands inside the copy.
$s->query_safe('SELECT test_wait_totals_emit(4)');
is($s->query_safe($MINE), '4', 'four calls before the torn read');
is( $s->query_safe(
		"SELECT retries || ',' || calls FROM pwet_test_ledger_torn_read($key)"),
	'1,5',
	'torn copy rejected once; the accepted copy has the extra call');

# Odd count: the reader retries until the stalled writer finishes.
is( $s->query_safe(
		"SELECT retries || ',' || calls FROM pwet_test_ledger_odd_read($key, 7)"
	),
	'7,5',
	'odd changecount: reader retried until the writer finished');

# A writer stalled for good: the ledger of a session that captured and is off
# now (nothing writes it any more) gets an odd count.  The reader retries but
# stays cancellable.
my $t = $node->background_psql('postgres');
$t->query_safe('SET pg_wait_event_tracing.capture = stats');
$t->query_safe('SELECT test_wait_totals_emit(2)');
my $tpn = $t->query_safe('SELECT test_wait_totals_procnumber()');
$t->query_safe('SET pg_wait_event_tracing.capture = off');
my $cc = $node->safe_psql('postgres',
	"SELECT pwet_test_ledger_changecount($tpn, -1)");
is($cc % 2, 0, 'the count of a ledger nobody writes is even');
$node->safe_psql('postgres',
	"SELECT pwet_test_ledger_changecount($tpn, " . ($cc + 1) . ")");
# The external timeout makes a reader that lost its interrupt check fail
# fast instead of hanging; the count is put back before anything else.
my $timed_out = 0;
my ($r2, $o2, $e2) = $node->psql(
	'postgres',
	"SET statement_timeout = 500; SELECT * FROM pwet_test_ledger_read(NULL, $key)",
	timeout => 60,
	timed_out => \$timed_out);
$node->safe_psql('postgres',
	"SELECT pwet_test_ledger_changecount($tpn, " . ($cc + 2) . ")");
ok(!$timed_out, 'the reader of a stalled ledger returns instead of hanging');
isnt($r2, 0, 'the reader of a stalled ledger fails');
like($e2, qr/statement timeout/, 'it was cancelled by statement_timeout');
is( $node->safe_psql('postgres',
		"SELECT calls FROM pwet_test_ledger_read($tpn, $key)"),
	'2',
	'reads work again once the writer finished');

# The ledger outlives the capture and the process.
$t->quit;
is( $node->safe_psql('postgres',
		"SELECT calls FROM pwet_test_ledger_read($tpn, $key)"),
	'2',
	'the ledger of an exited process is still there');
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
is($u->query_safe("SELECT calls FROM pwet_test_ledger_read($tpn, $key)"),
	'5', 'the next process with that ProcNumber continues the ledger');
$u->quit;

# Counters crossing 2^32.
$s->query_safe("SELECT pwet_test_ledger_set($key, 4294967290, 4294967290000)");
$s->query_safe('SELECT test_wait_totals_emit(10)');
is($s->query_safe($MINE), '4294967300', 'calls cross 2^32 exactly');
cmp_ok($s->query_safe("SELECT total_ns FROM pwet_test_ledger_read($mypn, $key)"),
	'>', 4294967290000, 'total time crosses 2^32 too');

# changecount rollover.
$s->query_safe("SELECT pwet_test_ledger_set($key, 0, 0)");
$s->query_safe("SELECT pwet_test_ledger_changecount($mypn, 4294967292)");
$s->query_safe('SELECT test_wait_totals_emit(6)');
is($s->query_safe($MINE), '6', 'counts right across the rollover');
my $after =
  $s->query_safe("SELECT pwet_test_ledger_changecount($mypn, -1)");
cmp_ok($after, '<', 100, "changecount wrapped around (now $after)");
is($after % 2, 0, 'changecount even after rollover');

# Invalid ledger: a counter would exceed bigint.
$s->query_safe("SELECT pwet_test_ledger_set($key, 9223372036854775807, 0)");
$s->query_safe('SELECT test_wait_totals_emit(1)');
is( $s->query_safe(
		"SELECT calls || ',' || invalid FROM pwet_test_ledger_read($mypn, $key)"),
	'9223372036854775807,1',
	'the addition is refused and the ledger is invalid');
$node->safe_psql('postgres', 'SELECT pg_stat_reset_wait_event_timing_all()');
$s->query_safe('SELECT pg_stat_reset_wait_event_timing()');
$s->query_safe('SELECT test_wait_totals_emit(1)');
is($s->query_safe("SELECT invalid FROM pwet_test_ledger_read($mypn, $key)"),
	'1', 'a statistics reset does not repair an invalid ledger');
is( $node->safe_psql('postgres',
		"SELECT invalid FROM pwet_test_ledger_read(NULL, $key)"),
	'1', 'the sum over all ledgers sees one invalid ledger');

# Nothing is freed at off: the ledger stays where it was.
$s->query_safe('SET pg_wait_event_tracing.capture = off');
is( $node->safe_psql('postgres',
		"SELECT calls FROM pwet_test_ledger_read($mypn, $key)"),
	'9223372036854775807',
	'the ledger of a session at off stays');

$s->quit;
$node->stop;

done_testing();
