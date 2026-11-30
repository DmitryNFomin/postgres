# Copyright (c) 2026, PostgreSQL Global Development Group

# Server-side processes (the checkpointer, background writer, WAL writer,
# I/O workers, and -- during recovery -- the startup process) never parse a
# query, so they depend on the consumer being set up from outside any
# statement.  The module does that from the init_backend_cb of its
# cumulative-statistics kind, which every process runs at start, and from
# the assign hook of the capture setting, which an auxiliary process runs
# when it handles a configuration reload.  A server that starts with capture
# off registers no such kind (so that statistics flushes stay untouched) and
# relies on the reload alone.  What each process has done is
# read back from the process view pg_wait_event_tracing_processes.
#
#  - capture configured at server start: every server-side process is
#    registered with timing enabled from its first wait, with no reload,
#    and records waits; so does the startup process of a standby;
#  - capture off at start, then a reload to stats: the server-side processes
#    enable at the reload; a reload back to off disables them all again.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

# Server-side process types that run at idle in every configuration.
my @server_backend_types = ('checkpointer', 'walwriter', 'background writer');
my $backend_type_list = join(', ', map { "'$_'" } @server_backend_types);

# Is every process of the given types in the given state?  An empty answer
# for a type that is not running cannot make the condition false.
sub all_in_state
{
	my ($types, $registered, $level) = @_;
	return "SELECT count(*) > 0 AND bool_and("
	  . "registered = $registered AND timing_enabled = $registered "
	  . "AND level = '$level' AND hooks = 0 AND NOT reconcile_failed) "
	  . "FROM pg_wait_event_tracing_processes "
	  . "WHERE backend_type IN ($types) AND pid <> pg_backend_pid()";
}

# ---------------------------------------------------------------------
# node1: capture = stats already in postgresql.conf at postmaster start.
# ---------------------------------------------------------------------
my $node1 = PostgreSQL::Test::Cluster->new('node1');
$node1->init(allows_streaming => 1);
$node1->append_conf(
	'postgresql.conf', qq(
shared_preload_libraries = 'pg_wait_event_tracing'
pg_wait_event_tracing.capture = 'stats'
debug_parallel_query = off
));
$node1->start;

$node1->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');

# With capture configured at start the custom statistics kind exists: it is
# the start hook of every process (assert builds can ask core's kind table).
SKIP:
{
	skip 'test entry points exist only in assert-enabled builds', 1
	  unless check_pg_config('#define USE_ASSERT_CHECKING 1');

	$node1->safe_psql('postgres',
		q(CREATE FUNCTION pwet_test_kind_registered() RETURNS bool
		  AS 'pg_wait_event_tracing', 'pwet_test_kind_registered' LANGUAGE C));
	is($node1->safe_psql('postgres', 'SELECT pwet_test_kind_registered()'),
		't', 'with capture on at start the custom statistics kind is registered');
}

# A little write activity, plus an explicit checkpoint, gives the
# checkpointer, background writer and WAL writer something to do promptly
# rather than relying on their default idle cycles.
$node1->safe_psql(
	'postgres', q(
	CREATE TABLE wet_activity AS
		SELECT i, repeat('x', 100) AS pad FROM generate_series(1, 10000) i;
	CHECKPOINT;
));

# Case 1: no reload happened, and every one of these processes enabled
# timing and registered the consumer at its start.
ok( $node1->poll_query_until(
		'postgres', all_in_state($backend_type_list, 'true', 'stats')),
	'checkpointer, walwriter and background writer are registered at start'
);

# Their waits arrive in the consumer.  Which of them performs a recorded
# wait in a given time on a slow runner is not the subject, so this asks for
# at least one.
ok( $node1->poll_query_until(
		'postgres',
		"SELECT EXISTS (SELECT 1 FROM pg_stat_wait_event_timing WHERE backend_type IN ($backend_type_list))"
	),
	'at least one of checkpointer/walwriter/background writer has rows in pg_stat_wait_event_timing without a reload'
);

# I/O workers only exist under io_method = worker; several CI jobs force
# another method, which has none.
my $io_method = $node1->safe_psql('postgres', 'SHOW io_method');
SKIP:
{
	skip "io_method is '$io_method', not 'worker': no I/O workers exist", 1
	  unless $io_method eq 'worker';

	ok( $node1->poll_query_until(
			'postgres', all_in_state("'io worker'", 'true', 'stats')),
		'io workers are registered at start');
}

# Case 2: a standby created from a base backup of node1 (capture already on)
# has its startup process registered and recording during recovery, again
# with no reload on the standby.
my $backup_name = 'node1_backup';
$node1->backup($backup_name);

my $node_standby = PostgreSQL::Test::Cluster->new('standby');
$node_standby->init_from_backup($node1, $backup_name, has_streaming => 1);
$node_standby->start;

$node1->safe_psql(
	'postgres', q(
	INSERT INTO wet_activity SELECT i, repeat('y', 100) FROM generate_series(1, 10000) i;
));
$node1->wait_for_replay_catchup($node_standby);

ok( $node_standby->poll_query_until(
		'postgres', all_in_state("'startup'", 'true', 'stats')),
	'the standby startup process is registered at start');

# The startup process delivers its waits at its interrupt hub; keep sending
# small bursts of WAL so it keeps going through its waits until a row shows.
my $standby_startup_has_rows = 0;
for (my $attempts = 0;
	$attempts < 10 * $PostgreSQL::Test::Utils::timeout_default;
	$attempts++)
{
	if ($node_standby->safe_psql(
			'postgres',
			q(SELECT EXISTS (SELECT 1 FROM pg_stat_wait_event_timing WHERE backend_type = 'startup'))
		) eq 't')
	{
		$standby_startup_has_rows = 1;
		last;
	}

	$node1->safe_psql('postgres',
		q(INSERT INTO wet_activity SELECT i FROM generate_series(1, 10) i));
	$node1->wait_for_replay_catchup($node_standby);
	usleep(100_000);
}
ok($standby_startup_has_rows,
	'standby startup process has rows in pg_stat_wait_event_timing without a reload'
);

# ---------------------------------------------------------------------
# node2: capture off at postmaster start, then a reload to stats, then a
# reload back to off.
# ---------------------------------------------------------------------
my $node2 = PostgreSQL::Test::Cluster->new('node2');
$node2->init;
$node2->append_conf(
	'postgresql.conf', qq(
shared_preload_libraries = 'pg_wait_event_tracing'
debug_parallel_query = off
));
$node2->start;
$node2->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');

# Off at start: nothing is registered or enabled in any process.
is( $node2->safe_psql(
		'postgres', q(
		SELECT count(*) FILTER (WHERE registered OR timing_enabled
		                        OR hooks <> 0 OR level <> 'off' OR pending)
		  || ' of ' || count(*)
		FROM pg_wait_event_tracing_processes
		WHERE backend_type IN ('checkpointer', 'walwriter', 'background writer')
	)),
	'0 of 3',
	'with capture off at start no server-side process is registered or enabled'
);

$node2->safe_psql(
	'postgres', q(
	ALTER SYSTEM SET pg_wait_event_tracing.capture = 'stats';
	SELECT pg_reload_conf();
));

ok( $node2->poll_query_until(
		'postgres', all_in_state($backend_type_list, 'true', 'stats')),
	'the server-side processes enable at the reload');

$node2->safe_psql(
	'postgres', q(
	CREATE TABLE wet_activity2 AS SELECT i FROM generate_series(1, 1000) i;
	CHECKPOINT;
));
ok( $node2->poll_query_until(
		'postgres',
		q(SELECT EXISTS (SELECT 1 FROM pg_stat_wait_event_timing WHERE backend_type = 'checkpointer'))
	),
	'checkpointer has rows after capture is turned on by a reload');

$node2->safe_psql(
	'postgres', q(
	ALTER SYSTEM SET pg_wait_event_tracing.capture = 'off';
	SELECT pg_reload_conf();
));
ok( $node2->poll_query_until(
		'postgres', all_in_state($backend_type_list, 'false', 'off')),
	'a reload back to off disables them all');

# After off, no payload is left behind for those processes.
is( $node2->safe_psql(
		'postgres',
		q(SELECT count(*) FROM pg_stat_wait_event_timing
		  WHERE backend_type IN ('checkpointer', 'walwriter', 'background writer'))
	),
	'0',
	'their payloads are released when capture goes off');

$node_standby->stop;
$node1->stop;
$node2->stop;

done_testing();
