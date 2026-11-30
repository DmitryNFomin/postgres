# Copyright (c) 2026, PostgreSQL Global Development Group

# Zero cost with capture off (R0).
#
# With the library preloaded and pg_wait_event_tracing.capture = off at
# server start, the module must not have registered its custom statistics
# kind, and must never register a consumer, enable wait event timing,
# install a hook or a transaction callback, or touch its shared memory.
# What this test proves, and what it does not:
#
#  - no process ever ran the module's reconcile (every process shows what a
#    process that published nothing shows: level off, nothing registered, no
#    transaction callback, no hook, nothing pending or failed, no drains);
#  - the calling session, whose state is read live, has no timing buffer, no
#    consumer and no transaction callback;
#  - no payload and no DSA area exists, and 10 000 statements leave the
#    module's shared memory and DSM footprint unchanged;
#  - core's own timing consumer from test_wait_timing, loaded in the same
#    session, can enable and disable timing without the module interfering;
#  - (assert builds) core's statistics kind table has no entry for the
#    module's kind.
#
# It does not prove that a process other than the caller has no timing
# buffer: a process that never ran reconcile publishes nothing, so for those
# the view shows defaults by construction.  The per-wait zero-cost proof for
# other processes is the benchmark kit's v18-off against hook-null.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', qq(
shared_preload_libraries = 'pg_wait_event_tracing'
debug_parallel_query = off
));
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');
$node->safe_psql('postgres', 'CREATE EXTENSION test_wait_timing');

# Every process: nothing registered, no timing buffer, no hook, level off,
# nothing pending, no failure, nothing accounted.
my $untouched = q(
	SELECT count(*) || ' processes, ' ||
	       count(*) FILTER (WHERE registered OR timing_enabled OR hooks <> 0
	                        OR xact_callback
	                        OR level <> 'off' OR pending OR reconcile_failed
	                        OR drains <> 0 OR records <> 0 OR dropped <> 0)
	       || ' touched'
	FROM pg_wait_event_tracing_processes
	WHERE pid <> pg_backend_pid());

my ($nproc) = $node->safe_psql('postgres', $untouched) =~ /^(\d+) processes/;
cmp_ok($nproc, '>', 1, 'the process view lists the server processes');
like($node->safe_psql('postgres', $untouched),
	qr/ 0 touched$/, 'no other process has registered or enabled anything');

is( $node->safe_psql(
		'postgres', q(
		SELECT level || ' ' || registered || ' ' || timing_enabled || ' '
		       || hooks || ' ' || pending || ' ' || xact_callback
		FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid())),
	'off false false 0 false false',
	'the calling session has nothing registered or enabled');

# The module's shared memory and DSM footprint.  Nothing below may change
# it, and the DSA area must not even exist.
sub footprint
{
	return $node->safe_psql(
		'postgres', q(
		SELECT (SELECT coalesce(sum(allocated_size), 0) || '/' || count(*)
		        FROM pg_shmem_allocations
		        WHERE name LIKE 'pg_wait_event_tracing%')
		       || ' dsm '
		       || (SELECT coalesce(sum(size), 0) || '/' || count(*)
		           FROM pg_dsm_registry_allocations
		           WHERE name LIKE 'pg_wait_event_tracing%')));
}

my $before = footprint();
like($before, qr/ dsm 0\/0$/, 'no DSM allocation exists before any capture');

# 10 000 statements in one session; the module is idle for all of them.
my $script = join('', map { "SELECT $_;\n" } 1 .. 10000);
$node->safe_psql('postgres', $script);
$node->safe_psql('postgres', q(SELECT pg_sleep(0.01)));

is(footprint(), $before,
	'10 000 statements leave the shared memory and DSM footprint unchanged');
like($node->safe_psql('postgres', $untouched),
	qr/ 0 touched$/, '...and no process has registered anything');

# The module's readers with nothing captured create nothing either.
$node->safe_psql('postgres',
	q(SELECT count(*) FROM pg_stat_wait_event_timing));
$node->safe_psql('postgres',
	q(SELECT count(*) FROM pg_stat_wait_event_timing_overflow));
is(footprint(), $before, 'reading the statistics views creates no DSM area');

# The other consumer, in one session with the idle module: it enables and
# disables timing, receives its records, and the module never registers.
my $s = $node->background_psql('postgres');
$s->query_safe(q(SELECT wt_set_interval_ns(1000000000000000)));
$s->query_safe(q(SELECT wt_enable(2048)));
$s->query_safe(q(SELECT wt_reset_seen()));
$s->query_safe(q(SELECT wt_record(wt_code(1), 1, 100)));
$s->query_safe(q(SELECT wt_record(wt_code(2), 2, 100)));
$s->query_safe(q(SELECT wt_drain()));
is( $s->query_safe(q(SELECT callbacks || '/' || records FROM wt_seen(1))),
	'1/2', "the other consumer receives its two records in the same session");
is( $s->query_safe(
		q(SELECT level || ' ' || registered || ' ' || timing_enabled || ' '
		         || hooks || ' ' || drains || ' ' || xact_callback
		  FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid())),
	'off false true 0 0 false',
	'timing is on for the other consumer; the module is not registered and saw nothing'
);
$s->query_safe(q(SELECT wt_disable()));
is( $s->query_safe(
		q(SELECT level || ' ' || registered || ' ' || timing_enabled || ' '
		         || hooks || ' ' || drains || ' ' || xact_callback
		  FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid())),
	'off false false 0 0 false',
	'after wt_disable() timing is off again and the module still has nothing');
is(footprint(), $before, 'the footprint is still unchanged');
$s->quit;

# The custom statistics kind exists only if capture was on when the library
# was loaded: asked of core's kind table, in builds that have the test entry
# point.
SKIP:
{
	skip 'test entry points exist only in assert-enabled builds', 1
	  unless check_pg_config('#define USE_ASSERT_CHECKING 1');

	$node->safe_psql('postgres',
		q(CREATE FUNCTION pwet_test_kind_registered() RETURNS bool
		  AS 'pg_wait_event_tracing', 'pwet_test_kind_registered' LANGUAGE C));
	is($node->safe_psql('postgres', 'SELECT pwet_test_kind_registered()'),
		'f', 'with capture off at start the custom statistics kind is not registered');
}

$node->stop;
done_testing();
