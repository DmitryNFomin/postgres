# Copyright (c) 2026, PostgreSQL Global Development Group

# Coexistence with another consumer in the same process: core's own test
# module test_wait_timing, loaded in the session by CREATE EXTENSION.  Core
# documents drain callbacks as meant for one consumer per process; what the
# module does when it meets another one:
#
#  - another consumer that sets the context tag makes our records foreign: they
#    are accounted as stats, never reach the ring and produce no Idle;
#  - another consumer that disables timing stops ours too, and the process view
#    says so (timing_enabled = false); the module does not fight it;
#  - timing that another consumer enabled first is shared: it is not resized,
#    and our off unregisters without disabling it;
#  - a full consumer registry (eight) leaves our process at off with
#    reconcile_failed, one LOG line, and nothing left half done.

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
debug_parallel_query = off
autovacuum = off
));
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');
$node->safe_psql('postgres', 'CREATE EXTENSION test_wait_totals');
$node->safe_psql('postgres', 'CREATE EXTENSION test_wait_timing');

my $STATE = q(SELECT level || ' ' || registered || ' ' || timing_enabled
	|| ' ' || reconcile_failed FROM pg_wait_event_tracing_processes
	WHERE pid = pg_backend_pid());
my $PROC = q(SELECT procnumber FROM pg_wait_event_tracing_processes
	WHERE pid = pg_backend_pid());

# --- the other consumer's tag makes our records foreign
my $S = $node->background_psql('postgres');
$S->query_safe('SET pg_wait_event_tracing.capture = trace');
$S->query_safe('SELECT test_wait_totals_emit(2)');
my $proc = $S->query_safe($PROC);
my $in_ring = qq(SELECT count(*) FROM pg_get_wait_event_trace($proc)
	WHERE wait_event = 'TestWaitTotals');
is($S->query_safe($in_ring), '2', 'at trace our own waits are in the ring');

# the tag is overwritten and the waits run in the same statement: after it the
# next marker publishes ours again
$S->query_safe('SELECT wt_set_context(0), test_wait_totals_emit(3)');
is($S->query_safe($in_ring), '2',
	'waits tagged by someone else are not in the ring');
is($S->query_safe(
		q(SELECT calls FROM pg_stat_get_wait_event_timing(pg_backend_pid())
		  WHERE wait_event = 'TestWaitTotals')),
	'5', '...but they are accounted as stats');
$S->query_safe('SELECT test_wait_totals_emit(1)');
is($S->query_safe($in_ring), '3', 'the next statement restores our tag');

# --- the other consumer disables timing
$S->query_safe('SELECT wt_disable()');
is($S->query_safe($STATE), 'trace true false false',
	'wt_disable() stops our timing too, and the view says so');
is($S->query_safe('SELECT 1 + 1'), '2', 'statements still work');
$S->query_safe('SET pg_wait_event_tracing.capture = off');
is($S->query_safe($STATE), 'off false false false', 'our off works afterwards');
$S->quit;

# --- timing enabled by the other consumer first is shared and survives our off
my $T = $node->background_psql('postgres');
$T->query_safe('SELECT wt_enable(64)');
$T->query_safe('SET pg_wait_event_tracing.capture = stats');
is($T->query_safe($STATE), 'stats true true false',
	'we share the other consumer\'s buffer');
$T->query_safe('SET pg_wait_event_tracing.capture = off');
is($T->query_safe($STATE), 'off false true false',
	'our off leaves the buffer to its owner');
$T->query_safe('SELECT wt_disable()');
is($T->query_safe($STATE), 'off false false false', '...which disables it');
$T->quit;

# --- the registry is full
SKIP:
{
	skip 'test entry points exist only in assert-enabled builds', 3
	  unless check_pg_config('#define USE_ASSERT_CHECKING 1');

	$node->safe_psql('postgres', q(
		CREATE FUNCTION pwet_test_fill_registry(int) RETURNS void
			AS 'pg_wait_event_tracing', 'pwet_test_fill_registry'
			LANGUAGE C STRICT));
	my $F = $node->background_psql('postgres');
	my $offset = -s $node->logfile;

	$F->query_safe('SELECT pwet_test_fill_registry(8)');
	$F->query_safe('SET pg_wait_event_tracing.capture = stats');
	is($F->query_safe($STATE), 'off false false true',
		'registry full: the process stays off and the view says why');
	ok(slurp_file($node->logfile, $offset) =~
		  /could not change the capture level/,
		'...with one LOG line');
	is($F->query_safe('SELECT 1 + 1'), '2', '...and the session works');
	$F->quit;
}

$node->stop;
done_testing();
