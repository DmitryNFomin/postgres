# Copyright (c) 2026, PostgreSQL Global Development Group

# pg_wait_event_tracing: statement hooks are installed lazily, per process,
# by the reconcile that enters the trace level, and removed again when the
# process leaves it, if our function is still the head of each chain.  The
# process view reports the bitmask of installed hooks (seven bits: parse,
# planner, ExecutorStart/Run/Finish/End, ProcessUtility).  What is covered:
#
#  - a process that never enables capture has no hook, no registered
#    consumer and no local wait buffer, and no row in the statistics;
#  - stats installs no statement hook, trace installs all seven;
#  - trace to stats and trace to off remove them (the per-statement cost of
#    a session back at stats or off is none);
#  - a module that chains on top of ours after the trace episode started
#    (auto_explain's ExecutorStart/Run/Finish/End) keeps those four of ours
#    installed and inert, the other three are removed, and a later trace
#    episode reinstalls only the three;
#  - a cluster-wide reload to trace installs the hooks in a running session
#    at its next safe point, and a connection made after the reload does so
#    from its start-up transaction (here polled, so it may also have been
#    made before the postmaster applied the reload; 019 checks the strict
#    case);
#  - a SET ... = off run inside a function that a traced statement is
#    executing leaves the unhook pending until no frame of ours is on the
#    stack.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', qq(
shared_preload_libraries = 'pg_wait_event_tracing'
debug_parallel_query = off
autovacuum = off
));
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');

my $HOOKS = q(SELECT hooks FROM pg_wait_event_tracing_processes
	WHERE pid = pg_backend_pid());
my $VIEW = q(SELECT level || ' ' || registered || ' ' || timing_enabled
	|| ' ' || hooks FROM pg_wait_event_tracing_processes
	WHERE pid = pg_backend_pid());

my $a = $node->background_psql('postgres');
my $b = $node->background_psql('postgres');
my $a_pid = $a->query_safe('SELECT pg_backend_pid();');
my $b_pid = $b->query_safe('SELECT pg_backend_pid();');

# A process that never enabled capture.
is($b->query_safe($VIEW), 'off false false 0',
	'session B, capture never on: no consumer, no buffer, no hook');
is($b->query_safe('SELECT pg_wait_event_tracing_hooks_installed();'),
	'f', 'session B has no statement hook');

# Stats: no statement hook.
$a->query_safe('SET pg_wait_event_tracing.capture = stats;');
$a->query_safe('SELECT pg_sleep(0.01);');
is($a->query_safe($VIEW), 'stats true true 0',
	'stats: consumer and buffer, no statement hook');
is( $node->safe_psql(
		'postgres',
		"SELECT count(*) > 0 FROM pg_stat_wait_event_timing WHERE pid = $a_pid;"
	),
	't',
	'session A has rows in pg_stat_wait_event_timing');
is( $node->safe_psql(
		'postgres',
		"SELECT count(*) FROM pg_stat_wait_event_timing WHERE pid = $b_pid;"
	),
	'0',
	'session B has no rows in pg_stat_wait_event_timing');

# Trace: all seven.
$a->query_safe('SET pg_wait_event_tracing.capture = trace;');
is($a->query_safe($HOOKS), '127', 'trace installs all seven hooks');
is($a->query_safe('SELECT pg_wait_event_tracing_hooks_installed();'),
	't', 'hooks_installed() says so');

# trace -> stats: removed.
$a->query_safe('SET pg_wait_event_tracing.capture = stats;');
is($a->query_safe($HOOKS), '0', 'trace to stats removes the hooks');

# trace -> off: removed.
$a->query_safe('SET pg_wait_event_tracing.capture = trace;');
is($a->query_safe($HOOKS), '127', 'trace again: all seven');
$a->query_safe('SET pg_wait_event_tracing.capture = off;');
is($a->query_safe($VIEW), 'off false false 0',
	'trace to off removes the hooks and everything else');

# Another module chains on top of ours: its four executor hooks sit above
# ours, which therefore stay installed and inert; planner, parse and
# ProcessUtility are still the head and go.  Bits: ExecutorStart 4, Run 8,
# Finish 16, End 32 = 60.
$a->query_safe('SET pg_wait_event_tracing.capture = trace;');
$a->query_safe(q(LOAD 'auto_explain';));
$a->query_safe('SET pg_wait_event_tracing.capture = off;');
is($a->query_safe($HOOKS), '60',
	'hooks that another module chained on top of stay, the others go');
is($a->query_safe($VIEW), 'off false false 60',
	'the session is otherwise off');
# The statements it runs meanwhile still work through the inert hooks.
is($a->query_safe('SELECT 1 + 1;'), '2', 'inert hooks pass statements through');
$a->query_safe('SET pg_wait_event_tracing.capture = trace;');
is($a->query_safe($HOOKS), '127',
	'the next trace episode installs only the three that are missing');
$a->query_safe('SET pg_wait_event_tracing.capture = off;');

# SET off inside a function run by a traced statement: our frames are on the
# stack, so the unhook stays pending until the statement is over.
$b->query_safe('SET pg_wait_event_tracing.capture = trace;');
$b->query_safe(q(
CREATE FUNCTION pg_temp.off_inside() RETURNS text LANGUAGE plpgsql AS $$
BEGIN
	SET pg_wait_event_tracing.capture = off;
	RETURN (SELECT hooks::text FROM pg_wait_event_tracing_processes
			WHERE pid = pg_backend_pid());
END $$;));
is($b->query_safe('SELECT pg_temp.off_inside();'), '127',
	'SET off inside a traced statement: hooks stay while its frames exist');
is($b->query_safe($HOOKS), '0',
	'the next statement completes the unhook');

# (B's own SET has priority over the configuration file: put it back.)
$b->query_safe('RESET pg_wait_event_tracing.capture');
# A cluster-wide reload to trace reaches a running session at its next safe
# point, and a connection made afterwards installs from its start-up
# transaction.
$node->safe_psql(
	'postgres', q(
	ALTER SYSTEM SET pg_wait_event_tracing.capture = 'trace';
	SELECT pg_reload_conf();
));
my $b_hooks = '0';
for (my $attempts = 0;
	$attempts < 10 * $PostgreSQL::Test::Utils::timeout_default;
	$attempts++)
{
	$b_hooks = $b->query_safe($HOOKS);
	last if $b_hooks eq '127';
	usleep(100_000);
}
is($b_hooks, '127', 'a running session installs its hooks after a reload to trace');

my $c = $node->background_psql('postgres');
my $c_state = '';
for (my $attempts = 0;
	$attempts < 10 * $PostgreSQL::Test::Utils::timeout_default;
	$attempts++)
{
	$c_state = $c->query_safe($VIEW);
	last if $c_state eq 'trace true true 127';
	usleep(100_000);
}
is($c_state, 'trace true true 127',
	'a connection opened around the reload ends up at trace with its hooks (019 checks that one made after the postmaster applied it has them before its first statement)');

$node->safe_psql(
	'postgres', q(
	ALTER SYSTEM RESET pg_wait_event_tracing.capture;
	SELECT pg_reload_conf();
));
my $c_off = '';
for (my $attempts = 0;
	$attempts < 10 * $PostgreSQL::Test::Utils::timeout_default;
	$attempts++)
{
	$c_off = $c->query_safe($VIEW);
	last if $c_off eq 'off false false 0';
	usleep(100_000);
}
is($c_off, 'off false false 0', 'a reload back to off removes them again');

$a->quit;
$b->quit;
$c->quit;
$node->stop;

done_testing();
