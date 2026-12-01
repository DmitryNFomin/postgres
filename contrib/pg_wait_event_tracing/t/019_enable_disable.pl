# Copyright (c) 2026, PostgreSQL Global Development Group

# Enabling and disabling capture: the lifecycle state machine.
#
# The state of the calling session is read from the process view, which
# reports its live state: level, whether the consumer is registered,
# whether a local wait event buffer exists, the bitmask of installed hooks (127 at
# trace, 0 at stats and off) and
# whether a capture change is waiting for a safe point and whether the
# transaction callback is registered (always false after an off).  The server
# starts with capture off, so the module has no custom statistics kind here.
# What is covered:
#
#  - off, stats and trace round trips by SET, 100 times, and by configuration
#    reload, with the same state after every step and no hooks left behind;
#  - SET LOCAL followed by ROLLBACK or COMMIT, where the assign hook runs
#    with interrupts held and can only mark the change pending; it completes
#    at the next transaction end;
#  - SET LOCAL stats; COMMIT; SET stats: the second SET must leave the
#    session registered, both when the SET overtakes the pending "off" of the
#    commit (one query, nothing in between) and when the commit completed it
#    first;
#  - a connection made after a reload from off to stats captures from its
#    start-up transaction, one made after the reload back to off has no
#    transaction callback;
#  - a SET inside a transaction block takes effect at once, synchronously;
#  - an unhook that had to wait for depth 0 (off from trace inside a block)
#    completes at the next statement with the full off reconcile, so no
#    transaction callback is left (B1), and off and on again inside one
#    statement leaves nothing pending (M4);
#  - the memory of the session is stable across the round trips.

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
));
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');

my $S = $node->background_psql('postgres');

# level / registered / timing buffer / hooks / pending / failed
my $STATE = q(SELECT level || ' ' || registered || ' ' || timing_enabled
	|| ' ' || hooks || ' ' || pending || ' ' || reconcile_failed
	|| ' ' || xact_callback
	FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid());
my $OFF = 'off false false 0 false false false';
my $STATS = 'stats true true 0 false false true';
my $TRACE = 'trace true true 127 false false true';

sub state { return $S->query_safe($STATE); }

is(state(), $OFF, 'a fresh session is off');

$S->query_safe('SET pg_wait_event_tracing.capture = stats');
is(state(), $STATS, 'SET stats registers and enables timing at once');
$S->query_safe('SET pg_wait_event_tracing.capture = trace');
is(state(), $TRACE, 'SET trace registers, enables timing and installs the seven statement hooks');
$S->query_safe('SET pg_wait_event_tracing.capture = stats');
is(state(), $STATS, 'trace to stats keeps the registration and removes the hooks');
$S->query_safe('SET pg_wait_event_tracing.capture = off');
is(state(), $OFF, 'SET off unregisters and disables timing');
$S->query_safe('SET pg_wait_event_tracing.capture = off');
is(state(), $OFF, 'off to off is a no-op');

# Memory of the session around the round trips: warm up once, then compare
# the total of the memory contexts after 100 round trips.
sub context_bytes
{
	return $S->query_safe(
		q(SELECT sum(total_bytes) FROM pg_backend_memory_contexts));
}
$S->query_safe(
	q(SET pg_wait_event_tracing.capture = stats;
	  SELECT pg_sleep(0.001);
	  SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid());
	  SET pg_wait_event_tracing.capture = off;));
my $mem_before = context_bytes();

# 100 round trips; the state after every step is compared with the expected
# one in a single pass.
my $steps = '';
my $expect = '';
foreach my $i (1 .. 100)
{
	my $level = ('stats', 'trace')[ $i % 2 ];
	$steps .= "SET pg_wait_event_tracing.capture = $level;\n$STATE;\n"
	  . "SET pg_wait_event_tracing.capture = off;\n$STATE;\n";
	$expect .= ($level eq 'stats' ? $STATS : $TRACE) . "\n$OFF\n";
}
chomp $expect;
my $got = $S->query_safe($steps);
is($got, $expect, '100 SET round trips: state right after every step');

my $mem_after = context_bytes();
cmp_ok($mem_after - $mem_before, '<', 16 * 1024,
	"memory contexts are stable across the round trips ($mem_before -> $mem_after)"
);

# A note on how the pending states below are observed: BackgroundPsql ends
# every query with an empty statement, and an empty statement is a
# transaction of its own whose PRE_COMMIT would complete a pending change.
# So each scenario is sent as one query whose last statement is the state
# read; the statements of a query are sent one at a time, without an empty
# one in between.

# SET LOCAL then ROLLBACK: the revert at abort runs the assign hook with
# interrupts held, so it is only marked pending; the end of the next
# statement completes it.
my $pending_stats = 'stats true true 0 true false true';
is($S->query_safe(
	"BEGIN; SET LOCAL pg_wait_event_tracing.capture = stats; $STATE; ROLLBACK; $STATE;"),
	"$STATS\n$pending_stats",
	'SET LOCAL stats takes effect at once; after ROLLBACK the change to off is pending'
);
is(state(), $OFF, '...and completes at the end of the next statement');

# SET LOCAL then COMMIT: same.
is($S->query_safe(
	"BEGIN; SET LOCAL pg_wait_event_tracing.capture = trace; $STATE; COMMIT; $STATE;"),
	"$TRACE\ntrace true true 127 true false true",
	'SET LOCAL trace takes effect at once; after COMMIT the change to off is pending'
);
is(state(), $OFF, '...and completes at the end of the next statement');

# The regression case of the simplified off path: the pending "off" of the
# commit is overtaken by a SET to the very level the session had inside the
# block, before anything could complete it.  Nothing may sit between the
# COMMIT and the SET: a statement of its own would run a PRE_COMMIT and
# complete the pending "off" first.  The SET then runs its assign hook at a
# safe point in its own transaction, before that transaction's PRE_COMMIT,
# while the commit's revert to off is still pending.  The session must end up
# registered and enabled, with nothing pending.
is($S->query_safe(
	"BEGIN; SET LOCAL pg_wait_event_tracing.capture = stats; COMMIT; SET pg_wait_event_tracing.capture = stats; $STATE;"),
	$STATS,
	'SET LOCAL stats; COMMIT; SET stats leaves the session registered');
$S->query_safe('SET pg_wait_event_tracing.capture = off');
is(state(), $OFF, '...and a SET off then turns it off');

# The same with the pending change completed in between.
$S->query_safe(
	'BEGIN; SET LOCAL pg_wait_event_tracing.capture = stats; COMMIT;');
$S->query_safe('SET pg_wait_event_tracing.capture = stats');
is(state(), $STATS,
	'...and also when the commit completed the pending change first');
$S->query_safe('SET pg_wait_event_tracing.capture = off');

# From stats: SET LOCAL off unregisters inside the block, and the revert
# at commit is pending in the other direction.
$S->query_safe('SET pg_wait_event_tracing.capture = stats');
is($S->query_safe(
	"BEGIN; SET LOCAL pg_wait_event_tracing.capture = off; $STATE; COMMIT; $STATE;"),
	"$OFF\noff false false 0 true false true",
	'SET LOCAL off inside a block switches off; the revert to stats is pending after COMMIT'
);
is(state(), $STATS, '...and completes at the end of the next statement');
$S->query_safe('RESET pg_wait_event_tracing.capture');
is(state(), $OFF, 'RESET returns to the default');

# A failed transaction: the SET inside it is undone by the abort.  This
# needs a session that survives the error.
my $F = $node->background_psql('postgres', on_error_stop => 0);
$F->query_safe('SET pg_wait_event_tracing.capture = stats');
$F->query('BEGIN; SET pg_wait_event_tracing.capture = off; SELECT 1/0;');
like($F->{stderr}, qr/division by zero/, 'the transaction failed');
is($F->query("ROLLBACK; $STATE;"), 'off false false 0 true false true',
	'after the abort the restore of stats is pending');
is($F->query($STATE), $STATS,
	'a SET undone by an abort restores the previous level');
$F->quit;

# Savepoints are the same kind of path.
is($S->query_safe(
	"BEGIN; SAVEPOINT a; SET LOCAL pg_wait_event_tracing.capture = stats; ROLLBACK TO a; $STATE; COMMIT;"),
	$pending_stats,
	'ROLLBACK TO SAVEPOINT of a SET LOCAL leaves the revert pending');
is(state(), $OFF, '...and the commit completed it');

# A deferred unhook completed by the next statement (B1).  SET off from trace
# runs inside our own ProcessUtility frame, so the unhook of the hooks waits;
# the next statement of the block completes it with the full reconcile, which
# also removes the transaction callback.  Without that the callback would stay
# registered at off, a cost in every later transaction of the session.
$S->query_safe('SET pg_wait_event_tracing.capture = trace');
is($S->query_safe(
	"BEGIN; SET pg_wait_event_tracing.capture = off; SELECT 1; COMMIT; $STATE;"),
	"1\n$OFF",
	'SET trace; BEGIN; SET off; SELECT 1; COMMIT: no hooks, nothing pending, no transaction callback'
);
is(state(), $OFF, '...and the same after one more statement');
is($S->query_safe(
	"BEGIN; SET pg_wait_event_tracing.capture = off; COMMIT; $STATE;"),
	$OFF, 'off to off in a block leaves the same state');

# SET off from trace as the last statement of a block: nothing parses in
# between, so the trace transaction callback's PRE_COMMIT completes the
# unhook, and unregisters itself.
$S->query_safe('SET pg_wait_event_tracing.capture = trace');
is($S->query_safe(
	"BEGIN; SET pg_wait_event_tracing.capture = off; COMMIT; $STATE;"),
	$OFF, 'SET off as the last statement of a block: the commit completes the unhook');
is(state(), $OFF, '...and the state stays that');

# Off and on again inside one statement (M4): the unhook that the off had to
# defer is not needed any more, and nothing is left pending for the commit.
$node->safe_psql('postgres', q(
CREATE FUNCTION pwet_019_offon() RETURNS int LANGUAGE plpgsql AS $body$
BEGIN
    PERFORM set_config('pg_wait_event_tracing.capture', 'off', false);
    PERFORM set_config('pg_wait_event_tracing.capture', 'trace', false);
    RETURN 1;
END
$body$));
$S->query_safe('SET pg_wait_event_tracing.capture = trace');
is($S->query_safe("SELECT pwet_019_offon(); $STATE;"),
	"1\n$TRACE",
	'off and on inside one statement: hooks installed, nothing pending');
is(state(), $TRACE, '...and at the next commit no reconcile is pending');
$S->query_safe('RESET pg_wait_event_tracing.capture');
is(state(), $OFF, '...and a RESET then leaves nothing behind');

# Reload round trips.  A backend processes a configuration reload when its
# next command arrives, so each step polls its own state until the level
# shows (node->poll_query_until would ask a different connection).
sub wait_level
{
	my ($want) = @_;
	my $got = '';
	for (my $i = 0; $i < 20 * $PostgreSQL::Test::Utils::timeout_default; $i++)
	{
		$got = state();
		return $got if $got eq $want;
		usleep(50_000);
	}
	return $got;
}
foreach my $i (1 .. 20)
{
	$node->safe_psql('postgres',
		"ALTER SYSTEM SET pg_wait_event_tracing.capture = 'stats'; SELECT pg_reload_conf();"
	);
	is(wait_level($STATS), $STATS, "reload to stats, round trip $i")
	  if $i <= 2 || $i == 20;
	wait_level($STATS);
	$node->safe_psql('postgres',
		"ALTER SYSTEM SET pg_wait_event_tracing.capture = 'off'; SELECT pg_reload_conf();"
	);
	is(wait_level($OFF), $OFF, "reload to off, round trip $i")
	  if $i <= 2 || $i == 20;
	wait_level($OFF);
}
$node->safe_psql('postgres', 'ALTER SYSTEM RESET pg_wait_event_tracing.capture');
$node->reload;

# A connection made after the postmaster applied a reload.  The server was
# started with capture off, so there is no start hook for a new process: the
# postmaster registers the transaction callback when the setting is changed
# to a level that is on, the forked backend inherits it with the pending
# change, and completes the change in the commit of its start-up
# transaction, before its first statement runs.  After the reload back to
# off the postmaster removes the callback again, so a new connection has none.
# Each probe is a new connection; the first one that sees the new setting
# must already be in the new state.
my $NEWSTATE = q(SELECT current_setting('pg_wait_event_tracing.capture')
	|| ' ' || level || ' ' || registered || ' ' || timing_enabled
	|| ' ' || pending || ' ' || xact_callback || ' ' || hooks
	FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid());
sub first_connection_seeing
{
	my ($setting) = @_;
	my $got = '';
	for (my $i = 0; $i < 20 * $PostgreSQL::Test::Utils::timeout_default; $i++)
	{
		$got = $node->safe_psql('postgres', $NEWSTATE);
		return $got if $got =~ /^$setting /;
		usleep(50_000);
	}
	return $got;
}
$node->safe_psql('postgres',
	"ALTER SYSTEM SET pg_wait_event_tracing.capture = 'stats'; SELECT pg_reload_conf();");
is(first_connection_seeing('stats'), 'stats stats true true false true 0',
	'a new connection after a reload to stats is capturing before its first statement');
is($node->safe_psql('postgres',
		"SELECT pg_sleep(0.01) \\gset\n"
		  . "SELECT sum(calls) >= 1 FROM pg_stat_get_wait_event_timing(pg_backend_pid())"
		  . " WHERE wait_event = 'PgSleep'"),
	't', '...and records its waits');

# The same at trace: the hooks are installed by the start-up reconcile of the
# new process, not by anything in the postmaster (a hook set there would be
# inherited by every child as a per-statement cost at off).
$node->safe_psql('postgres',
	"ALTER SYSTEM SET pg_wait_event_tracing.capture = 'trace'; SELECT pg_reload_conf();");
is(first_connection_seeing('trace'), 'trace trace true true false true 127',
	'a new connection after a reload to trace has all seven hooks before its first statement');
$node->safe_psql('postgres',
	"ALTER SYSTEM SET pg_wait_event_tracing.capture = 'off'; SELECT pg_reload_conf();");
is(first_connection_seeing('off'), 'off off false false false false 0',
	'a new connection after the reload back to off has nothing registered, no callback');
$node->safe_psql('postgres', 'ALTER SYSTEM RESET pg_wait_event_tracing.capture');
$node->reload;

# Statistics are exact across a level change: waits recorded before the
# switch to off are kept in the counters of the session until the payload
# is released with it, and a new episode starts from zero.
$S->query_safe('SET pg_wait_event_tracing.capture = stats');
$S->query_safe('SELECT pg_sleep(0.01)');
cmp_ok($S->query_safe(
		q(SELECT sum(calls) FROM pg_stat_get_wait_event_timing(pg_backend_pid())
		  WHERE wait_event = 'PgSleep')), '>=', 1,
	'a stats episode records its waits');
$S->query_safe('SET pg_wait_event_tracing.capture = off');
is($S->query_safe(
		q(SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid()))),
	'0', 'the payload is released with the episode');
$S->query_safe('SET pg_wait_event_tracing.capture = stats');
is($S->query_safe(
		q(SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid())
		  WHERE wait_event = 'PgSleep')),
	'0', 'the next episode starts from zero');

# The waits of test_wait_totals arrive in the consumer, exactly: seven pairs
# of its dedicated event are seven calls, whatever else the session waits on.
$node->safe_psql('postgres', 'CREATE EXTENSION test_wait_totals');
$S->query_safe('SELECT test_wait_totals_emit(7)');
is($S->query_safe(
		q(SELECT calls FROM pg_stat_get_wait_event_timing(pg_backend_pid())
		  WHERE wait_event = 'TestWaitTotals')),
	'7', 'seven emitted waits are seven calls of their event');

# Trace episodes.  Records of waits that started at stats are accounted as
# stats and never reach the ring, even when they are drained after the switch;
# trace to stats releases the ring; the queue of markers is gone with it, and
# markers_dropped stays 0 in the ordinary case.
my $PROC = q(SELECT procnumber FROM pg_wait_event_tracing_processes
	WHERE pid = pg_backend_pid());
$S->query_safe('SET pg_wait_event_tracing.capture = stats');
$S->query_safe('SELECT test_wait_totals_emit(5)');
$S->query_safe('SET pg_wait_event_tracing.capture = trace');
$S->query_safe('SELECT test_wait_totals_emit(2)');
my $proc = $S->query_safe($PROC);
is($S->query_safe(
		qq(SELECT count(*) FROM pg_get_wait_event_trace($proc)
		  WHERE wait_event = 'TestWaitTotals')),
	'2', 'only the waits that started at trace are in the ring');
is($S->query_safe(
		q(SELECT calls FROM pg_stat_get_wait_event_timing(pg_backend_pid())
		  WHERE wait_event = 'TestWaitTotals')),
	'14', '...while the statistics have all fourteen (7 emitted earlier, 5, 2)');
$S->query_safe('SET pg_wait_event_tracing.capture = stats');
is($S->query_safe(qq(SELECT count(*) FROM pg_get_wait_event_trace($proc))),
	'0', 'trace to stats releases the ring');
$S->query_safe('SET pg_wait_event_tracing.capture = trace');
$S->query_safe('SELECT test_wait_totals_emit(1)');
is($S->query_safe(
		qq(SELECT count(*) FROM pg_get_wait_event_trace($proc)
		  WHERE wait_event = 'TestWaitTotals')),
	'1', 'a new trace episode starts with a new ring');
is($S->query_safe(q(SELECT markers_dropped FROM pg_wait_event_tracing_processes
	WHERE pid = pg_backend_pid())), '0', 'no marker was dropped');
$S->query_safe('SET pg_wait_event_tracing.capture = off');

# trace_buffer_records: the capacity at trace; the range is enforced.
is($node->safe_psql('postgres', 'SHOW pg_wait_event_tracing.trace_buffer_records'),
	'2048', 'trace_buffer_records defaults to the core capacity');
my ($ret, $stdout, $stderr) = $node->psql('postgres',
	'ALTER SYSTEM SET pg_wait_event_tracing.trace_buffer_records = 8');
isnt($ret, 0, 'a capacity below the core minimum is rejected');

$S->quit;

ok(!$node->log_contains(qr/could not change the capture level/),
	'no reconcile failed during the whole test');
ok(!$node->log_contains(qr/TRAP|server process .* was terminated/),
	'no crash');

$node->stop;
done_testing();
