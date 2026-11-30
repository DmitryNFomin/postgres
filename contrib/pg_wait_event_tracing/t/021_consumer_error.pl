# Copyright (c) 2026, PostgreSQL Global Development Group

# A failure while capture is switched on: attaching the statistics storage.
#
# Reconcile attaches the payload (the DSA allocation) when it turns capture
# on, so a failure is handled where errors are handled and in every process
# type: the process goes to off synchronously, with one LOG line and the
# failure visible in the process view (reconcile_failed), and nothing is left
# half done -- no registered consumer, no timing buffer, no transaction
# callback, so no "enabled but dropping" state can last.  The injection point
# "pg-wait-event-tracing-attach" makes the attach fail.  Afterwards the
# capture setting must work again: in a backend the next SET reconciles at
# once, and in an auxiliary process the next change of the setting by a
# reload does.
#
# The drain callback is throw-free and has no error path of its own; the
# hold-off regression case of the callback (an error caught while an idle
# backend reads its next command with query cancel held off) belongs to the
# drain-error injection point of the statement-hook commit.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => 'Injection points not supported by this build'
  unless $ENV{enable_injection_points} eq 'yes';

my $point = 'pg-wait-event-tracing-attach';

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', qq(
shared_preload_libraries = 'pg_wait_event_tracing'
debug_parallel_query = off
));
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');
$node->safe_psql('postgres', 'CREATE EXTENSION injection_points');

my $S = $node->background_psql('postgres');
my $STATE = q(SELECT level || ' ' || registered || ' ' || timing_enabled
	|| ' ' || pending || ' ' || reconcile_failed || ' ' || xact_callback
	FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid());
my $FAILED = 'off false false false true false';

# Failure lines of the log since $offset; with $not_backends only those of
# server processes that are not client backends (a connection made while the
# injection point is attached inherits the change and fails at its own start
# too, which is expected and not what the auxiliary-process case counts).
sub failures
{
	my ($offset, $not_backends) = @_;
	my $log = slurp_file($node->logfile, $offset);
	my @lines = grep { /could not change the capture level[^\n]*attach/ }
	  split(/\n/, $log);
	@lines = grep { !/ client backend\[/ } @lines if $not_backends;
	return scalar(@lines);
}

# ---------------------------------------------------------------------
# A backend
# ---------------------------------------------------------------------
$node->safe_psql('postgres',
	"SELECT injection_points_attach('$point', 'error')");

my $offset = -s $node->logfile;

# The SET itself succeeds, and the process is at off at once.
is($S->query_safe(
		"SET pg_wait_event_tracing.capture = stats \\; $STATE;"),
	$FAILED,
	'a failed attach turns the process off synchronously, with the failure recorded'
);
is(failures($offset), 1, 'exactly one LOG line was written');
like(slurp_file($node->logfile, $offset),
	qr/capture is turned off in this process/,
	'...and it says the process is turned off');

# Statements keep working, and nothing is recorded or retried.
$S->query_safe('SELECT pg_sleep(0.01)');
is($S->query_safe(
		q(SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid()))),
	'0', 'later statements succeed and record nothing');
is($S->query_safe($STATE), $FAILED, '...and the state is unchanged');
is(failures($offset), 1, '...and no further LOG line appears');

# The failure must not wedge the lifecycle: the next SET reconciles at once,
# inside a transaction block where no commit can complete anything later.
$node->safe_psql('postgres', "SELECT injection_points_detach('$point')");
is($S->query_safe(
		"BEGIN; SET pg_wait_event_tracing.capture = stats; $STATE; COMMIT;"),
	'stats true true false false true',
	'a SET after the failure reconciles synchronously and clears the failure');

# And the process now records.
$S->query_safe('SELECT pg_sleep(0.01)');
cmp_ok($S->query_safe(
		q(SELECT sum(calls) FROM pg_stat_get_wait_event_timing(pg_backend_pid())
		  WHERE wait_event = 'PgSleep')), '>=', 1,
	'after the SET the process records again');
is(failures($offset), 1, 'no new failure was logged');

# A second session fails the same way, and SET off clears the failure.
$node->safe_psql('postgres',
	"SELECT injection_points_attach('$point', 'error')");
my $S2 = $node->background_psql('postgres');
$S2->query_safe('SET pg_wait_event_tracing.capture = stats');
is($S2->query_safe($STATE), $FAILED, 'a second session fails the same way');
$S2->query_safe('SET pg_wait_event_tracing.capture = off');
is($S2->query_safe($STATE), 'off false false false false false',
	'SET off clears the failure');
$S2->quit;
$node->safe_psql('postgres', "SELECT injection_points_detach('$point')");
$S->query_safe('SET pg_wait_event_tracing.capture = off');

# ---------------------------------------------------------------------
# An auxiliary process, through a reload: it has no statement, no commit
# and no module call that could complete anything later, so the attach
# failure must leave it at off by itself.
# ---------------------------------------------------------------------
my $aux = q('checkpointer', 'walwriter', 'background writer');
sub aux_state
{
	my ($registered, $level, $failed) = @_;
	return "SELECT count(*) = 3 AND bool_and("
	  . "registered = $registered AND timing_enabled = $registered "
	  . "AND level = '$level' AND reconcile_failed = $failed "
	  . "AND xact_callback = $registered AND NOT pending) "
	  . "FROM pg_wait_event_tracing_processes "
	  . "WHERE backend_type IN ($aux)";
}

$node->safe_psql('postgres',
	"SELECT injection_points_attach('$point', 'error')");
$offset = -s $node->logfile;
$node->safe_psql(
	'postgres', q(
	ALTER SYSTEM SET pg_wait_event_tracing.capture = 'stats';
	SELECT pg_reload_conf();
));
ok( $node->poll_query_until('postgres', aux_state('false', 'off', 'true')),
	'checkpointer, walwriter and background writer are at off with the failure recorded'
);
cmp_ok(failures($offset, 1), '>=', 3,
	'each of them logged the failure');

# Not "enabled but dropping": no auxiliary process has timing or a consumer,
# and nothing is pending that could retry or log again.
is( $node->safe_psql(
		'postgres', q(
		SELECT count(*) FROM pg_wait_event_tracing_processes
		WHERE backend_type IN ('checkpointer', 'walwriter', 'background writer')
		  AND (timing_enabled OR registered OR pending OR hooks <> 0)
	)),
	'0', 'no auxiliary process is left enabled, registered or pending');

# Other processes (I/O workers, launchers) fail at their own pace after the
# three above; let the count settle before looking for retries.
$node->safe_psql('postgres', 'CHECKPOINT');
sleep(1);
my $logged = failures($offset, 1);
$node->safe_psql('postgres', 'CHECKPOINT');
sleep(1);
is(failures($offset, 1), $logged,
	'...and nothing is retried or logged again');

# The next change of the setting reconciles again and now succeeds.
$node->safe_psql('postgres', "SELECT injection_points_detach('$point')");
$node->safe_psql(
	'postgres', q(
	ALTER SYSTEM SET pg_wait_event_tracing.capture = 'trace';
	SELECT pg_reload_conf();
));
ok( $node->poll_query_until('postgres', aux_state('true', 'trace', 'false')),
	'a reload that changes the setting clears the failure and enables them');

$node->safe_psql(
	'postgres', q(
	ALTER SYSTEM RESET pg_wait_event_tracing.capture;
	SELECT pg_reload_conf();
));
ok( $node->poll_query_until('postgres', aux_state('false', 'off', 'false')),
	'and a reload back to off disables them again');

$S->quit;
$node->stop;
done_testing();
