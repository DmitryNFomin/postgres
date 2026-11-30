# Copyright (c) 2026, PostgreSQL Global Development Group

# A failure while the consumer attaches its statistics storage.
#
# The consumer attaches the payload the first time the drain callback runs
# in a process.  That code runs at an interrupt hub, possibly in a process
# that cannot recover from an error (the startup process), so an error there
# must never escape the callback: it is reported with one LOG line, the
# process is turned off, and the statement that triggered the drain
# succeeds.  The injection point "pg-wait-event-tracing-attach" makes the
# attach fail.  Afterwards the capture setting must work again: the next SET
# reconciles at once, and the process records.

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
$node->safe_psql('postgres', 'CREATE EXTENSION test_wait_timing');

my $S = $node->background_psql('postgres');
my $STATE = q(SELECT level || ' ' || registered || ' ' || timing_enabled
	|| ' ' || pending || ' ' || reconcile_failed
	FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid());

$node->safe_psql('postgres',
	"SELECT injection_points_attach('$point', 'error')");

my $offset = -s $node->logfile;

# The SET registers the consumer and enables timing at once.  A drain, which
# is what attaches the payload and, with the injection point, fails, comes
# when the interval since enabling has passed, so on a slow machine it can
# come before the next statement; whether it has is not what is checked.
my $QUIET =
  'SELECT 1 FROM (SELECT wt_set_interval_ns(1000000000000000)) q WHERE false';
like($S->query_safe(
		"SET pg_wait_event_tracing.capture = stats \\; $STATE;"),
	qr/^stats true true /,
	'the SET registers the consumer and enables timing');

$S->query_safe('SELECT pg_sleep(0.01)');

# The reader delivers the buffered waits; the callback fails to attach.  The
# statement itself succeeds.
is($S->query_safe(
		q(SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid()))),
	'0', 'the statement that drained the buffer succeeds');

is($S->query_safe($STATE), 'off false false false true',
	'the process is at off, with the failure recorded');

my $log = slurp_file($node->logfile, $offset);
my @lines = $log =~ /(could not attach statistics storage[^\n]*)/g;
is(scalar(@lines), 1, 'exactly one LOG line was written');
like($lines[0] // '', qr/turned off in this process/,
	'...and it says the process is turned off');

# Statements keep working, and nothing is recorded or retried.
$S->query_safe('SELECT pg_sleep(0.01)');
is($S->query_safe(
		q(SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid()))),
	'0', 'later statements succeed and record nothing');
$log = slurp_file($node->logfile, $offset);
@lines = $log =~ /(could not attach statistics storage[^\n]*)/g;
is(scalar(@lines), 1, '...and no further LOG line appears');

# The failure must not wedge the lifecycle: the next SET reconciles at once,
# inside a transaction block where no commit can complete anything later.
$node->safe_psql('postgres', "SELECT injection_points_detach('$point')");
is($S->query_safe(
		"BEGIN; SET pg_wait_event_tracing.capture = stats; $STATE; COMMIT;"),
	'stats true true false false',
	'a SET after the failure reconciles synchronously and clears the failure');

# And the process now attaches and records.
$S->query_safe('SELECT pg_sleep(0.01)');
cmp_ok($S->query_safe(
		q(SELECT sum(calls) FROM pg_stat_get_wait_event_timing(pg_backend_pid())
		  WHERE wait_event = 'PgSleep')), '>=', 1,
	'after the SET the process records again');
$log = slurp_file($node->logfile, $offset);
@lines = $log =~ /(could not attach statistics storage[^\n]*)/g;
is(scalar(@lines), 1, 'no new failure was logged');

# A failed attach in a session that then goes off and on by itself.
$node->safe_psql('postgres',
	"SELECT injection_points_attach('$point', 'error')");
my $S2 = $node->background_psql('postgres');
$S2->query_safe("SET pg_wait_event_tracing.capture = stats; $QUIET;");
$S2->query_safe('SELECT pg_sleep(0.01)');
$S2->query_safe(
	q(SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid())));
is($S2->query_safe($STATE), 'off false false false true',
	'a second session fails the same way');
$S2->query_safe('SET pg_wait_event_tracing.capture = off');
is($S2->query_safe($STATE), 'off false false false false',
	'SET off clears the failure');
$S2->quit;
$node->safe_psql('postgres', "SELECT injection_points_detach('$point')");

# The same failure where the drain is served while the backend is idle.  With
# a drain interval of zero every wait that ends asks for a drain; the commit
# of the CREATE TABLE below ends a WAL write after the statement's last
# interrupt check, so the request is served when the backend goes back to
# reading its next command, with query cancel held off.  An error caught
# there must leave that hold-off count as it found it, or the next read of a
# command trips over it.
$node->safe_psql('postgres',
	"SELECT injection_points_attach('$point', 'error')");
my $S3 = $node->background_psql('postgres');
$S3->query_safe(
	'SET pg_wait_event_tracing.capture = stats; SELECT wt_set_interval_ns(0);'
);
$S3->query_safe('CREATE TABLE pwet_idle_drain (a int)');
is($S3->query_safe($STATE), 'off false false false true',
	'a failure served while idle turns the process off and the backend survives'
);
$S3->query_safe('DROP TABLE pwet_idle_drain');
$S3->quit;
$node->safe_psql('postgres', "SELECT injection_points_detach('$point')");

$S->quit;
$node->stop;
done_testing();
