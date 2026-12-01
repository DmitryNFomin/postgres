# Copyright (c) 2026, PostgreSQL Global Development Group

# Idle and IdleInTransaction after subtransaction events, at trace.  The
# Idle marker is synthesized when the idle period ends, from the context tag
# the last marker left; a subtransaction event after that marker changes the
# tag through the trace-level subtransaction callback:
#
#  (a) a statement that failed inside a savepoint, then ROLLBACK TO: the
#      subtransaction is restarted by finish_xact_command() after the UtilityEnd
#      was written, so the callback's START_SUB sets IN_XACT again:
#      IdleInTransaction
#  (b) RELEASE SAVEPOINT: COMMIT_SUB sets IN_XACT (IsTransactionState() is
#      false there although the parent is in progress): IdleInTransaction
#  (c) ROLLBACK TO in a healthy subtransaction: IdleInTransaction
#  (d) BEGIN; SAVEPOINT; SELECT 1/0; then idle with no rollback: the statement
#      never reached ExecutorEnd, PostgresMain() aborted only the
#      subtransaction, and ABORT_SUB with no frame of ours on the stack ends
#      the statement (AFTER_STATEMENT) and clears IN_XACT: Idle (an aborted
#      block counts as idle, as it did before)
#
# Each step is its own message, so the backend really waits for input between
# them; the session reads its own ring, which delivers what it has buffered
# first.  The statements are sent with query_until(), which adds nothing to
# the statements sent (query() would append an empty query).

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
));
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');

my $S = $node->background_psql('postgres', on_error_stop => 0);
$S->query_safe('SET pg_wait_event_tracing.capture = trace');

my $pid = $S->query_safe('SELECT pg_backend_pid()');

my $done = 0;

# An Idle or IdleInTransaction marker is written only when the backend really
# blocks in ClientRead.  If the next statement is already in the socket when
# the backend goes to read it, there is no wait and no marker, so a step waits
# until the backend is blocked in ClientRead before the next one is sent.
# Same condition as idle_condition() in 012_trace_markers.pl.
sub wait_client_read
{
	$node->poll_query_until(
		'postgres', qq(
		SELECT wait_event = 'ClientRead'
			   AND state IN ('idle', 'idle in transaction', 'idle in transaction (aborted)')
		FROM pg_stat_activity WHERE pid = $pid;
	)) or die "backend $pid did not return to ClientRead";
}

# send one statement as its own message and wait for it to finish
sub step
{
	my ($sql) = @_;
	my $token = 'pwet_step_' . ++$done;

	$S->{stderr} = '';
	$S->query_until(qr/^$token\r?$/m, "$sql\n\\echo $token\n");
	wait_client_read();
}

# The kind of the idle period that ended with the QueryStart before the last
# one: the last statement of the case is the sentinel (ROLLBACK in a transaction
# block, SELECT 1 otherwise), the last QueryStart is the read itself.
my $LAST_IDLE = q(
WITH t AS (SELECT seq, wait_event FROM pg_backend_wait_event_trace
			WHERE wait_event_type = 'Query'),
	 q AS (SELECT seq FROM t WHERE wait_event = 'QueryStart'
			ORDER BY seq DESC OFFSET 1 LIMIT 1)
SELECT wait_event FROM t
WHERE wait_event IN ('Idle', 'IdleInTransaction') AND seq < (SELECT seq FROM q)
ORDER BY seq DESC LIMIT 1);

sub idle_kind_after
{
	my ($sentinel, @steps) = @_;

	step($_) for @steps;
	step($sentinel);
	return $S->query_safe($LAST_IDLE);
}

is(idle_kind_after('ROLLBACK;', 'BEGIN;', 'SAVEPOINT s;', 'SELECT 1/0;', 'ROLLBACK TO s;'),
	'IdleInTransaction', '(a) ROLLBACK TO after a failed statement');
is(idle_kind_after('ROLLBACK;', 'BEGIN;', 'SAVEPOINT s;', 'SELECT 1;', 'RELEASE s;'),
	'IdleInTransaction', '(b) RELEASE SAVEPOINT');
is(idle_kind_after('ROLLBACK;', 'BEGIN;', 'SAVEPOINT s;', 'SELECT 1;', 'ROLLBACK TO s;'),
	'IdleInTransaction', '(c) ROLLBACK TO in a healthy subtransaction');
is(idle_kind_after('ROLLBACK;', 'BEGIN;', 'SAVEPOINT s1;', 'SELECT 1/0;'),
	'Idle', '(d) a failed statement in a savepoint, then idle: Idle');

# the plain cases around them, for contrast
is(idle_kind_after('ROLLBACK;', 'BEGIN;', 'SELECT 1;'),
	'IdleInTransaction', 'an open transaction block: IdleInTransaction');
is(idle_kind_after('SELECT 1;', 'SELECT 1;'), 'Idle', 'autocommit: Idle');

# A failed statement inside a PL/pgSQL EXCEPTION block at top level leaves the
# enclosing statement's hooks on the stack: the statement is not over and the
# bit is left alone; the idle after the whole statement is still Idle.
$node->safe_psql('postgres', q(
CREATE FUNCTION pwet_exc() RETURNS int LANGUAGE plpgsql AS $$
BEGIN
	BEGIN
		PERFORM 1 / (SELECT 0);
	EXCEPTION WHEN division_by_zero THEN NULL;
	END;
	RETURN 1;
END $$));
is(idle_kind_after('SELECT 1;', 'SELECT pwet_exc();'), 'Idle',
	'a caught error inside a statement does not end it early');

$S->quit;
$node->stop;
done_testing();
