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
# once, and in an auxiliary process the next reload does (a plain
# pg_reload_conf(): a reload runs the assign hook in every process whose
# value comes from the configuration files, whether or not the value changed).
#
# Two more test points cover the catches that put hold-off counters and locks
# back: an attach that fails with pwet_lock held (the handler must release the
# lock before it restores the counters), and an error in the transaction
# callback registration of the assign hook while a COMMIT reverts a SET LOCAL
# (the commit must succeed, the change stays pending).  Both check that the
# session can still be cancelled, which shows that its hold-off counts are
# sane, that no other session blocks, and that nothing crashes.
#
# The drain callback is throw-free and has no error path of its own, and the
# module installs no catch around it: core empties the buffer whatever
# happens.  Its injection point "pg-wait-event-tracing-drain-error" sits at
# the very start of the callback, before the in-callback flag is set, and the
# hold-off regression is run through it:
#
#  - (a) the idle path: with drain_at_idle the commit of an autocommit INSERT
#    raises a drain request that is served by secure_read() before the
#    backend sleeps in ClientRead; the injected error ends the connection
#    with FATAL "terminating connection because protocol synchronization was
#    lost" (core-followups.md), the server neither crashes nor restarts, and a
#    new session works;
#  - (b) mid-statement, from a drain that ProcessInterrupts() serves (a burst
#    above the high-water mark, a huge drain interval): the injected error
#    fails the statement, nothing is left pending, the session goes on, and a
#    later pg_cancel_backend() of a pg_sleep works, which shows that the
#    hold-off counts are sane; the same through the explicit drain of a SQL
#    reader (c);
#  - (d) a failing utility statement at trace with drain_at_idle: the catch
#    of the ProcessUtility hook must not drain, so the original error
#    reaches the client;
#  - (e) a reconcile that fails after the payload was attached (the drain
#    that entering trace runs meets the injected error): the transaction
#    ends counted while the payload was attached are kept, and the forced
#    off adds them to the ledger.
#
# These need the assert-build test entry points (the drain interval is set
# from SQL by one of them, and (e) reads the ledger through one).

use strict;
use warnings FATAL => 'all';

use IPC::Run;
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
autovacuum = off
));
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION pg_wait_event_tracing');
$node->safe_psql('postgres', 'CREATE EXTENSION injection_points');

my $S = $node->background_psql('postgres');
my $STATE = q(SELECT level || ' ' || registered || ' ' || timing_enabled
	|| ' ' || pending || ' ' || reconcile_failed || ' ' || xact_callback
	FROM pg_wait_event_tracing_processes WHERE pid = pg_backend_pid());
my $FAILED = 'off false false false true false';

# Cancel the session's next pg_sleep from another session and check that it
# ends with "canceling statement" and that the session goes on: the proof that
# the interrupt hold-off counts are sane.
sub cancel_works
{
	my ($sess) = @_;
	my $pid = $sess->query_safe('SELECT pg_backend_pid()');

	$sess->query_safe('\\set ON_ERROR_STOP 0');
	$sess->query_until(qr/sleeping/,
		"\\echo sleeping\nSELECT pg_sleep(120);\n");
	$node->poll_query_until('postgres',
		"SELECT wait_event = 'PgSleep' FROM pg_stat_activity WHERE pid = $pid"
	) or die "the session never started to sleep";
	$node->safe_psql('postgres', "SELECT pg_cancel_backend($pid)");
	my ($out, $err) = $sess->query('SELECT 42');
	my $ok = ($out eq '42' && $sess->{stderr} =~ /canceling statement/);
	$sess->{stderr} = '';
	return $ok;
}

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
# An attach that fails with pwet_lock held: the error handler must release
# the lock first and put the hold-off counters back afterwards.
# ---------------------------------------------------------------------
my $lpoint = 'pg-wait-event-tracing-attach-locked';
my $S3 = $node->background_psql('postgres');
my $pid3 = $S3->query_safe('SELECT pg_backend_pid()');

$node->safe_psql('postgres',
	"SELECT injection_points_attach('$lpoint', 'error')");
$offset = -s $node->logfile;
# The reset in the same transaction takes pwet_lock exclusively: it would wait
# for ever for a lock that the handler had not released (the end of the
# transaction would release it, but this is before that).
is($S3->query_safe(
		"SET pg_wait_event_tracing.capture = stats \\; "
		  . "SELECT count(*) FROM (SELECT pg_stat_reset_wait_event_timing_all()) t \\; "
		  . "$STATE;"),
	"1\n$FAILED",
	'an attach that fails with pwet_lock held turns the process off synchronously, and the lock is free'
);
is(failures($offset), 1, '...with one LOG line');
like(slurp_file($node->logfile, $offset),
	qr/error triggered for injection point $lpoint/,
	'...which is the error raised inside the lock');
ok(cancel_works($S3),
	'the session can still be cancelled: hold-off counts are sane');

$node->safe_psql('postgres', "SELECT injection_points_detach('$lpoint')");
my $S4 = $node->background_psql('postgres');
is($S4->query_safe(
		"BEGIN; SET pg_wait_event_tracing.capture = stats; $STATE; COMMIT;"),
	'stats true true false false true',
	'another session takes pwet_lock and enables capture without blocking');
$S4->quit;
is($S3->query_safe(
		"BEGIN; SET pg_wait_event_tracing.capture = stats; $STATE; COMMIT;"),
	'stats true true false false true',
	'the failed session recovers with its next SET');
$S3->query_safe('SET pg_wait_event_tracing.capture = off');
is($node->safe_psql('postgres', 'SELECT 1'), '1', 'the server is up');
ok(!$node->log_contains(qr/TRAP|terminated by signal|was terminated/, $offset),
	'no crash');
$S3->quit;

# ---------------------------------------------------------------------
# The assign hook's catch at commit: SET LOCAL ... = off reverts inside
# CommitTransaction() with interrupts held, and the registration of the
# transaction callback fails.  The commit must succeed, the change must stay
# pending, and the session must keep working.
# ---------------------------------------------------------------------
my $apoint = 'pg-wait-event-tracing-assign-register';
my $PENDING = 'off false false true false false';
$S->query_safe('SET pg_wait_event_tracing.capture = stats');
$node->safe_psql('postgres',
	"SELECT injection_points_attach('$apoint', 'error')");
$offset = -s $node->logfile;
is($S->query_safe(
		"BEGIN; SET LOCAL pg_wait_event_tracing.capture = off; COMMIT; $STATE;"),
	$PENDING,
	'a failed callback registration in the commit-time revert leaves the change pending'
);
$node->safe_psql('postgres', "SELECT injection_points_detach('$apoint')");
is($S->query_safe('SELECT 1'), '1', 'the commit succeeded and the session works');
is($S->query_safe($STATE), $PENDING, '...and the change is still pending');
ok(cancel_works($S), '...and the session can be cancelled');
is($S->query_safe(
		"SET pg_wait_event_tracing.capture = stats \\; $STATE;"),
	'stats true true false false true',
	'the next SET completes the change');
$S->query_safe('SET pg_wait_event_tracing.capture = off');
ok(!$node->log_contains(qr/TRAP|terminated by signal|was terminated/, $offset),
	'no crash');
is(failures($offset), 0, 'and the failure of the registration is silent');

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

# Other processes (I/O workers) fail at their own pace after the three above;
# let the count settle before looking for retries.  Autovacuum is off, because
# a worker started after the reload would inherit the change and log a failure
# of its own, which is not a retry.
$node->safe_psql('postgres', 'CHECKPOINT');
sleep(1);
my $logged = failures($offset, 1);
$node->safe_psql('postgres', 'CHECKPOINT');
sleep(1);
is(failures($offset, 1), $logged,
	'...and nothing is retried or logged again');

# The next reload reconciles again and now succeeds, without any change of the
# value: the assign hook runs in every process at every reload.
$node->safe_psql('postgres', "SELECT injection_points_detach('$point')");
$node->safe_psql('postgres', 'SELECT pg_reload_conf()');
ok( $node->poll_query_until('postgres', aux_state('true', 'stats', 'false')),
	'a plain reload clears the failure and enables them');

$node->safe_psql(
	'postgres', q(
	ALTER SYSTEM RESET pg_wait_event_tracing.capture;
	SELECT pg_reload_conf();
));
ok( $node->poll_query_until('postgres', aux_state('false', 'off', 'false')),
	'and a reload back to off disables them again');

$S->quit;

# ---------------------------------------------------------------------
# The drain-error injection point: hold-off regression (needs the assert-build
# entry points).
# ---------------------------------------------------------------------
SKIP:
{
	skip 'test entry points exist only in assert-enabled builds', 26
	  unless check_pg_config('#define USE_ASSERT_CHECKING 1');

	my $dpoint = 'pg-wait-event-tracing-drain-error';
	$node->safe_psql(
		'postgres', q(
		CREATE FUNCTION pwet_test_set_interval(bigint) RETURNS void
			AS 'pg_wait_event_tracing', 'pwet_test_set_interval'
			LANGUAGE C STRICT;
		CREATE FUNCTION pwet_test_load_drain_error() RETURNS void
			AS 'pg_wait_event_tracing', 'pwet_test_load_drain_error'
			LANGUAGE C STRICT;
		CREATE TABLE hold_off(i int);
	));

	# (a) The idle path.  One message (psql -c) runs everything in one
	# implicit transaction: capture is switched on, an INSERT is made, and only
	# then the injection point is attached and loaded into the backend, so
	# nothing before it can meet the injected error.  drain_at_idle arms a zero
	# interval at PRE_COMMIT, the wait of the commit's own WAL write raises the
	# drain request, and secure_read() serves it before the backend sleeps in
	# ClientRead.  A drain served between the load and the commit would fail the
	# statement instead, so the attempt is repeated.
	my $fatal = 0;
	my $committed = 0;
	for my $try (1 .. 10)
	{
		my $offset = -s $node->logfile;

		$node->safe_psql('postgres', 'TRUNCATE hold_off');
		my ($out, $err);
		IPC::Run::run(
			[
				'psql', '-X', '-q', '-d', $node->connstr('postgres'), '-c',
				q(SET pg_wait_event_tracing.drain_at_idle = on;
				  SET pg_wait_event_tracing.capture = stats;
				  INSERT INTO hold_off VALUES (1);
				  SELECT injection_points_attach('pg-wait-event-tracing-drain-error', 'error');
				  SELECT pwet_test_load_drain_error();)
			],
			'>', \$out, '2>', \$err);
		$node->safe_psql('postgres',
			"SELECT injection_points_detach('$dpoint')");
		$committed = $node->safe_psql('postgres',
			'SELECT count(*) FROM hold_off');
		$fatal = slurp_file($node->logfile, $offset) =~
		  /FATAL:  terminating connection because protocol synchronization was lost/;
		last if $fatal && $committed == 1;
	}
	ok($fatal,
		'(a) an error escaping a drain served on the idle path ends the connection with "protocol synchronization was lost"');
	is($node->safe_psql('postgres', 'SELECT 1'), '1',
		'(a) the server is up and a new session works');
	is($committed, '1', '(a) the INSERT that raised the drain committed');
	ok(!$node->log_contains(qr/was terminated by signal|server process .* exited|all server processes terminated/),
		'(a) no crash and no restart');

	# (b) Mid-statement, from a drain that ProcessInterrupts() serves: the
	# case the hold-off counters are at stake in.  The drain interval is
	# huge, so that only the high-water trigger raises a request: a burst of
	# 1600 waits (test_wait_totals_emit_burst(), no interrupt check in it)
	# passes three quarters of the 2048-record buffer, and the CHECK_FOR_
	# INTERRUPTS() of the pg_sleep(0) after it in the same target list serves
	# the request, in the middle of the statement.  The injected error fails
	# the statement; core empties the buffer and has no request pending, the
	# session carries on (a request left pending would be served by the
	# next idle read and end the session as in (a)), and a later
	# pg_cancel_backend() of a pg_sleep works.  At both levels that run the
	# callback with a ring or without.
	$node->safe_psql('postgres', 'CREATE EXTENSION test_wait_totals');
	foreach my $level ('stats', 'trace')
	{
		my $T = $node->background_psql('postgres', on_error_stop => 0);
		# (with drain_at_idle every commit puts the default interval back)
		$T->query_safe('SET pg_wait_event_tracing.drain_at_idle = off');
		$T->query_safe("SET pg_wait_event_tracing.capture = $level");
		$T->query_safe('SELECT pwet_test_set_interval(3600000000000)');
		$node->safe_psql('postgres',
			"SELECT injection_points_attach('$dpoint', 'error')");
		$T->query_safe('SELECT pwet_test_load_drain_error()');
		$T->query('SELECT test_wait_totals_emit_burst(1600), pg_sleep(0)');
		like($T->{stderr}, qr/error triggered for injection point \Q$dpoint\E/,
			"(b) $level: the error of a drain served by ProcessInterrupts() fails the statement"
		);
		$T->{stderr} = '';
		$node->safe_psql('postgres',
			"SELECT injection_points_detach('$dpoint')");

		# The point is still cached in the session (a cached point keeps
		# firing after a detach): had the request stayed pending, this read
		# would end the session.
		is($T->query('SELECT 42'), '42',
			"(b) $level: no request is left pending, the session carries on");
		is($T->{stderr}, '', "(b) $level: and nothing failed in between");

		# Loading again refreshes the cache and finds the point detached.  The
		# failed batch was discarded: its 1600 waits were never accounted.
		$T->query_safe('SELECT pwet_test_load_drain_error()');
		is( $T->query_safe(
				q(SELECT coalesce(sum(calls), 0)
				  FROM pg_stat_get_wait_event_timing(pg_backend_pid())
				  WHERE wait_event = 'TestWaitTotals')),
			'0',
			"(b) $level: the buffer was emptied, the failed batch is not accounted");
		ok(cancel_works($T),
			"(b) $level: a later pg_cancel_backend() of a pg_sleep works");
		$T->quit;
	}

	# (c) The same error from the module's own explicit drain (a SQL reader
	# drains its session's buffer first).
	my $T = $node->background_psql('postgres', on_error_stop => 0);
	$T->query_safe('SET pg_wait_event_tracing.drain_at_idle = off');
	$T->query_safe('SET pg_wait_event_tracing.capture = stats');
	$T->query_safe('SELECT pwet_test_set_interval(3600000000000)');
	$node->safe_psql('postgres',
		"SELECT injection_points_attach('$dpoint', 'error')");
	$T->query_safe('SELECT pwet_test_load_drain_error()');
	$T->query('SELECT count(*) FROM pg_stat_get_wait_event_timing(pg_backend_pid())');
	like($T->{stderr}, qr/error triggered for injection point \Q$dpoint\E/,
		'(c) the error of the explicit drain fails the statement');
	$T->{stderr} = '';
	$node->safe_psql('postgres',
		"SELECT injection_points_detach('$dpoint')");
	is($T->query('SELECT 42'), '42', '(c) the session carries on');
	ok(cancel_works($T), '(c) a later pg_cancel_backend() of a pg_sleep works');
	$T->quit;

	# (d) M1: a failing top-level utility statement at trace with
	# drain_at_idle on.  The catch of the ProcessUtility hook queues UtilityEnd
	# and must not drain: the error that is in flight reaches the client, not
	# the consumer's.  The failing statement is a DO block that arms the point
	# itself, then puts 8 waits into the buffer (nested, so no hook drains
	# before it fails, and far below the high-water mark) and raises; the
	# buffer therefore holds records at the catch, and a drain from the catch
	# would call the consumer and replace the error.  One message, whose
	# session ends with the error: the cached point fails the final drain at
	# exit too, which is a FATAL inside proc_exit() that a logged line must be
	# all of (the queued markers are dropped by pwet_exit(), not written).
	$node->safe_psql('postgres', 'CREATE EXTENSION IF NOT EXISTS test_wait_totals');
	my $doffset = -s $node->logfile;
	my ($dout, $derr);
	IPC::Run::run(
		[
			'psql', '-X', '-q', '-d', $node->connstr('postgres') . ' application_name=pwet_d', '-c',
			qq(SET pg_wait_event_tracing.capture = trace;
			   SET pg_wait_event_tracing.drain_at_idle = on;
			   DO \$\$ BEGIN
			       PERFORM pwet_test_set_interval(3600000000000);
			       PERFORM injection_points_attach('$dpoint', 'error');
			       PERFORM pwet_test_load_drain_error();
			       PERFORM test_wait_totals_emit_burst(8);
			       RAISE EXCEPTION 'the original error';
			   END \$\$;)
		],
		'>', \$dout, '2>', \$derr);
	$node->safe_psql('postgres', "SELECT injection_points_detach('$dpoint')");
	like($derr, qr/the original error/,
		'(d) the error of the failing utility statement reaches the client');
	unlike($derr, qr/injection point/,
		'(d) ...and not the consumer\'s: the catch does not drain');
	# PGAPPNAME is set to the script name for every psql, so the session has
	# its own name; the exit drain failing is the positive proof that the exit
	# path ran with records in the buffer
	ok( $node->wait_for_log(
			qr/FATAL:  error triggered for injection point \Q$dpoint\E/,
			$doffset),
		'(d) the final drain of the session failed (FATAL at exit)');
	ok( $node->poll_query_until(
			'postgres',
			"SELECT count(*) = 0 FROM pg_stat_activity WHERE application_name = 'pwet_d'"
		),
		'(d) the backend is gone');
	# a logged FATAL from the exit drain is allowed; a crash is not
	ok( !(slurp_file($node->logfile, $doffset) =~
		  /TRAP|terminated by signal|all server processes terminated/),
		'(d) no crash and no restart at the exit of the session');
	is($node->safe_psql('postgres', 'SELECT 1'), '1', '(d) the server is up');

	# (e) A session at stats commits three transactions with its drain
	# interval out of reach, so no batch adds their ends to its ledger: they
	# are pending.  Its switch to trace then fails inside reconcile, but not
	# in an attach: the drain that entering trace runs first meets the
	# injected error.  The catch forces the process off, and the off adds the
	# pending ends, which were counted while the payload was attached: the
	# ledger of its ProcNumber gains exactly the three commits.  (Before, the
	# catch dropped them.)  The SET's own transaction ends after the forced
	# off, without a payload, and is not counted.
	$node->safe_psql(
		'postgres', q(
		CREATE FUNCTION pwet_test_ledger_read(int, bigint, OUT ledgers int,
		  OUT calls numeric, OUT total_ns numeric, OUT xact_commit numeric,
		  OUT xact_abort numeric, OUT xact_prepare numeric, OUT invalid int)
		  AS 'pg_wait_event_tracing', 'pwet_test_ledger_read' LANGUAGE C;
	));
	$T = $node->background_psql('postgres', on_error_stop => 0);
	$T->query_safe('SET pg_wait_event_tracing.drain_at_idle = off');
	my $tpn = $T->query_safe('SELECT test_wait_totals_procnumber()');
	my $commits =
	  "SELECT xact_commit FROM pwet_test_ledger_read($tpn, 0)";
	my $c0 = $node->safe_psql('postgres', $commits);
	$T->query_safe('SET pg_wait_event_tracing.capture = stats');
	$T->query_safe('SELECT pwet_test_set_interval(3600000000000)');
	$node->safe_psql('postgres',
		"SELECT injection_points_attach('$dpoint', 'error')");
	$T->query_safe('SELECT pwet_test_load_drain_error()');
	my $eoffset = -s $node->logfile;
	is($T->query_safe(
			"SET pg_wait_event_tracing.capture = trace \\; $STATE;"),
		$FAILED,
		'(e) a reconcile that fails in the drain of entering trace forces the process off'
	);
	$node->safe_psql('postgres',
		"SELECT injection_points_detach('$dpoint')");
	ok( $node->log_contains(
			qr/could not change the capture level[^\n]*error triggered for injection point \Q$dpoint\E/,
			$eoffset),
		'(e) ...and the failure was the injected drain error, not an attach');
	is($node->safe_psql('postgres', $commits) - $c0,
		3,
		'(e) the transaction ends pending at the failure are added to the ledger, not dropped'
	);
	$T->quit;
}

$node->stop;
done_testing();
