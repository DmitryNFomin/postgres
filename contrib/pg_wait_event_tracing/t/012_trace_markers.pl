# Copyright (c) 2026, PostgreSQL Global Development Group

# STATUS on the drain-callback API: sections (a)-(f) below are ported (see the
# probe helpers); (g)-(m) are listed at the end as not ported yet.
#
# pg_wait_event_tracing: two marker-set corners the module's own regress
# test (sql/pg_wait_event_tracing_trace.sql) deliberately does not cover,
# because a deterministic .sql script cannot produce either hazard on
# demand:
#
#   (a) the Idle marker.  pwet_wait_begin() only synthesizes it when a
#       ClientRead wait actually blocks -- and secure_read() (be-secure.c)
#       only reports WAIT_EVENT_CLIENT_READ from the branch taken after a
#       non-blocking read returns EWOULDBLOCK, never around a read that is
#       immediately satisfied from already-buffered client bytes.  Whether
#       that happens for two statements sent from a .sql file depends on
#       loaded-runner scheduling, not protocol structure, so the regress
#       test filters Idle out of every case entirely and documents this
#       exact deferral.  A TAP test controls the client side directly: a
#       real pause between two statements must produce an Idle marker
#       between them.
#
#       The opposite check -- two statements that share ONE simple-query
#       protocol message never see an Idle between them -- needs an
#       actual single message, not just two statements on one input
#       line: CI showed that psql, reading a script from a file (or
#       $node->safe_psql's string), sends each ;-terminated statement as
#       its own message regardless of shared line placement, so "two
#       statements, one line" was exactly as timing-dependent as the
#       thing being tested, and failed on Windows/macOS while passing on
#       Linux. `psql -c 'SELECT 1; SELECT 2;'` does send the whole
#       string as one message; see the case's own comment below for the
#       exact marker sequence that message produces and how its
#       identity (needed to read the ring back afterward) is captured
#       without perturbing it. Also note psql's own documented rule
#       (psql-ref.sgml, "-c"/"-f"): once any -c or -f is given, psql
#       never reads a script from standard input at all, so the target
#       message and everything needed to identify its session must all
#       be passed as -c arguments -- nothing can be layered in via the
#       piped script $node->psql() would otherwise send.
#
#   (b) the executor depth after an error raised during execution.  The
#       regress test's own error case (SELECT 1/0) raises at PLANNING
#       time -- eval_const_expressions() folds the constant division
#       before ExecutorStart is ever reached -- so no executor call is
#       unwound.  Here, a PL/pgSQL PERFORM divides by a column value that
#       is only zero on the second row of a table scan, so the
#       division-by-zero is raised inside the nested statement's
#       ExecutorRun.  The depth counts the executor hook calls on the
#       stack (their frames on error_context_stack, which the error
#       recovery unwinds), so the error must leave it at 0 for the next
#       statement; ExecEnd is never written for the failed statement.
#
#   (c) IdleInTransaction: the Idle marker of a pause inside an open
#       transaction.
#
#   (d) the utility nesting depth carried by TxnCommit/TxnAbort, and the
#       executor depth after a caught execution error or a DECLARE CURSOR
#       whose executor stays open.
#
#   (e) a backend terminated inside a CALL, after it committed a temporary
#       table: the temporary-table cleanup at exit aborts and commits
#       transactions while the CALL was never unwound, and those markers
#       must still say depth 0.
#
#   (f) a parallel worker running a utility statement (SHOW, via a
#       PARALLEL SAFE function): its own ring, its transaction end at depth
#       0, no Idle marker.
#
#   (g) COPY FROM STDIN with a trigger, its data sent in two chunks: the
#       trigger's nested statement ends, then COPY waits for the next chunk
#       in ClientRead; that wait is inside a statement and must not produce
#       an Idle marker.
#
#   (h) cursors, whose executor outlives the statement that started it: a
#       cursor declared and closed inside a function, a WITH HOLD cursor
#       run to completion at commit, and a FETCH; the SQL they run is
#       nested in the statement running them.  Also SQL a stable function
#       runs while a generic plan is made (an estimate) and while it is
#       started (initial partition pruning).
#
#   (i) a portal suspended by an Execute with a row limit, whose function
#       ran a utility statement (SHOW), then a pause, then a second Execute:
#       the pause must not end the statement, and the second Execute's
#       waits stay in its bucket.  psql cannot send a row limit, so this
#       speaks the protocol itself, over the Unix-domain socket.
#
#   (j) the extension in a schema off the search path.
#
#   (k) the depth when capture changes in the middle of things: switched
#       to trace inside a function, inside a CALL that commits, in a
#       transaction after a failed statement in a savepoint, with a WITH
#       HOLD cursor or a suspended portal already open, switched off and on
#       again inside a function, and after errors caught while capture was
#       off (PL/pgSQL, PL/Perl, PL/Python, when available).  The depth is
#       counted from frames that every hook puts on error_context_stack
#       whatever the capture level, so the first marker after the switch
#       already has the right depth.
#
#   (l) the frames' error context callback is silent: messages, their
#       CONTEXT lines and GET DIAGNOSTICS ... PG_CONTEXT are the same as on
#       a server without the module.
#
#   (m) parallel query with capture = trace: Gather run to the end, under
#       LIMIT, in a cursor and in a portal fetched in pieces, with
#       notices from the workers (relayed with the error context stack
#       saved when the parallel context was created) and with an error
#       caught by an EXCEPTION block and one that ends the statement.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

my $node = PostgreSQL::Test::Cluster->new('main');
my $raw = $node;
$node->init;
$node->append_conf(
	'postgresql.conf', q(
shared_preload_libraries = 'pg_wait_event_tracing'
debug_parallel_query = off
));
$node->start;
rsql('postgres', 'CREATE EXTENSION pg_wait_event_tracing;');

# ---------------------------------------------------------------------
# (a) Idle marker: present after a real client-side pause between two
# statements, absent between two statements sent as one simple-query
# message.
# ---------------------------------------------------------------------
my $psql = $node->background_psql('postgres');
$psql->query_safe('SET pg_wait_event_tracing.capture = trace;');

my $mark_a = $psql->query_safe(
	"SELECT coalesce(max(seq), -1) FROM pg_backend_wait_event_trace;");
$psql->query_safe('SELECT 1;');

# A real, generous client-side pause: by the time this session next
# tries to read the following message, nothing has arrived yet, so
# secure_read() genuinely blocks in WaitEventSetWait(WAIT_EVENT_CLIENT_
# READ) -- the only place the Idle marker is synthesized (see the file
# header).  A couple of seconds is comfortably more than any scheduling
# jitter on a loaded CI runner needs to be sure of that.
sleep(2);
$psql->query_safe('SELECT 2;');

my $markers_a = $psql->query_safe(
	"SELECT string_agg(wait_event, ',' ORDER BY seq) "
	  . "FROM pg_backend_wait_event_trace "
	  . "WHERE wait_event_type = 'Query' AND seq > $mark_a;");
like($markers_a, qr/(^|,)Idle(,|$)/,
	'a real client-side pause between two statements produces an Idle marker'
);

$psql->quit;

# Everything runs as -c arguments, never a piped script (see the file
# header for why the latter cannot be mixed with -c at all).  Multiple
# -c's are fine -- each is processed in turn, in one connection/session
# -- so the pid/procnumber lookups run as their own two single-statement
# messages, BEFORE the target message enables capture, and so add zero
# markers to this session's ring (pwet_trace_write_marker() is a no-op
# outside capture = trace).  That leaves the ring holding nothing but
# the target message's own markers, so no anchor/window bookkeeping is
# needed to isolate them from anything earlier; LIMIT 8 below only
# guards against a possible trailing Idle marker from the session's own
# eventual exit (belt-and-braces, not otherwise relied on).
#
# The target message is "SET pg_wait_event_tracing.capture = trace;
# SELECT 1; SELECT 2;" -- three statements, one message, so it can never
# see a ClientRead wait (and so no Idle) between any of them.  The SET's
# effect (verified by reading exec_simple_query() in postgres.c
# directly) is visible to the later statements in the SAME message: a
# GUC assign hook runs synchronously as part of executing the SET, well
# before the message is done.  But because more than one statement
# shares this message, postgres.c wraps the whole thing in one implicit
# transaction block that commits only once, when the LAST statement
# (SELECT 2) finishes -- not once per statement, unlike two statements
# each sent as their own separate message (unlike case 3 of the
# module's own regress test).  So the expected marker sequence is:
# UtilityEnd for the SET (its UtilityStart is skipped: capture is still
# off when that check runs, before the SET's own assign hook has fired),
# then QueryStart/ExecStart/ExecEnd for SELECT 1 and again for SELECT 2
# with no TxnCommit of their own (mid-block statements only get a
# CommandCounterIncrement, not a real commit), and finally one TxnCommit
# -- for the whole block -- once SELECT 2 closes it.  Eight markers,
# none of them Idle, since nothing in this design ever gives the backend
# a reason to attempt a read before the message is fully processed.
#
# The session then exits (a one-shot $node->psql call, not a persistent
# BackgroundPsql session), orphaning its ring (same mechanism as
# t/005_orphan_reuse.pl), which is read back cross-backend once the
# backend is confirmed gone.
my (undef, $case2_out, undef) = $node->psql(
	'postgres', '',
	on_error_die => 1,
	extra_params => [
		'-c', 'SELECT pg_backend_pid();',
		'-c', 'SELECT id FROM pg_stat_get_backend_idset() AS id '
		  . 'WHERE pg_stat_get_backend_pid(id) = pg_backend_pid();',
		'-c', 'SET pg_wait_event_tracing.capture = trace; '
		  . 'SELECT 1; SELECT 2;',
	]);
my ($case2_pid, $case2_procnumber) = split /\n/, $case2_out;

rpoll(
	'postgres',
	"SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $case2_pid);"
) or die "backend $case2_pid did not disappear from pg_stat_activity";

my $markers_b = rsql(
	'postgres', qq(
	SELECT string_agg(wait_event, ',' ORDER BY seq) FROM (
	    SELECT wait_event, seq
	    FROM pg_get_wait_event_trace($case2_procnumber)
	    WHERE wait_event_type = 'Query'
	    ORDER BY seq
	    LIMIT 7
	) t;
));
is( $markers_b,
	'QueryStart,ExecStart,ExecEnd,QueryStart,ExecStart,ExecEnd,TxnCommit',
	'the SET+SELECT1+SELECT2 single message produces exactly its own '
	  . 'seven markers, with no Idle between any of them (the SET itself '
	  . 'writes none: our ProcessUtility hook was not on the stack when it began)');

# ---------------------------------------------------------------------
# (b) the executor depth after an error raised during execution (not
# planning), inside a nested call.
# ---------------------------------------------------------------------
rsql(
	'postgres', q(
CREATE TABLE pwet_trace_divzero_rows (d int);
INSERT INTO pwet_trace_divzero_rows VALUES (1), (0);
CREATE PROCEDURE pwet_trace_test_divzero() LANGUAGE plpgsql AS $body$
DECLARE
    r record;
BEGIN
    FOR r IN SELECT d FROM pwet_trace_divzero_rows ORDER BY d DESC LOOP
        PERFORM 1 / r.d;
    END LOOP;
END
$body$;
));

# on_error_stop => 0: the CALL below is expected to fail, and the same
# session must survive it to run a following statement.  A check that
# expects an ERROR must not use a plain background_psql session (its
# default on_error_stop would make psql exit on the error, and the next
# call into this session would die with "process ended prematurely").
my $psql2 = $node->background_psql('postgres', on_error_stop => 0);
$psql2->query_safe('SET pg_wait_event_tracing.capture = trace;');

$psql2->query('CALL pwet_trace_test_divzero();');
like($psql2->{stderr}, qr/division by zero/,
	'the PERFORM divides by zero on the second row, mid-execution');
$psql2->{stderr} = '';

# The next, ordinary statement's own ExecStart marker is self-
# referential (same as the regress test: post_parse_analyze/
# ExecutorStart write this SELECT's own QueryStart/ExecStart before its
# body runs), so its depth field reports the nesting level in effect
# right after the abort: 0, although the PERFORM's ExecStart was never
# matched by an ExecEnd.
my $depth = $psql2->query_safe(
	"SELECT depth FROM pg_backend_wait_event_trace "
	  . "WHERE wait_event = 'ExecStart' ORDER BY seq DESC LIMIT 1;");
is($depth, '0',
	"a normal statement's ExecStart depth is back at 0 after the aborted CALL"
);

$psql2->quit;

# ---------------------------------------------------------------------
# Helpers for (c)-(f): another session reads the ring of the session under
# test, so reading adds no markers to it.
# ---------------------------------------------------------------------

# Run $sql in BackgroundPsql session $s and return its stderr.  Unlike
# query(), sends nothing but $sql: query() adds an empty query, which commits
# an empty transaction and so writes a TxnCommit of its own.
my $run_cnt = 0;

sub run_sql
{
	my ($s, $sql) = @_;
	my $token = 'PWET_DONE_' . ++$run_cnt;
	$s->{pwet_dirty} = 1;
	$s->{stdout} = '';
	$s->{stderr} = '';
	$s->{stdin} .= "$sql\n\\echo $token\n\\warn $token\n";
	# Wait for the token AND its line end: psql writes \echo/\warn text and
	# its newline separately (stderr is unbuffered), so stopping at the bare
	# token could leave the newline to show up in the next call's stderr.
	# \r\n on Windows.
	pump_until($s->{run}, $s->{timeout}, \$s->{stdout}, qr/$token\r?\n/)
	  or die "psql did not finish \"$sql\": stdout: $s->{stdout}";
	pump_until($s->{run}, $s->{timeout}, \$s->{stderr}, qr/$token\r?\n/)
	  or die "psql did not finish \"$sql\": stderr: $s->{stderr}";
	my $err = $s->{stderr};
	$err =~ s/^.*$token.*\r?\n//mg;
	$s->{stdout} = '';
	$s->{stderr} = '';
	return $err;
}

# pid and procnumber of a BackgroundPsql session; remembered, so that the
# helpers below can talk to the session whose ring they read
my (%SESS, %PID_OF, %PROBE_AT);

sub ids_of
{
	my ($s) = @_;
	my $pid = $s->query_safe('SELECT pg_backend_pid();');
	my $pn = $s->query_safe(
		'SELECT id FROM pg_stat_get_backend_idset() AS id '
		  . 'WHERE pg_stat_get_backend_pid(id) = pg_backend_pid();');
	chomp($pid);
	chomp($pn);
	$SESS{$pn} = $s;
	$PID_OF{$pn} = $pid;
	$s->{pwet_dirty} = 1;
	return ($pid, $pn);
}

sub ring_mark
{
	my ($pn) = @_;
	return $raw->safe_psql('postgres',
		"SELECT coalesce(max(seq), -1) FROM pg_get_wait_event_trace($pn);");
}

# For a failed check that needs a recorded pg_sleep() wait: the raw number
# of PgSleep records of ring $pn after seq $after, so that a pg_sleep() that
# recorded no wait (its backend stalled for longer than the sleep between
# computing its deadline and testing it) can be told from an attribution
# bug.  Only called from diag(), on failure.
sub raw_sleeps
{
	my ($pn, $after) = @_;
	return "raw PgSleep records in ring $pn after seq $after: "
	  . rsql('postgres',
		"SELECT count(*) FROM pg_get_wait_event_trace($pn) "
		  . "WHERE wait_event = 'PgSleep' AND seq > $after;");
}

# On the drain-callback API the Idle and IdleInTransaction markers are
# written when an idle period ENDS, not when it starts, and the tail of what
# a session did is in its ring only after it drained.  So, unlike with wait
# hooks, nobody can wait for an Idle marker while the session is still idle:
#
#  - wait_idle() waits until the session is blocked in ClientRead, so that
#    the next request really ends an idle wait (and the marker is written);
#  - probe() sends the session one statement of its own that reads its own
#    ring (which delivers everything buffered and writes the queued
#    markers), and remembers where that statement's markers begin;
#  - markers_after() strips the probe's markers from what it returns, and a
#    leading Idle marker (the idle period before the case's first
#    statement).  What remains is the case's own markers followed by the idle
#    marker of the pause after its last statement.
# The tests read rings of other sessions.  A ring read goes through the
# probe of its session first (see below) and does not see the probe's own
# markers: pg_get_wait_event_trace(N) is replaced by a filtered subquery, and
# pg_wait_event_trace_by_statement(N) by the rule applied to it.
sub filtered_ring
{
	my ($pn) = @_;

	probe($pn) if $SESS{$pn} && $SESS{$pn}{pwet_dirty};
	my $lim = defined($PROBE_AT{$pn}) ? $PROBE_AT{$pn} : '9223372036854775807';
	return "(SELECT * FROM pg_get_wait_event_trace($pn) WHERE seq < $lim)";
}

sub ring_sql
{
	my ($sql) = @_;

	$sql =~ s{((?:\w+\.)?)pg_wait_event_trace_by_statement\((\d+)\)}{
		my ($sch, $pn) = ($1, $2);
		my $r = filtered_ring($pn);
		"${sch}pg_wait_event_trace_attribute(ARRAY(SELECT ROW(t.seq, t.wait_event_type, "
		  . "t.wait_event, t.duration_us, t.query_id, t.depth)::${sch}pg_wait_event_trace_record "
		  . "FROM $r AS t ORDER BY t.seq))"}ge;
	$sql =~ s{pg_get_wait_event_trace\((\d+)\)}{filtered_ring($1)}ge;
	return $sql;
}

sub rsql
{
	my ($db, $sql, %opts) = @_;
	return $raw->safe_psql($db, ring_sql($sql), %opts);
}

sub rpoll
{
	my ($db, $sql, @rest) = @_;
	return $raw->poll_query_until($db, ring_sql($sql), @rest);
}

sub idle_condition
{
	my ($kind) = @_;

	# blocked in ClientRead, in the state that kind of marker stands for; a
	# backend waiting for the Sync of a pipeline after its Execute shows as
	# active, with a transaction id when the statement wrote
	return "wait_event = 'ClientRead' AND state IN ('idle', 'idle in transaction', 'idle in transaction (aborted)')"
	  unless defined $kind;
	return "wait_event = 'ClientRead' AND (state = 'idle in transaction' OR (state = 'active' AND backend_xid IS NOT NULL))"
	  if $kind eq 'IdleInTransaction';
	return "wait_event = 'ClientRead' AND state IN ('idle', 'idle in transaction (aborted)')";
}

sub wait_idle
{
	my ($pn, $kind) = @_;
	my $pid = $PID_OF{$pn};
	my $c = idle_condition($kind);

	$raw->poll_query_until(
		'postgres', qq(
		SELECT $c FROM pg_stat_activity WHERE pid = $pid;
	)) or die "ring $pn: the session did not go idle";
}

sub probe
{
	my ($pn) = @_;
	my $s = $SESS{$pn};

	wait_idle($pn);
	run_sql($s, 'SELECT count(*) FROM pg_backend_wait_event_trace;');
	$s->{pwet_dirty} = 0;
	$PROBE_AT{$pn} = $raw->safe_psql(
		'postgres', qq(
		SELECT max(seq) FROM pg_get_wait_event_trace($pn)
		WHERE wait_event = 'QueryStart';));
}

# The newest seq of ring $pn once its session is idle and probed: marks taken
# here lie after the probe's own markers.
sub idle_mark
{
	my ($pn) = @_;

	probe($pn) if $SESS{$pn}{pwet_dirty};
	return ring_mark($pn);
}

# The session is idle (see above); the marker kind is judged from the
# sequences the tests compare, which end with the idle marker.
sub wait_for_marker
{
	my ($pn, $kind, $after) = @_;
	wait_idle($pn, $kind);
}

# The markers of ring $pn after seq $after, as "Event" or "Event:depth"
# (with $with_depth), comma-separated; only those named in @only, if given.
# What a probe leaves behind before the first Idle marker (its ExecEnd and its
# commit, written after the mark was taken) is dropped, and so is that Idle.
sub markers_after
{
	my ($pn, $after, $with_depth, @only) = @_;
	my %only = map { $_ => 1 } @only;

	# a ring of a session this test never talked to (a parallel worker's,
	# or that of a session that is gone) has no probe to strip
	probe($pn) if $SESS{$pn} && $SESS{$pn}{pwet_dirty};
	my $lim = defined($PROBE_AT{$pn}) ? $PROBE_AT{$pn} : '9223372036854775807';

	my $rows = $node->safe_psql(
		'postgres', qq(
		SELECT wait_event || ':' || depth
		FROM pg_get_wait_event_trace($pn)
		WHERE wait_event_type = 'Query' AND seq > $after
		  AND seq < $lim
		ORDER BY seq;
	));
	my @r = split(/\n/, $rows);
	diag("markers_after($pn, $after): " . join(',', @r)) if $ENV{PWET_TEST_DEBUG};

	# leading probe tail, then the idle marker that ended the pause
	my $j = 0;
	$j++ while $j < @r && $r[$j] =~ /^(?:ExecEnd|TxnCommit):/;
	splice(@r, 0, $j + 1) if $j < @r && $r[$j] =~ /^Idle/;
	@r = grep { /^([A-Za-z]+):/ && (!%only || $only{$1}) } @r;
	@r = map { $with_depth ? $_ : (split /:/)[0] } @r;
	return join(',', @r);
}

# ---------------------------------------------------------------------
# (c) IdleInTransaction
# ---------------------------------------------------------------------
my $psql3 = $node->background_psql('postgres', on_error_stop => 0);
$psql3->query_safe('SET pg_wait_event_tracing.capture = trace;');
my ($pid3, $pn3) = ids_of($psql3);

my $mark = idle_mark($pn3);
run_sql($psql3, 'BEGIN;');
run_sql($psql3, 'SELECT 1;');
wait_for_marker($pn3, 'IdleInTransaction', $mark);
run_sql($psql3, 'COMMIT;');
wait_for_marker($pn3, 'Idle', $mark);
like(
	markers_after($pn3, $mark, 0),
	qr/QueryStart,ExecStart,ExecEnd,IdleInTransaction,QueryStart,UtilityStart,UtilityEnd,TxnCommit,Idle$/,
	'a pause inside a transaction block writes IdleInTransaction, '
	  . 'the pause after its COMMIT Idle');

# an aborted transaction block can no longer commit: Idle, not
# IdleInTransaction
$mark = idle_mark($pn3);
run_sql($psql3, 'BEGIN;');
# the backend must have waited for input before the next statement arrives
wait_for_marker($pn3, 'IdleInTransaction', $mark);
like(run_sql($psql3, 'SELECT 1 / 0;'), qr/division by zero/,
	'the transaction block fails');
wait_for_marker($pn3, 'Idle', $mark);
run_sql($psql3, 'ROLLBACK;');
wait_for_marker($pn3, 'Idle', $mark);
like(
	markers_after($pn3, $mark, 0),
	qr/IdleInTransaction,QueryStart,TxnAbort,Idle,QueryStart,UtilityStart,UtilityEnd,Idle$/,
	'a pause in an aborted transaction block writes Idle');

# ---------------------------------------------------------------------
# (d) utility depth on TxnCommit/TxnAbort, executor depth after a utility
# ---------------------------------------------------------------------
rsql(
	'postgres', q(
CREATE PROCEDURE pwet_trace_rb() LANGUAGE plpgsql AS $body$
BEGIN
    PERFORM 1;
    ROLLBACK;
    PERFORM 1;
END
$body$;
CREATE PROCEDURE pwet_trace_commit() LANGUAGE plpgsql AS $body$
BEGIN
    PERFORM 1;
    COMMIT;
    PERFORM 1;
END
$body$;
CREATE PROCEDURE pwet_trace_outer() LANGUAGE plpgsql AS $body$
BEGIN
    CALL pwet_trace_commit();
END
$body$;
CREATE PROCEDURE pwet_trace_rb_err() LANGUAGE plpgsql AS $body$
BEGIN
    ROLLBACK;
    PERFORM 1 / d FROM pwet_trace_divzero_rows;
END
$body$;
CREATE PROCEDURE pwet_trace_caught() LANGUAGE plpgsql AS $body$
BEGIN
    BEGIN
        PERFORM 1 / d FROM pwet_trace_divzero_rows;
    EXCEPTION WHEN division_by_zero THEN NULL;
    END;
END
$body$;
));

my @txn = ('TxnCommit', 'TxnAbort');
foreach my $case (
	[ 'CALL pwet_trace_rb();', 'TxnAbort:1,TxnCommit:0',
		'a ROLLBACK inside a procedure: TxnAbort depth 1, the CALL\'s own commit depth 0' ],
	[ 'CALL pwet_trace_commit();', 'TxnCommit:1,TxnCommit:0',
		'a COMMIT inside a procedure: TxnCommit depth 1, then depth 0' ],
	[ 'CALL pwet_trace_outer();', 'TxnCommit:2,TxnCommit:0',
		'a COMMIT inside a nested CALL: depth 2' ],
	[ 'CALL pwet_trace_rb_err();', 'TxnAbort:1,TxnAbort:0',
		'a ROLLBACK, then an error escaping the CALL: depth 1, then 0' ])
{
	my ($sql, $want, $name) = @$case;
	$mark = idle_mark($pn3);
	run_sql($psql3, $sql);
	wait_for_marker($pn3, 'Idle', $mark);
	is(markers_after($pn3, $mark, 1, @txn), $want, $name);
}

# the failed CALL of (b): UtilityEnd is written on error, before TxnAbort
$mark = idle_mark($pn3);
like(run_sql($psql3, 'CALL pwet_trace_test_divzero();'),
	qr/division by zero/, 'the CALL fails');
wait_for_marker($pn3, 'Idle', $mark);
like(markers_after($pn3, $mark, 1, 'UtilityStart', 'UtilityEnd', @txn),
	qr/^UtilityStart:0,UtilityEnd:0,TxnAbort:0$/,
	'an error escaping a CALL writes UtilityEnd, then TxnAbort depth 0');

# Inside one transaction (no transaction end in between), a CALL that
# caught an execution error, and a DECLARE CURSOR whose executor stays
# open, leave the next statement at depth 0.
foreach my $case ([ 'CALL pwet_trace_caught();', 'a CALL that caught an execution error' ],
	[ 'DECLARE pwet_c CURSOR FOR SELECT 1;', 'DECLARE CURSOR' ])
{
	my ($sql, $name) = @$case;
	$mark = idle_mark($pn3);
	run_sql($psql3, "BEGIN;\n$sql\nSELECT 2;\nCOMMIT;");
	wait_for_marker($pn3, 'Idle', $mark);
	my $depth = rsql(
		'postgres', qq(
		SELECT depth FROM pg_get_wait_event_trace($pn3)
		WHERE wait_event = 'ExecStart' AND seq > $mark
		ORDER BY seq DESC LIMIT 1;
	));
	is($depth, '0', "$name, then SELECT in the same transaction: depth 0");
}
$psql3->quit;

# ---------------------------------------------------------------------
# (e) termination inside a CALL, after a temporary table was committed
# ---------------------------------------------------------------------
rsql(
	'postgres', q(
CREATE PROCEDURE pwet_trace_long() LANGUAGE plpgsql AS $body$
BEGIN
    PERFORM pg_sleep(300);
END
$body$;
));
my $psql4 = $node->background_psql('postgres');
# capture first: the module registers its exit callback when it first
# attaches, before the temporary table's cleanup callback, so the cleanup
# runs first at exit and its transactions reach the ring
$psql4->query_safe('SET pg_wait_event_tracing.capture = trace;');
$psql4->query_safe('SELECT 1;');
$psql4->query_safe('CREATE TEMP TABLE pwet_trace_tmp (a int);');
my ($pid4, $pn4) = ids_of($psql4);
$mark = idle_mark($pn4);
$psql4->query_until(qr/calling/, "\\echo calling\nCALL pwet_trace_long();\n");
rpoll(
	'postgres', qq(
	SELECT wait_event = 'PgSleep' FROM pg_stat_activity WHERE pid = $pid4;
)) or die "backend $pid4 never slept inside the CALL";
rsql('postgres', "SELECT pg_terminate_backend($pid4);");
rpoll('postgres',
	"SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $pid4);")
  or die "backend $pid4 did not exit";
# psql has lost its connection; quit() can fail on the dead pipe.  Say so
# instead of hiding it.
eval { $psql4->quit; 1 } or note("quit of the terminated session: $@");
# the session is gone: nothing to probe, its ring was orphaned complete
$SESS{$pn4}{pwet_dirty} = 0;
$PROBE_AT{$pn4} = '9223372036854775807';

is(markers_after($pn4, $mark, 1, 'UtilityStart', 'UtilityEnd', @txn),
	'UtilityStart:0,TxnAbort:0,TxnCommit:0',
	'terminated inside a CALL: the exit abort and the temporary-table '
	  . 'cleanup commit say depth 0');
# A wait that was in progress when the error unwound it is forgotten by core
# without a record (pgstat_report_wait_end_abort()): the sleep the terminated
# CALL was in is not in the ring.  pg_sleep() can complete earlier waits (a
# latch wakeup restarts it), and those are in one bucket and all there.
my ($sleep_buckets, $sleep_calls, $sleep_raw) = split /\|/,
  rsql(
	'postgres', qq(
	SELECT count(DISTINCT statement_seq) || '|' || coalesce(sum(calls), 0)
	       || '|' || (SELECT count(*) FROM pg_get_wait_event_trace($pn4)
	                  WHERE seq > $mark AND wait_event = 'PgSleep')
	FROM pg_wait_event_trace_by_statement($pn4)
	WHERE wait_event = 'PgSleep' AND statement_seq > $mark;
));
cmp_ok($sleep_buckets, '<=', 1, '...the sleep waits that completed are in one bucket');
is($sleep_calls, $sleep_raw, '...and every PgSleep wait the CALL recorded');

# ---------------------------------------------------------------------
# (f) a parallel worker running a utility statement
# ---------------------------------------------------------------------
rsql(
	'postgres', q(
CREATE FUNCTION pwet_trace_show() RETURNS text
LANGUAGE plpgsql VOLATILE PARALLEL SAFE AS $body$
DECLARE
    v text;
BEGIN
    EXECUTE 'SHOW work_mem' INTO v;
    RETURN v;
END
$body$;
SELECT pg_stat_clear_orphaned_wait_event_rings();
));
my $psql5 = $node->background_psql('postgres');
$psql5->query_safe('SET pg_wait_event_tracing.capture = trace;');
my ($pid5, $pn5) = ids_of($psql5);
$psql5->query_safe('SET debug_parallel_query = on;');
like($psql5->query_safe('EXPLAIN (COSTS OFF) SELECT pwet_trace_show();'),
	qr/Gather/, 'the function runs under a Gather');
$psql5->query_safe('SELECT pwet_trace_show();');
$psql5->quit;

# the worker's ring: a ring of another process that saw the SHOW
my $worker_rings = qq(
	SELECT pn, owner_pid FROM generate_series(0, 1000) pn,
	     LATERAL pg_get_wait_event_trace(pn) t
	WHERE owner_pid <> $pid5 AND wait_event = 'UtilityStart');
rpoll('postgres',
	"SELECT EXISTS ($worker_rings);")
  or die 'no parallel worker ring with a UtilityStart';
my ($wpn) = split /\|/,
  rsql('postgres', "$worker_rings LIMIT 1;");
my $wmarkers = markers_after($wpn, -1, 1);
like($wmarkers, qr/UtilityStart:([1-9]\d*),UtilityEnd:\1/,
	'parallel worker: SHOW wrote UtilityStart and UtilityEnd');
like($wmarkers, qr/TxnCommit:0$/,
	'parallel worker: its transaction ends at depth 0');
unlike($wmarkers, qr/Idle|TxnCommit:[1-9]|TxnAbort:[1-9]/,
	'parallel worker: no Idle marker, no transaction end inside a utility')
  or diag($wmarkers);

# ---------------------------------------------------------------------
# Not ported yet: v17 sections (g) COPY FROM STDIN with a trigger, (h) cursors,
# (i) a suspended portal, (j) a schema off the search path, (k) capture
# switched in the middle of things (with the change list of the design, 8.2),
# (l) the silent frame callback, (m) parallel query at trace.  Each of them
# polls another session's ring for a marker while that session is idle or
# blocked mid-statement, which cannot be seen on this API before the session
# drains; the probe helpers above (wait_idle(), probe(), markers_after() and
# the rewriting of ring reads in rsql()) are what they need, one case at a
# time.  See consumer-c3-report.md.
# ---------------------------------------------------------------------

$node->stop;

done_testing();
