/*-------------------------------------------------------------------------
 *
 * pg_wait_event_tracing.c
 *	  Statistics-level wait-event collector on the drain-callback API.
 *
 * Core records every completed wait of a process that has enabled wait event
 * timing in a small backend-local buffer (utils/wait_event.h) and hands the
 * buffered records to registered consumers at safe points.  This module is
 * such a consumer.  Nothing here runs inside a wait site: the drain callback
 * accounts a batch of records into a per-process statistics payload that
 * lives in a DSA area and lets other sessions read it.  The callback is
 * throw-free: it takes no lock and allocates nothing, because the payload is
 * attached beforehand by reconcile, which is where locks and allocation (and
 * errors) belong.
 *
 * Lifecycle.  pwet_reconcile() is the sole owner of everything that has to
 * be switched on and off: the consumer registration, core's timing enable
 * flag, the transaction callback and the payload.  It is declarative: it
 * compares what the capture setting wants with the state flags below
 * (registered, we_enabled_timing, xact_registered, payload_attached) and
 * performs only the steps that are missing or superfluous, so any
 * interleaving of SET, SET LOCAL, commit, abort and reload converges.  It
 * runs
 *
 *   - at process start, when capture is configured at server start, from the
 *     init_backend_cb of a custom cumulative statistics kind (the only
 *     per-process start hook a preloaded library can reach in every process
 *     type, auxiliary ones included);
 *   - from the assign hook of pg_wait_event_tracing.capture, when the process
 *     is at a point where draining and allocating is allowed;
 *   - when a change that arrived at a point where it could not run (the
 *     assign hook under held interrupts, e.g. a SET LOCAL reverting during
 *     commit, or a process forked after the postmaster's setting changed) is
 *     completed: at XACT_EVENT_PRE_COMMIT/PRE_PREPARE, in the module's SQL
 *     functions, or at process exit.
 *
 * Reconcile also attaches the process's statistics payload (the DSA
 * allocation), so an attach failure is handled where errors are handled: it
 * turns capture off synchronously in the process, in every process type.  The
 * drain callback is throw-free: it only accounts a batch into an attached
 * payload and drops the batch if there is none (before the attach, or at
 * process exit).  It never registers, unregisters, enables or disables
 * anything.  A change that is still pending is harmless for the data: the
 * assign hook sets the level in the context tag copied into each record at
 * wait start, and the callback accounts a record by its own level (records
 * of waits that started after an "off" carry level 0 and are skipped).
 *
 * Error recovery.  Reconcile and its force-off fallback catch errors at
 * points that are not transaction boundaries.  Every entry point runs with
 * InterruptHoldoffCount == 0 (pwet_at_safe_point(), or process start), and
 * whoever holds an LWLock has interrupts held, so the caller holds no LWLock
 * and the catch may release all of them (the DSM registry, the DSA area and
 * pwet_lock can be held when the error is raised) before it puts back the
 * hold-off counters that ereport(ERROR) reset.
 *
 * Cost with capture = off (R0).  The custom statistics kind is registered
 * only if capture is configured on when the library is loaded, so a server
 * started with capture = off has no custom kind and the statistics flush and
 * snapshot code paths are untouched.  Per process the module then does
 * nothing at all at start; when the setting is changed to on at run time by
 * a reload the postmaster registers one transaction callback (at every reload
 * with capture on) so that processes forked afterwards complete the change,
 * and removes it again when the setting goes back to off.  Nothing runs per
 * statement, per transaction, per wait, per statistics flush or per
 * snapshot.  The one-time work of the library load is sizing the event index,
 * the shared memory request and the GUCs.  A process that enables capture and
 * later switches it off is brought back to exactly that state (the exit
 * callback stays registered and only clears the process's slot at exit).
 *
 * Processes forked after a run-time switch from off to on (the kind does not
 * exist then, so there is no start hook): a backend completes the pending
 * change in the commit of its start-up transaction, through the transaction
 * callback it inherited from the postmaster.  A process that runs no
 * transaction and is started after the switch (an auxiliary process restarted
 * after a crash, an I/O worker launched later, a restarted walreceiver, a
 * background worker that never connects to a database) starts without
 * capturing, and picks the setting up at the next reload: a plain
 * pg_reload_conf() is enough, because a reload runs the assign hook in every
 * process whose value comes from the configuration files, whether or not the
 * value changed.  (The autovacuum launcher also runs no start-up transaction,
 * but completes the change at its first own transaction.)  Under EXEC_BACKEND
 * there is no such gap: a child restores the postmaster's current value
 * before the library is preloaded in it, so it registers the kind and
 * captures from its start like a server that started with capture on.
 *
 * Coexistence edge.  The module disables core's timing only if it enabled it
 * and a buffer still exists.  If another consumer disables and later enables
 * timing again while this module is registered, the module cannot tell the
 * buffer apart from its own and its "off" disables the other consumer's
 * timing.
 *
 * The counters of a payload are plain int64 values read without atomics by
 * other sessions: approximate within a row, and on a 32-bit platform a read
 * can be torn when a counter crosses 2^32.
 *
 * Trace level.  At "trace" the module also keeps a per-process ring of
 * individual waits and statement markers in DSA.  Statement hooks (parse,
 * plan, executor start/run/finish/end, ProcessUtility) and a subtransaction
 * callback are installed by reconcile only when a process enters trace, and
 * removed again when the process leaves it if the global hook pointer is
 * still ours (otherwise they stay as inert pass-throughs that test the
 * level first).  The hooks do not touch the ring: a marker is appended to a
 * small backend-local queue and the 16-bit epoch of the context tag is
 * advanced, so a wait that starts afterwards carries the number of markers
 * queued before it.  The drain callback merges the queue and the records by
 * epoch, so ring order is program order, and synthesizes Idle and
 * IdleInTransaction markers from the tag bits of a ClientRead record.
 * Statement nesting depth is never stored: it is the number of this module's
 * ErrorContextCallback frames on error_context_stack, counted when a marker
 * is written.  The queue is flushed only right after a drain (a direct flush
 * would write markers before records that are still buffered); xact
 * callbacks run with interrupts held and only queue.
 *
 * Lifetime ledgers.  Besides the payload, which a reset clears and which is
 * freed when its process stops capturing, every ProcNumber that has ever
 * captured has a ledger: the number and total time of every wait it
 * accounted, per flat event and per LWLock tranche, plus overflow and
 * dropped pairs and the number of transactions that ended while capturing.
 * A ledger is allocated in the stats DSA area by reconcile, the first time a
 * process with that ProcNumber captures, and is never cleared or freed while
 * the server runs, so its successors keep adding to it and the sum of all
 * ledgers covers processes that have exited.  A server whose processes never
 * capture has none.  The drain callback updates it inside one changecount
 * bracket per batch; transaction ends are counted, only while the payload is
 * attached, in a backend-local pending counter that is added in the bracket
 * of the next batch (or at an off or at exit).  They count every top-level
 * COMMIT, ABORT and PREPARE of a capturing process that is not a parallel
 * worker: the start-up transaction of a process that captures from its start
 * (one commit per connection), the transactions of autovacuum and background
 * workers, and COMMIT PREPARED / ROLLBACK PREPARED as a commit of the
 * session that runs them.  The views pg_stat_wait_event_totals and
 * pg_stat_wait_event_totals_info show the sum of all ledgers minus the
 * baseline of the last pg_stat_reset_wait_event_totals(), which never
 * modifies a ledger; pg_wait_event_snapshot() gives the same as a jsonb
 * document for interval reports (see "Instance totals" below).
 *
 * Ledger memory is never returned while the server runs.  A ledger takes
 * 96 + 16 * (number of flat events) + 24 * hash_size bytes, hash_size being
 * the smallest power of two that is at least 32 and at least
 * 2 * max_tranches: about 20 KiB at the default max_tranches = 192, about
 * 3 MiB at the maximum, 65534.  The bound is that times the number of
 * ProcNumbers that have ever captured (at most MaxBackends +
 * NUM_AUXILIARY_PROCS, parallel and background workers included).  It is
 * dynamic shared memory of the stats DSA area, which stays allocated and
 * competes with other users of dynamic shared memory such as parallel query.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *	  contrib/pg_wait_event_tracing/pg_wait_event_tracing.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/parallel.h"
#include "access/xact.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_type_d.h"
#include "common/pg_prng.h"
#include "executor/executor.h"
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "nodes/queryjumble.h"
#include "optimizer/planner.h"
#include "parser/analyze.h"
#include "pgstat.h"
#include "port/atomics.h"
#include "port/pg_bitutils.h"
#include "portability/instr_time.h"
#include "storage/dsm_registry.h"
#include "storage/ipc.h"
#include "storage/locktag.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/procnumber.h"
#include "storage/shmem.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/backend_status.h"
#include "utils/builtins.h"
#include "utils/dsa.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/injection_point.h"
#include "utils/jsonb.h"
#include "utils/numeric.h"
#include "utils/pgstat_internal.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"
#include "utils/wait_classes.h"
#include "utils/wait_event.h"

/*
 * These checks sit before the include of utils/wait_event_timing.h: that
 * header exists only with the core patch, so on any other server the
 * include would stop the build before a check placed after it is reached.
 */
#if PG_VERSION_NUM < 200000
#error "pg_wait_event_tracing needs the wait-event drain API (CF 6984 v18)"
#endif
#ifndef WAIT_EVENT_MAX_CONSUMERS
#error "pg_wait_event_tracing needs the wait-event drain API (CF 6984 v18)"
#endif

#include "utils/wait_event_timing.h"

PG_MODULE_MAGIC_EXT(
					.name = "pg_wait_event_tracing",
					.version = PG_VERSION
);

PG_FUNCTION_INFO_V1(pg_stat_get_wait_event_timing);
PG_FUNCTION_INFO_V1(pg_stat_get_wait_event_timing_overflow);
PG_FUNCTION_INFO_V1(pg_stat_reset_wait_event_timing);
PG_FUNCTION_INFO_V1(pg_stat_reset_wait_event_timing_all);
PG_FUNCTION_INFO_V1(pg_wait_event_tracing_capacity);
PG_FUNCTION_INFO_V1(pg_wait_event_tracing_hooks_installed);
PG_FUNCTION_INFO_V1(pg_wait_event_tracing_get_processes);
PG_FUNCTION_INFO_V1(pg_wait_event_tracing_bench_drain);
PG_FUNCTION_INFO_V1(pg_wait_event_tracing_bench_trace);
PG_FUNCTION_INFO_V1(pg_get_backend_wait_event_trace);
PG_FUNCTION_INFO_V1(pg_get_wait_event_trace);
PG_FUNCTION_INFO_V1(pg_stat_clear_orphaned_wait_event_rings);

PGDLLEXPORT void _PG_init(void);

/*
 * Custom cumulative statistics kind used only for its init_backend_cb.  It
 * has no entries, no shared memory and no snapshot.  Development uses the
 * experimental kind id; a free id has to be reserved on
 * https://wiki.postgresql.org/wiki/CustomCumulativeStats before this module
 * is posted, and this define is the one place to change.  A duplicate id or
 * name makes pgstat_register_kind() fail startup with core's own error;
 * registration is never skipped silently.
 */
#define PWET_PGSTAT_KIND PGSTAT_KIND_EXPERIMENTAL

#define PWET_CONTROL_NAME "pg_wait_event_tracing"
#define PWET_CONTROL_STRUCT_NAME "pg_wait_event_tracing control"
#define PWET_STATS_DSA_NAME "pg_wait_event_tracing_stats"
#define PWET_TRACE_DSA_NAME "pg_wait_event_tracing_trace"
#define PWET_NUM_SLOTS (MaxBackends + NUM_AUXILIARY_PROCS)

#define PWET_HISTOGRAM_BUCKETS 32
#define PWET_IDX_LWLOCK (-2)
#define PWET_LWLOCK_EMPTY ((uint16) 0xFFFF)
#define PWET_WAIT_EVENT_CLASS_MASK 0xFF000000U
#define PWET_WAIT_EVENT_ID_MASK 0x0000FFFFU
#define PWET_RAW_CLASSES 12
#define PWET_HAS_STATS_PRIVS(role) \
	(has_privs_of_role(GetUserId(), ROLE_PG_READ_ALL_STATS) || \
	 has_privs_of_role(GetUserId(), role))

/* Capacities of the two classes whose events are registered at run time. */
#define PWET_EXTENSION_EVENTS 128
#define PWET_INJECTION_POINT_EVENTS 32

/*
 * The context tag that core copies into every record at wait start and never
 * interprets:
 *
 *   [31:21] MAGIC (0x5E7)  [20:19] LEVEL  [18] IN_UTILITY  [17] AFTER_STATEMENT
 *   [16] IN_XACT  [15:0] EPOCH
 *
 * LEVEL: 0 = off (the record is discarded), 1 = stats, 2 = trace, 3 reserved.
 * A record without the magic was tagged by someone else (another consumer in
 * the same process) and is accounted as stats.  The other fields mean
 * something only at LEVEL 2:
 *
 *   EPOCH           number of markers this process had queued, mod 2^16, when
 *                   the wait started: the record sits between marker EPOCH-1
 *                   and marker EPOCH
 *   AFTER_STATEMENT the last statement-level marker ended a top-level
 *                   statement (no executor or utility call is open)
 *   IN_UTILITY      a utility statement is running (COPY FROM STDIN waiting
 *                   for data is not idle)
 *   IN_XACT         a transaction that can still commit is open
 */
#define PWET_TAG_MAGIC			0x5E7
#define PWET_TAG_MAGIC_SHIFT	21
#define PWET_TAG_LEVEL_SHIFT	19
#define PWET_TAG_LEVEL_MASK		0x3
#define PWET_TAG_IN_UTILITY		(1U << 18)
#define PWET_TAG_AFTER_STMT		(1U << 17)
#define PWET_TAG_IN_XACT		(1U << 16)
#define PWET_TAG_EPOCH_MASK		0xFFFFU
#define PWET_TAG(level) \
	(((uint32) PWET_TAG_MAGIC << PWET_TAG_MAGIC_SHIFT) | \
	 ((uint32) (level) << PWET_TAG_LEVEL_SHIFT))
#define PWET_LEVEL_OFF			0
#define PWET_LEVEL_STATS		1
#define PWET_LEVEL_TRACE		2

/* Bits of PwetSlot.pub_flags, the state published for the process view */
#define PWET_PUB_REGISTERED		0x01
#define PWET_PUB_TIMING			0x02
#define PWET_PUB_FAILED			0x04
#define PWET_PUB_PENDING		0x08
#define PWET_PUB_XACT			0x10
#define PWET_PUB_LEVEL_SHIFT	8
#define PWET_PUB_HOOKS_SHIFT	16

typedef enum PwetCaptureLevel
{
	PWET_CAPTURE_OFF = 0,
	PWET_CAPTURE_STATS,
	PWET_CAPTURE_TRACE,
} PwetCaptureLevel;

typedef struct PwetTimingEntry
{
	int64		count;
	int64		total_ns;
	int64		max_ns;
	int64		histogram[PWET_HISTOGRAM_BUCKETS];
} PwetTimingEntry;

typedef struct PwetLWLockHashEntry
{
	uint16		tranche_id;
	uint16		dense_idx;
} PwetLWLockHashEntry;

typedef struct PwetLWLockHash
{
	int			num_used;
	int			hash_size;
	int			max_entries;
} PwetLWLockHash;

/*
 * Per-process statistics payload, allocated in the stats DSA area only for a
 * process that has captured something.  The header is followed by the flat
 * events (one PwetTimingEntry per dense event index, see "Event index"
 * below), the LWLock tranche hash entries and the tranche rows.
 *
 * The single writer is the owning process; other sessions copy the payload
 * with the struct_seq protocol of pwet_copy_stable().
 */
typedef struct PwetStats
{
	/*
	 * Structural sequence counter: odd while the owner is inserting a
	 * tranche, clearing the table or (re)initializing the whole payload, even
	 * otherwise.  Ordinary counter updates never touch it.  A reader copying
	 * the payload validates the copy against the SHARED value; see
	 * pwet_copy_stable().  Kept outside the "body" below so a payload
	 * reinitialization never rewinds it.
	 */
	pg_atomic_uint32 struct_seq;
	int64		reset_count;
	PwetLWLockHash lwlock_hash;
	int64		lwlock_overflow_count;
	int64		flat_overflow_count;

	/* waits that did not fit the core buffer: only their count and time */
	int64		dropped_waits;
	int64		dropped_ns;
} PwetStats;

/*
 * Lifetime ledger of one ProcNumber, in the stats DSA area (see the header
 * comment).  The header is followed by nflat PwetTotal pairs, one per dense
 * event index (the payload's index), and by hash_size dictionary cells for
 * LWLock tranches: an admitted tranche keeps its cell for good, and up to
 * max_tranches are admitted; the others go to the LWLock overflow pair.
 *
 * Single writer: the process that owns the ProcNumber, and only between the
 * attach in reconcile and its exit callback, which runs before ProcKill()
 * releases the ProcNumber.  A writer brackets its updates with changecount
 * (odd while it writes), once per batch.  A reader reads a ledger in parts
 * without a lock and keeps a part only if changecount was even and
 * unchanged around it (pwet_ledger_read()), which also protects the 64-bit
 * fields on 32-bit platforms; it assumes it is not descheduled across 2^31
 * brackets of one ledger.  A counter that would exceed what a bigint holds
 * makes the ledger invalid (sticky) instead of wrapping.
 */
typedef struct PwetTotal
{
	uint64		calls;
	uint64		total_ns;
} PwetTotal;

/* One dictionary cell; tranche_plus1 == 0: empty */
typedef struct PwetLedgerCell
{
	uint32		tranche_plus1;
	uint32		pad;
	PwetTotal	total;
} PwetLedgerCell;

typedef struct PwetLedger
{
	pg_atomic_uint32 changecount;
	uint32		invalid;		/* sticky: a counter would exceed bigint */
	uint32		invalid_events; /* updates refused, saturating */
	uint32		num_used;		/* dictionary cells in use */
	int32		nflat;			/* dimensions, for readers to check */
	int32		hash_size;
	PwetTotal	lwlock_overflow;	/* tranches that did not fit */
	PwetTotal	flat_overflow;	/* events outside the flat table */
	PwetTotal	dropped;		/* waits core dropped (buffer full) */
	uint64		xact_commit;	/* transactions ended while capturing */
	uint64		xact_abort;
	uint64		xact_prepare;
} PwetLedger;

#define PWET_XACT_COMMIT 0
#define PWET_XACT_ABORT 1
#define PWET_XACT_PREPARE 2

/*
 * Trace ring.  Record types: 0 wait, 1 QueryStart, 3 ExecStart, 4 ExecEnd,
 * 5 UtilityStart, 6 UtilityEnd, 7 TxnCommit, 8 TxnAbort, 9 Idle,
 * 10 IdleInTransaction, 11 Dropped (type 2 is unused, as in the earlier
 * implementation).  Field use by type:
 *
 *   wait      a = wait_event_info, b = duration_ns; timestamp = wait end
 *   markers   a = query_id, b = depth (executor depth for the statement
 *             markers, utility depth for TxnCommit/TxnAbort, 0 for Idle)
 *   Dropped   a = number of waits core dropped, b = their total time
 *
 * seq is position-encoded: while record number pos is written it is
 * 2 * pos + 1, afterwards 2 * pos + 2, so a reader accepts a slot only if it
 * holds exactly the record it expects, before and after copying it.
 */
#define PWET_TRACE_WAIT 0
#define PWET_TRACE_QUERY_START 1
#define PWET_TRACE_EXEC_START 3
#define PWET_TRACE_EXEC_END 4
#define PWET_TRACE_UTILITY_START 5
#define PWET_TRACE_UTILITY_END 6
#define PWET_TRACE_TXN_COMMIT 7
#define PWET_TRACE_TXN_ABORT 8
#define PWET_TRACE_IDLE 9
#define PWET_TRACE_IDLE_IN_XACT 10
#define PWET_TRACE_DROPPED 11

#define PWET_TRACE_FREE 0
#define PWET_TRACE_ACTIVE 1
#define PWET_TRACE_ORPHANED 2

typedef struct PwetTraceRecord
{
	pg_atomic_uint32 seq;
	uint8		record_type;
	uint8		pad[3];
	int64		timestamp_ns;
	int64		a;
	int64		b;
} PwetTraceRecord;

StaticAssertDecl(sizeof(PwetTraceRecord) == 32,
				 "PwetTraceRecord must be exactly 32 bytes");

/* A record as copied out by a reader */
typedef struct PwetTraceCopy
{
	uint8		record_type;
	int64		timestamp_ns;
	int64		a;
	int64		b;
} PwetTraceCopy;

typedef struct PwetTraceState
{
	pg_atomic_uint64 write_pos;
	uint32		ring_mask;
	uint32		pad;
	PwetTraceRecord records[FLEXIBLE_ARRAY_MEMBER];
} PwetTraceState;

/* A statement marker waiting in the backend-local queue */
typedef struct PwetQueuedMarker
{
	uint64		seq;			/* marker number, the epoch it opens */
	int64		ts_ns;
	int64		query_id;
	int32		depth;
	uint8		type;
} PwetQueuedMarker;

#define PWET_QUEUE_SIZE 256
#define PWET_QUEUE_FLUSH_AT 192
/* the window between the oldest queued marker and the next stays below */
#define PWET_EPOCH_CLAMP 32767

/*
 * One entry per possible ProcNumber, always resident in fixed shared memory.
 *
 * owner_pid/owner_start identify the process that owns this slot's published
 * state and payload.  Writer protocol: owner_start, write barrier, owner_pid;
 * clearing writes owner_pid = 0 first, then a barrier.  A lock-free reader
 * reads owner_pid, a read barrier, owner_start, compares them with the live
 * PgBackendStatus entry of the ProcNumber, and re-reads both after copying.
 * stats_ptr and reset requests are protected by pwet_lock.
 *
 * pub_flags and the pub_* counters are the state the owning process
 * publishes for pg_wait_event_tracing_processes(); nothing is published, and
 * the slot is not touched, by a process that never enables capture.
 */
typedef struct PwetSlot
{
	dsa_pointer stats_ptr;		/* InvalidDsaPointer when no payload */
	pg_atomic_uint32 owner_pid; /* 0 when unowned */
	pg_atomic_uint64 owner_start;	/* MyStartTimestamp of the owner */
	pg_atomic_uint32 generation;	/* bumped on every payload (un)attach */
	pg_atomic_uint32 reset_generation;	/* bumped by a reset request */
	pg_atomic_uint32 pub_flags;
	pg_atomic_uint64 pub_drains;
	pg_atomic_uint64 pub_records;
	pg_atomic_uint64 pub_dropped_waits;
	pg_atomic_uint64 pub_dropped_ns;
	pg_atomic_uint64 pub_markers_dropped;

	/*
	 * The lifetime ledger of this ProcNumber, set once by the first process
	 * with this ProcNumber that captures (under pwet_lock) and never changed
	 * or freed afterwards.
	 */
	dsa_pointer ledger_ptr;

	/*
	 * The trace ring has its own ownership token: on exit it is orphaned, not
	 * freed, and keeps its producer's identity until a successor reclaims it
	 * or an administrator sweeps it.  Protected by pwet_lock; the unlocked
	 * reads of trace_state are only shortcuts.
	 */
	dsa_pointer trace_ptr;
	uint8		trace_state;	/* PWET_TRACE_FREE/ACTIVE/ORPHANED */
	int			trace_owner_pid;
	TimestampTz trace_owner_start;
} PwetSlot;

typedef struct PwetDenseClass
{
	uint32		class_id;
	const char *name;
	int			capacity;		/* >0: fixed capacity, 0: probe, -1: Lock */
} PwetDenseClass;

#define PWET_PROBE (0)
#define PWET_LOCK_CLASS (-1)

/*
 * The classes that get a flat per-event row, in the order of the dense index.
 * LWLock is not here: its tranches go to the per-process hash.
 */
static const PwetDenseClass pwet_dense_classes[] = {
	{PG_WAIT_LOCK, "Lock", PWET_LOCK_CLASS},
	{PG_WAIT_BUFFER, "Buffer", PWET_PROBE},
	{PG_WAIT_ACTIVITY, "Activity", PWET_PROBE},
	{PG_WAIT_CLIENT, "Client", PWET_PROBE},
	{PG_WAIT_EXTENSION, "Extension", PWET_EXTENSION_EVENTS},
	{PG_WAIT_IPC, "IPC", PWET_PROBE},
	{PG_WAIT_TIMEOUT, "Timeout", PWET_PROBE},
	{PG_WAIT_IO, "IO", PWET_PROBE},
	{PG_WAIT_INJECTIONPOINT, "InjectionPoint", PWET_INJECTION_POINT_EVENTS},
};

#define PWET_NUM_DENSE_CLASSES lengthof(pwet_dense_classes)

static const struct config_enum_entry pwet_capture_options[] = {
	{"off", PWET_CAPTURE_OFF, false},
	{"stats", PWET_CAPTURE_STATS, false},
	{"trace", PWET_CAPTURE_TRACE, false},
	{NULL, 0, false}
};

/* GUCs */
static int	pwet_capture = PWET_CAPTURE_OFF;
static int	pwet_max_tranches = 192;

/* capacity of core's local buffer at trace */
static int	pwet_trace_buffer_records = WAIT_EVENT_BUF_DEFAULT_CAP;
static bool pwet_drain_at_idle = false;
static int	pwet_trace_ring_size = 4096;	/* KB, power of two */

/*
 * Event index.  Sized once in _PG_init() from the running binary, so every
 * process of one server computes the same table.  pwet_class_base/_n map a
 * wait class byte to its slice of the flat events; the LWLock class is
 * handled apart.
 */
static int	pwet_class_base[PWET_RAW_CLASSES];
static int	pwet_class_n[PWET_RAW_CLASSES];
static int	pwet_nflat = 0;

/* Shared state */
static PwetSlot *pwet_ctl;
static LWLock *pwet_lock;
static dsa_area *pwet_stats_dsa;
static dsa_area *pwet_trace_dsa;

/*
 * Process-local lifecycle state.  The first block is what pwet_reconcile()
 * compares against the wanted level.
 */
static int	pwet_wanted = PWET_CAPTURE_OFF; /* what the setting asks for */
static int	pwet_level = PWET_CAPTURE_OFF;	/* what reconcile realized */
static bool pwet_registered = false;	/* our consumer is in core's registry */
static bool pwet_we_enabled_timing = false; /* we turned core's timing on */
static bool pwet_xact_registered = false;	/* the stats-level callback */
static bool pwet_trace_xact_registered = false; /* the trace-only callback */
static bool pwet_enable_attempted = false;	/* enable started, not completed */
static uint32 pwet_hooks_installed = 0; /* bitmask of statement hooks */
static bool pwet_subxact_registered = false;
static int	pwet_buf_cap = 0;	/* capacity we asked core for */
static PwetStats *pwet_my_stats = NULL; /* payload attached */

/*
 * The ledger this process writes: attached by reconcile before the payload
 * (so a payload never exists without it) and let go after it; closed for
 * good at exit.  Transaction ends counted since the last batch wait in
 * pwet_pending_xact until a bracket adds them.
 */
static PwetLedger *pwet_my_ledger = NULL;
static bool pwet_ledger_closed = false; /* read only by an assertion */
static int	pwet_ledger_hash_size = 0;

/*
 * In the linked x86-64 library this array crosses a 64-byte line: [2] starts
 * the next one.  Accepted as an exception to layout rule 2a: the transaction
 * callback and the drain path, which touch it, read both lines anyway.
 */
static uint64 pwet_pending_xact[3];
static bool pwet_xact_pending = false;
static PwetTraceState *pwet_my_ring = NULL; /* trace ring attached */
static dsa_pointer pwet_attaching_ring_ptr = InvalidDsaPointer;
static uint32 pwet_trace_records_per_ring = 0;

/* The context tag, kept as shadow fields (see PWET_TAG_*) */
static uint32 pwet_tag_level = PWET_LEVEL_OFF;
static uint32 pwet_tag_flags = 0;	/* IN_UTILITY | AFTER_STMT | IN_XACT */

/* Marker queue: backend-local, merged into the ring by the drain callback */
static PwetQueuedMarker *pwet_queue = NULL;
static int	pwet_queue_head = 0;
static int	pwet_queue_count = 0;
static uint64 pwet_marker_seq_next = 0; /* markers queued, never restarts */
static uint64 pwet_last_idle_epoch = UINT64_MAX;
static uint64 pwet_n_markers_dropped = 0;

static bool pwet_reconcile_pending = false;
static bool pwet_reconcile_failed = false;
static bool pwet_forced_off = false;	/* attach failed: off until a SET */
static bool pwet_in_callback = false;
static bool pwet_in_reconcile = false;
static bool pwet_kind_registered = false;	/* custom stats kind registered */
static bool pwet_backend_ready = false; /* init_backend_cb has run */
static bool pwet_exit_registered = false;
static bool pwet_exiting = false;
static bool pwet_identity_set = false;	/* slot identity published */
static bool pwet_drain_interval_armed = false;

/* process-local counters, published once per batch */
static uint64 pwet_n_drains = 0;
static uint64 pwet_n_records = 0;
static uint64 pwet_n_dropped_waits = 0;
static uint64 pwet_n_dropped_ns = 0;

static uint32 pwet_last_reset_generation = 0;
static dsa_pointer pwet_attaching_ptr = InvalidDsaPointer;

static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;

static void pwet_pgstat_init_backend(void);
static void pwet_exit(int code, Datum arg);
static void pwet_xact_callback(XactEvent event, void *arg);
static void pwet_trace_xact_callback(XactEvent event, void *arg);
static void pwet_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
								  SubTransactionId parentSubid, void *arg);
static void pwet_drain_cb(const WaitEventRecord *records, int nrecords,
						  uint64 dropped_count, uint64 dropped_ns, void *arg);
static void pwet_reconcile(void);
static void pwet_reconcile_if_pending(void);
static void pwet_assign_capture(int newval, void *extra);
static void pwet_publish_flags(void);

/* ----------------------------------------------------------------------
 * Payload layout
 * ----------------------------------------------------------------------
 */

static int
pwet_hash_size_for(int max_entries)
{
	int			size = 32;

	while (size < max_entries * 2)
		size <<= 1;
	return size;
}

static Size
pwet_stats_payload_size(int max_entries)
{
	int			hash_size = pwet_hash_size_for(max_entries);

	return add_size(sizeof(PwetStats),
					add_size(mul_size(pwet_nflat, sizeof(PwetTimingEntry)),
							 add_size(mul_size(hash_size,
											   sizeof(PwetLWLockHashEntry)),
									  mul_size(max_entries,
											   sizeof(PwetTimingEntry)))));
}

static inline PwetTimingEntry *
pwet_flat_events(PwetStats *state)
{
	return (PwetTimingEntry *) ((char *) state + sizeof(PwetStats));
}

static inline PwetLWLockHashEntry *
pwet_lwlock_hash_entries(PwetStats *state)
{
	return (PwetLWLockHashEntry *)
		((char *) state + sizeof(PwetStats) +
		 (Size) pwet_nflat * sizeof(PwetTimingEntry));
}

static inline PwetTimingEntry *
pwet_lwlock_hash_events(PwetStats *state)
{
	return (PwetTimingEntry *)
		((char *) pwet_lwlock_hash_entries(state) +
		 (Size) state->lwlock_hash.hash_size * sizeof(PwetLWLockHashEntry));
}

/* Offset of the first payload byte that a reinitialization may zero. */
#define PWET_STATS_BODY_OFFSET offsetof(PwetStats, reset_count)

/*
 * Structural bracket (single writer, the owning process): struct_seq is odd
 * while the table structure -- which tranche a row belongs to, num_used --
 * or the whole payload is being changed, so a lock-free reader can tell that
 * a copy it took spans such a change and discard it.  Used only for the rare
 * structural operations (tranche insertion, reset, reinitialization), never
 * for an ordinary counter update or lookup hit.  The drain callback opens it
 * at most once per batch.  No ereport or allocation may happen inside.
 */
static inline void
pwet_struct_begin(PwetStats *state)
{
	uint32		seq = pg_atomic_read_u32(&state->struct_seq);

	Assert((seq & 1) == 0);
	pg_atomic_write_u32(&state->struct_seq, seq + 1);
	pg_write_barrier();
}

static inline void
pwet_struct_end(PwetStats *state)
{
	uint32		seq = pg_atomic_read_u32(&state->struct_seq);

	Assert((seq & 1) == 1);
	pg_write_barrier();
	pg_atomic_write_u32(&state->struct_seq, seq + 1);
}

static void
pwet_lwlock_hash_clear(PwetStats *state)
{
	PwetLWLockHash *hash = &state->lwlock_hash;
	PwetLWLockHashEntry *entries = pwet_lwlock_hash_entries(state);
	PwetTimingEntry *events = pwet_lwlock_hash_events(state);
	int			i;

	hash->num_used = 0;
	memset(events, 0, (Size) hash->max_entries * sizeof(PwetTimingEntry));
	for (i = 0; i < hash->hash_size; i++)
	{
		entries[i].tranche_id = PWET_LWLOCK_EMPTY;
		entries[i].dense_idx = 0;
	}
}

/*
 * Reset every statistic of the owner's own payload as one structural
 * bracket: a reader that sampled the table before it must not pair an old
 * tranche row with counters of whatever is inserted into the same dense slot
 * afterwards.
 */
static void
pwet_stats_reset(PwetStats *state)
{
	pwet_struct_begin(state);
	memset(pwet_flat_events(state), 0,
		   (Size) pwet_nflat * sizeof(PwetTimingEntry));
	pwet_lwlock_hash_clear(state);
	state->reset_count++;
	state->lwlock_overflow_count = 0;
	state->flat_overflow_count = 0;
	state->dropped_waits = 0;
	state->dropped_ns = 0;
	pwet_struct_end(state);
}

/*
 * (Re)initialize a payload for max_entries tranches, exactly as a new payload
 * starts.  struct_seq is deliberately preserved and only advanced.  The
 * caller guarantees struct_seq was initialized.
 */
static void
pwet_stats_reinit(PwetStats *payload, int max_entries)
{
	int			hash_size = pwet_hash_size_for(max_entries);
	PwetLWLockHashEntry *entries;
	int			i;

	pwet_struct_begin(payload);
	memset((char *) payload + PWET_STATS_BODY_OFFSET, 0,
		   pwet_stats_payload_size(max_entries) - PWET_STATS_BODY_OFFSET);
	payload->lwlock_hash.num_used = 0;
	payload->lwlock_hash.hash_size = hash_size;
	payload->lwlock_hash.max_entries = max_entries;
	entries = pwet_lwlock_hash_entries(payload);
	for (i = 0; i < hash_size; i++)
		entries[i].tranche_id = PWET_LWLOCK_EMPTY;
	pwet_struct_end(payload);
}

/*
 * Find, or insert on first use, the row of tranche_id.  The loop is bounded
 * by hash_size, not by a probe limit: with the table full, an admitted
 * tranche can sit arbitrarily far from its home slot and must still be
 * found, while a tranche not yet admitted ends at an EMPTY slot (half
 * occupancy guarantees one) and is refused there.  An insertion is
 * structural: it runs inside the bracket (opened here if *in_bracket is
 * false, and left open for the caller to close at the end of its batch),
 * writing dense_idx before tranche_id; the hit path touches no sequence
 * counter.
 */
static PwetTimingEntry *
pwet_lwlock_lookup(PwetStats *state, uint16 tranche_id, bool *in_bracket)
{
	PwetLWLockHash *hash = &state->lwlock_hash;
	PwetLWLockHashEntry *entries = pwet_lwlock_hash_entries(state);
	PwetTimingEntry *events = pwet_lwlock_hash_events(state);
	uint32		hash_value = (uint32) tranche_id * 2654435761U;
	int			slot = hash_value & (hash->hash_size - 1);
	int			i;

	/* the empty-slot marker is also a valid tranche id: never admit it */
	if (tranche_id == PWET_LWLOCK_EMPTY)
		return NULL;

	for (i = 0; i < hash->hash_size; i++)
	{
		PwetLWLockHashEntry *entry = &entries[slot];

		if (entry->tranche_id == tranche_id)
			return &events[entry->dense_idx];

		if (entry->tranche_id == PWET_LWLOCK_EMPTY)
		{
			int			dense_idx;

			if (hash->num_used >= hash->max_entries)
				return NULL;

			if (!*in_bracket)
			{
				pwet_struct_begin(state);
				*in_bracket = true;
			}
			dense_idx = hash->num_used++;
			entry->dense_idx = dense_idx;
			entry->tranche_id = tranche_id;
			return &events[dense_idx];
		}

		slot = (slot + 1) & (hash->hash_size - 1);
	}

	return NULL;
}

/*
 * Index of a wait event in the flat events, PWET_IDX_LWLOCK for a LWLock
 * tranche, or -1 for an event outside the table (counted as flat overflow).
 */
static inline int
pwet_event_index(uint32 wait_event_info)
{
	uint32		class_byte = wait_event_info >> 24;
	uint32		event_id = wait_event_info & PWET_WAIT_EVENT_ID_MASK;

	if ((wait_event_info & PWET_WAIT_EVENT_CLASS_MASK) == PG_WAIT_LWLOCK)
		return PWET_IDX_LWLOCK;
	if (class_byte >= PWET_RAW_CLASSES)
		return -1;
	if (event_id >= (uint32) pwet_class_n[class_byte])
		return -1;
	return pwet_class_base[class_byte] + (int) event_id;
}

static inline int
pwet_timing_bucket(int64 duration_ns)
{
	int			bucket;

	if (duration_ns < 1024)
		return 0;

	bucket = pg_leftmost_one_pos64((uint64) duration_ns) - 9;
	if (bucket >= PWET_HISTOGRAM_BUCKETS)
		bucket = PWET_HISTOGRAM_BUCKETS - 1;
	return bucket;
}

/*
 * Size the event index from the running binary (anchor: dense index).  Only
 * the generated classes are probed with pgstat_get_wait_event(), which
 * answers "unknown wait event" for an id past the last one.  Extension and
 * InjectionPoint are never probed: their names are resolved through the
 * custom-event table, which takes a lock and raises an error for an unknown
 * id, and in the postmaster's _PG_init() shared memory does not exist yet.
 * Lock answers "???" for any id, so it is sized from the lock tag types.
 * LWLock tranches have their own hash.
 */
static void
pwet_size_event_index(void)
{
	int			base = 0;
	int			i;

	memset(pwet_class_base, 0, sizeof(pwet_class_base));
	memset(pwet_class_n, 0, sizeof(pwet_class_n));

	for (i = 0; i < (int) PWET_NUM_DENSE_CLASSES; i++)
	{
		const PwetDenseClass *c = &pwet_dense_classes[i];
		uint32		class_byte = c->class_id >> 24;
		int			n = 0;

		Assert(class_byte < PWET_RAW_CLASSES);

		if (c->capacity == PWET_LOCK_CLASS)
			n = LOCKTAG_LAST_TYPE + 1;
		else if (c->capacity > 0)
			n = c->capacity;
		else
		{
			/* the ids are consecutive from 0; stop at the first unknown */
			while (n < 4096)
			{
				const char *name = pgstat_get_wait_event(c->class_id | (uint32) n);

				if (name == NULL || strcmp(name, "unknown wait event") == 0)
					break;
				n++;
			}
		}

		pwet_class_base[class_byte] = base;
		pwet_class_n[class_byte] = n;
		base += n;
	}
	pwet_nflat = base;
}

/* ----------------------------------------------------------------------
 * Shared memory
 * ----------------------------------------------------------------------
 */

static void
pwet_shmem_request(void)
{
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();

	RequestAddinShmemSpace(mul_size(PWET_NUM_SLOTS, sizeof(PwetSlot)));
	RequestNamedLWLockTranche(PWET_CONTROL_NAME, 1);
}

static void
pwet_shmem_startup(void)
{
	bool		found;

	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();

	pwet_lock = &(GetNamedLWLockTranche(PWET_CONTROL_NAME))->lock;
	pwet_ctl = (PwetSlot *) ShmemInitStruct(PWET_CONTROL_STRUCT_NAME,
											mul_size(PWET_NUM_SLOTS,
													 sizeof(PwetSlot)),
											&found);
	if (!found)
	{
		int			i;

		for (i = 0; i < PWET_NUM_SLOTS; i++)
		{
			PwetSlot   *s = &pwet_ctl[i];

			s->stats_ptr = InvalidDsaPointer;
			pg_atomic_init_u32(&s->owner_pid, 0);
			pg_atomic_init_u64(&s->owner_start, 0);
			pg_atomic_init_u32(&s->generation, 0);
			pg_atomic_init_u32(&s->reset_generation, 0);
			pg_atomic_init_u32(&s->pub_flags, 0);
			pg_atomic_init_u64(&s->pub_drains, 0);
			pg_atomic_init_u64(&s->pub_records, 0);
			pg_atomic_init_u64(&s->pub_dropped_waits, 0);
			pg_atomic_init_u64(&s->pub_dropped_ns, 0);
			pg_atomic_init_u64(&s->pub_markers_dropped, 0);
			s->ledger_ptr = InvalidDsaPointer;
			s->trace_ptr = InvalidDsaPointer;
			s->trace_state = PWET_TRACE_FREE;
			s->trace_owner_pid = 0;
			s->trace_owner_start = 0;
		}
	}
}

/*
 * Attach to the stats DSA area.  GetNamedDSA() manages its own tranche and
 * creation lock; the result only has to be remembered.  May throw.
 */
static bool
pwet_ensure_stats_dsa(void)
{
	bool		found;

	if (pwet_stats_dsa != NULL)
		return true;

	pwet_stats_dsa = GetNamedDSA(PWET_STATS_DSA_NAME, &found);
	return pwet_stats_dsa != NULL;
}

/* ----------------------------------------------------------------------
 * Slot identity and published state
 * ----------------------------------------------------------------------
 */

/*
 * Make this process the owner of its slot.  Published counters are zeroed
 * first, so a reader that matches the new identity never sees a
 * predecessor's numbers.
 */
static void
pwet_identity_publish(void)
{
	PwetSlot   *slot;

	if (pwet_identity_set)
		return;
	Assert(pwet_ctl != NULL && MyProcNumber < PWET_NUM_SLOTS);
	slot = &pwet_ctl[MyProcNumber];

	pg_atomic_write_u32(&slot->pub_flags, 0);
	pg_atomic_write_u64(&slot->pub_drains, 0);
	pg_atomic_write_u64(&slot->pub_records, 0);
	pg_atomic_write_u64(&slot->pub_dropped_waits, 0);
	pg_atomic_write_u64(&slot->pub_dropped_ns, 0);
	pg_atomic_write_u64(&slot->pub_markers_dropped, 0);

	pg_atomic_write_u64(&slot->owner_start, (uint64) MyStartTimestamp);
	pg_write_barrier();
	pg_atomic_write_u32(&slot->owner_pid, (uint32) MyProcPid);
	pwet_identity_set = true;
}

/* Give the slot up: pid first, then a barrier, then the rest. */
static void
pwet_identity_clear(void)
{
	PwetSlot   *slot;

	if (!pwet_identity_set)
		return;
	slot = &pwet_ctl[MyProcNumber];
	pg_atomic_write_u32(&slot->owner_pid, 0);
	pg_write_barrier();
	pg_atomic_write_u32(&slot->pub_flags, 0);
	pwet_identity_set = false;
}

static uint32
pwet_flags_now(void)
{
	uint32		flags = 0;

	if (pwet_registered)
		flags |= PWET_PUB_REGISTERED;
	if (wait_event_report_state.buf != NULL)
		flags |= PWET_PUB_TIMING;
	if (pwet_reconcile_failed)
		flags |= PWET_PUB_FAILED;
	if (pwet_reconcile_pending)
		flags |= PWET_PUB_PENDING;
	if (pwet_xact_registered || pwet_trace_xact_registered)
		flags |= PWET_PUB_XACT;
	flags |= (uint32) pwet_level << PWET_PUB_LEVEL_SHIFT;
	flags |= pwet_hooks_installed << PWET_PUB_HOOKS_SHIFT;
	return flags;
}

static void
pwet_publish_flags(void)
{
	if (!pwet_identity_set)
		return;
	pg_atomic_write_u32(&pwet_ctl[MyProcNumber].pub_flags, pwet_flags_now());
}

static void
pwet_publish_counters(void)
{
	PwetSlot   *slot;

	if (!pwet_identity_set)
		return;
	slot = &pwet_ctl[MyProcNumber];
	pg_atomic_write_u64(&slot->pub_drains, pwet_n_drains);
	pg_atomic_write_u64(&slot->pub_records, pwet_n_records);
	pg_atomic_write_u64(&slot->pub_dropped_waits, pwet_n_dropped_waits);
	pg_atomic_write_u64(&slot->pub_dropped_ns, pwet_n_dropped_ns);
}

/*
 * Counters that ereport(ERROR) resets before it jumps to the handler.
 * Reconcile and the assign hook catch errors at points that are not
 * transaction boundaries, so a handler that carries on must put the counters
 * back to what they were at PG_TRY.
 */
typedef struct PwetHoldoffs
{
	uint32		interrupt;
	uint32		query_cancel;
	uint32		crit_section;
} PwetHoldoffs;

static inline void
pwet_save_holdoffs(PwetHoldoffs *h)
{
	h->interrupt = InterruptHoldoffCount;
	h->query_cancel = QueryCancelHoldoffCount;
	h->crit_section = CritSectionCount;
}

static inline void
pwet_restore_holdoffs(const PwetHoldoffs *h)
{
	InterruptHoldoffCount = h->interrupt;
	QueryCancelHoldoffCount = h->query_cancel;
	CritSectionCount = h->crit_section;
}

/* ----------------------------------------------------------------------
 * Payload attach and release
 * ----------------------------------------------------------------------
 */

/*
 * Allocate and publish this process's payload.  May throw: DSA attach or
 * creation can fail, and the injection point is there for tests.  Nothing is
 * published in the control slot until everything has succeeded; a failure
 * after the DSA allocation frees it again in the caller's error handler
 * (pwet_attaching_ptr).
 */
static void
pwet_attach_payload(void)
{
	PwetSlot   *slot = &pwet_ctl[MyProcNumber];
	PwetStats  *state;
	dsa_pointer ptr;

	INJECTION_POINT("pg-wait-event-tracing-attach", NULL);

	if (!pwet_ensure_stats_dsa())
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("could not attach to the wait event statistics memory")));

	ptr = dsa_allocate_extended(pwet_stats_dsa,
								pwet_stats_payload_size(pwet_max_tranches),
								DSA_ALLOC_ZERO | DSA_ALLOC_NO_OOM);
	if (!DsaPointerIsValid(ptr))
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("out of shared memory for wait event statistics")));
	pwet_attaching_ptr = ptr;

	state = dsa_get_address(pwet_stats_dsa, ptr);

	/*
	 * Not yet published: no reader can reach it before the slot update below,
	 * so the bracket inside only leaves struct_seq even.
	 */
	pg_atomic_init_u32(&state->struct_seq, 0);
	pwet_stats_reinit(state, pwet_max_tranches);

	pwet_identity_publish();

	/* test point with pwet_lock held; loaded here, run through the cache */
	INJECTION_POINT_LOAD("pg-wait-event-tracing-attach-locked");
	LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
	INJECTION_POINT_CACHED("pg-wait-event-tracing-attach-locked", NULL);
	if (DsaPointerIsValid(slot->stats_ptr))
		dsa_free(pwet_stats_dsa, slot->stats_ptr);
	slot->stats_ptr = ptr;
	pg_atomic_fetch_add_u32(&slot->generation, 1);
	pwet_last_reset_generation = pg_atomic_read_u32(&slot->reset_generation);
	LWLockRelease(pwet_lock);

	pwet_attaching_ptr = InvalidDsaPointer;
	pwet_my_stats = state;
}

/* Drop the payload.  The slot identity stays until process exit.  May throw. */
static void
pwet_release_payload(void)
{
	PwetSlot   *slot;

	if (pwet_ctl == NULL || !pwet_identity_set || pwet_stats_dsa == NULL)
	{
		pwet_my_stats = NULL;
		return;
	}

	slot = &pwet_ctl[MyProcNumber];
	LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
	if (DsaPointerIsValid(slot->stats_ptr))
	{
		dsa_free(pwet_stats_dsa, slot->stats_ptr);
		slot->stats_ptr = InvalidDsaPointer;
		pg_atomic_fetch_add_u32(&slot->generation, 1);
	}
	LWLockRelease(pwet_lock);

	/* only now: a failed release leaves the payload where it is */
	pwet_my_stats = NULL;
}

/* ----------------------------------------------------------------------
 * Lifetime ledgers
 * ----------------------------------------------------------------------
 */

static Size
pwet_ledger_size(void)
{
	return add_size(sizeof(PwetLedger),
					add_size(mul_size(pwet_nflat, sizeof(PwetTotal)),
							 mul_size(pwet_ledger_hash_size,
									  sizeof(PwetLedgerCell))));
}

static inline PwetTotal *
pwet_ledger_flat(PwetLedger *l)
{
	return (PwetTotal *) ((char *) l + sizeof(PwetLedger));
}

static inline PwetLedgerCell *
pwet_ledger_cells(PwetLedger *l)
{
	return (PwetLedgerCell *) ((char *) l + sizeof(PwetLedger) +
							   (Size) pwet_nflat * sizeof(PwetTotal));
}

/*
 * Write bracket, single writer: changecount is odd while the ledger changes.
 * Only plain stores may sit inside: nothing that can throw, and no nested
 * bracket.
 */
static pg_always_inline void
pwet_ledger_begin(PwetLedger *l)
{
	uint32		cc = pg_atomic_read_u32(&l->changecount);

	Assert((cc & 1) == 0);
	pg_atomic_write_u32(&l->changecount, cc + 1);
	pg_write_barrier();
}

static pg_always_inline void
pwet_ledger_end(PwetLedger *l)
{
	uint32		cc = pg_atomic_read_u32(&l->changecount);

	Assert((cc & 1) == 1);
	pg_write_barrier();
	pg_atomic_write_u32(&l->changecount, cc + 1);
}

/*
 * The dictionary cell of tranche_id.  The probe runs until a hit, an empty
 * cell or a full cycle, so an admitted tranche is found however far from its
 * home cell it sits (cells never move and are never given up).  A hit returns
 * its cell with *insert = false; an empty cell is returned with *insert =
 * true while fewer than max_tranches are admitted, otherwise NULL.
 */
static inline PwetLedgerCell *
pwet_ledger_find_cell(PwetLedger *l, uint16 tranche_id, bool *insert)
{
	PwetLedgerCell *cells = pwet_ledger_cells(l);
	int			hash_size = pwet_ledger_hash_size;
	int			slot = ((uint32) tranche_id * 2654435761U) & (hash_size - 1);
	int			i;

	*insert = false;
	for (i = 0; i < hash_size; i++)
	{
		PwetLedgerCell *cell = &cells[slot];

		if (cell->tranche_plus1 == (uint32) tranche_id + 1)
			return cell;
		if (cell->tranche_plus1 == 0)
		{
			if (l->num_used >= (uint32) pwet_max_tranches)
				return NULL;
			*insert = true;
			return cell;
		}
		slot = (slot + 1) & (hash_size - 1);
	}
	return NULL;
}

/*
 * The pair of a LWLock tranche, admitting the tranche if there is room, or
 * the overflow pair.  Inside a bracket.
 */
static pg_always_inline PwetTotal *
pwet_ledger_lwlock(PwetLedger *l, uint16 tranche_id)
{
	bool		insert;
	PwetLedgerCell *cell = pwet_ledger_find_cell(l, tranche_id, &insert);

	if (cell == NULL)
		return &l->lwlock_overflow;
	if (insert)
	{
		cell->tranche_plus1 = (uint32) tranche_id + 1;
		l->num_used++;
	}
	return &cell->total;
}

#ifdef USE_ASSERT_CHECKING
/*
 * The pair of any wait event (see pwet_event_index()).  Inside a bracket.
 * The drain callback finds its pairs inline; this is for the test entry
 * points.
 */
static PwetTotal *
pwet_ledger_target(PwetLedger *l, uint32 wait_event_info)
{
	int			idx = pwet_event_index(wait_event_info);

	if (idx >= 0)
		return &pwet_ledger_flat(l)[idx];
	if (idx == PWET_IDX_LWLOCK)
		return pwet_ledger_lwlock(l, (uint16) wait_event_info);
	return &l->flat_overflow;
}
#endif

static pg_noinline void
pwet_ledger_refuse(PwetLedger *l)
{
	l->invalid = 1;
	if (l->invalid_events < PG_UINT32_MAX)
		l->invalid_events++;
}

/*
 * Add one wait of duration dur (>= 0) to a pair; refuse what a bigint cannot
 * hold.  Both counters are at most PG_INT64_MAX before, so the sums cannot
 * wrap a uint64, and one of them exceeds PG_INT64_MAX exactly when its top
 * bit is set: one test for both.
 */
static pg_always_inline void
pwet_ledger_add1(PwetLedger *l, PwetTotal *t, int64 dur)
{
	uint64		calls = t->calls + 1;
	uint64		total = t->total_ns + (uint64) dur;

	Assert(dur >= 0);
	if (unlikely((int64) (calls | total) < 0))
	{
		pwet_ledger_refuse(l);
		return;
	}
	t->calls = calls;
	t->total_ns = total;
}

/*
 * Add n waits of total time ns to a pair (any n, ns); refuse likewise.  The
 * counters are at most PG_INT64_MAX, so the room left cannot wrap, and an n
 * or ns beyond PG_INT64_MAX is refused too.
 */
static void
pwet_ledger_add(PwetLedger *l, PwetTotal *t, uint64 n, uint64 ns)
{
	if (n > (uint64) PG_INT64_MAX - t->calls ||
		ns > (uint64) PG_INT64_MAX - t->total_ns)
	{
		pwet_ledger_refuse(l);
		return;
	}
	t->calls += n;
	t->total_ns += ns;
}

/* Add the pending transaction ends.  Inside a bracket. */
static void
pwet_ledger_fold_xacts(PwetLedger *l)
{
	uint64	   *counters[3] = {&l->xact_commit, &l->xact_abort,
	&l->xact_prepare};

	for (int i = 0; i < 3; i++)
	{
		if (*counters[i] > (uint64) PG_INT64_MAX - pwet_pending_xact[i])
			pwet_ledger_refuse(l);
		else
			*counters[i] += pwet_pending_xact[i];
		pwet_pending_xact[i] = 0;
	}
	pwet_xact_pending = false;
}

/* Add the pending transaction ends with a bracket of their own. */
static void
pwet_ledger_flush_xacts(void)
{
	if (pwet_my_ledger == NULL || !pwet_xact_pending)
		return;
	pwet_ledger_begin(pwet_my_ledger);
	pwet_ledger_fold_xacts(pwet_my_ledger);
	pwet_ledger_end(pwet_my_ledger);
}

/* Forget the pending transaction ends (at exit, once the ledger is closed). */
static void
pwet_ledger_discard_xacts(void)
{
	memset(pwet_pending_xact, 0, sizeof(pwet_pending_xact));
	pwet_xact_pending = false;
}

/*
 * Attach the ledger of this ProcNumber, allocating it the first time.  Called
 * by reconcile only, before the payload is attached.  May throw (DSA attach or
 * allocation); nothing is published before the allocation has succeeded, and
 * a ledger once published stays.
 */
static void
pwet_attach_ledger(void)
{
	PwetSlot   *slot = &pwet_ctl[MyProcNumber];
	dsa_pointer ptr;

	Assert(!pwet_ledger_closed);

	if (!pwet_ensure_stats_dsa())
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("could not attach to the wait event statistics memory")));

	/* only an owner of this ProcNumber sets it, and none is running but us */
	ptr = slot->ledger_ptr;
	if (!DsaPointerIsValid(ptr))
	{
		PwetLedger *l;

		ptr = dsa_allocate_extended(pwet_stats_dsa, pwet_ledger_size(),
									DSA_ALLOC_ZERO | DSA_ALLOC_NO_OOM);
		if (!DsaPointerIsValid(ptr))
			ereport(ERROR,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("out of shared memory for the wait event totals")));
		l = dsa_get_address(pwet_stats_dsa, ptr);
		pg_atomic_init_u32(&l->changecount, 0);
		l->nflat = pwet_nflat;
		l->hash_size = pwet_ledger_hash_size;

		LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
		slot->ledger_ptr = ptr;
		LWLockRelease(pwet_lock);
	}

	pwet_my_ledger = dsa_get_address(pwet_stats_dsa, ptr);
	Assert(pwet_my_ledger->nflat == pwet_nflat &&
		   pwet_my_ledger->hash_size == pwet_ledger_hash_size);
}

/*
 * Stop writing the ledger (the process goes off): add what is pending first.
 * The ledger itself stays.  Called after the payload has been released.
 */
static void
pwet_detach_ledger(void)
{
	Assert(pwet_my_stats == NULL);
	pwet_ledger_flush_xacts();
	pwet_my_ledger = NULL;
}

#ifdef USE_ASSERT_CHECKING
/* Test-only hooks of the ledger reader; see "Reading a ledger". */
static void (*pwet_test_ledger_copy_hook) (PwetLedger *src);
static void (*pwet_test_ledger_retry_hook) (PwetLedger *src, int retries);
static int	pwet_test_ledger_retries;
#endif

/* ----------------------------------------------------------------------
 * Trace: ring, tag, marker queue
 * ----------------------------------------------------------------------
 */

static bool
pwet_ensure_trace_dsa(void)
{
	bool		found;

	if (pwet_trace_dsa != NULL)
		return true;

	pwet_trace_dsa = GetNamedDSA(PWET_TRACE_DSA_NAME, &found);
	return pwet_trace_dsa != NULL;
}

static uint32
pwet_ring_records(void)
{
	if (pwet_trace_records_per_ring == 0)
		pwet_trace_records_per_ring =
			(uint32) pwet_trace_ring_size * 1024U /
			(uint32) sizeof(PwetTraceRecord);
	return pwet_trace_records_per_ring;
}

/*
 * Allocate and publish this process's trace ring.  Called by reconcile when
 * the process enters trace, never from the drain callback or at exit.  May
 * throw; a chunk allocated and not yet published is freed by the caller's
 * handler (pwet_attaching_ring_ptr).  A ring left behind by a predecessor of
 * this ProcNumber is reclaimed here.
 */
static void
pwet_attach_ring(void)
{
	PwetSlot   *slot = &pwet_ctl[MyProcNumber];
	PwetTraceState *ts;
	dsa_pointer ptr;

	if (!pwet_ensure_trace_dsa())
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("could not attach to the wait event trace memory")));

	ptr = dsa_allocate_extended(pwet_trace_dsa,
								add_size(offsetof(PwetTraceState, records),
										 mul_size(pwet_ring_records(),
												  sizeof(PwetTraceRecord))),
								DSA_ALLOC_ZERO | DSA_ALLOC_NO_OOM);
	if (!DsaPointerIsValid(ptr))
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("out of shared memory for the wait event trace")));
	pwet_attaching_ring_ptr = ptr;

	ts = dsa_get_address(pwet_trace_dsa, ptr);
	pg_atomic_init_u64(&ts->write_pos, 0);
	ts->ring_mask = pwet_ring_records() - 1;

	LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
	if (DsaPointerIsValid(slot->trace_ptr))
		dsa_free(pwet_trace_dsa, slot->trace_ptr);
	slot->trace_ptr = ptr;
	slot->trace_state = PWET_TRACE_ACTIVE;
	slot->trace_owner_pid = MyProcPid;
	slot->trace_owner_start = MyStartTimestamp;
	pg_atomic_fetch_add_u32(&slot->generation, 1);
	LWLockRelease(pwet_lock);

	pwet_attaching_ring_ptr = InvalidDsaPointer;
	pwet_my_ring = ts;
}

/* A live step-down (trace to stats or off): free the ring.  May throw. */
static void
pwet_release_ring(void)
{
	PwetSlot   *slot;

	if (pwet_my_ring == NULL)
		return;
	if (pwet_ctl == NULL || pwet_trace_dsa == NULL)
	{
		pwet_my_ring = NULL;
		return;
	}

	slot = &pwet_ctl[MyProcNumber];
	LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
	if (DsaPointerIsValid(slot->trace_ptr))
	{
		dsa_free(pwet_trace_dsa, slot->trace_ptr);
		slot->trace_ptr = InvalidDsaPointer;
		slot->trace_state = PWET_TRACE_FREE;
		slot->trace_owner_pid = 0;
		slot->trace_owner_start = 0;
		pg_atomic_fetch_add_u32(&slot->generation, 1);
	}
	LWLockRelease(pwet_lock);
	pwet_my_ring = NULL;
}

/*
 * At process exit the ring becomes post-mortem data: ORPHANED, owner
 * identity kept, readable until a successor reclaims it or an administrator
 * sweeps it.
 */
static void
pwet_orphan_ring(void)
{
	PwetSlot   *slot;

	if (pwet_my_ring == NULL || pwet_ctl == NULL)
	{
		pwet_my_ring = NULL;
		return;
	}
	slot = &pwet_ctl[MyProcNumber];
	pwet_my_ring = NULL;
	LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
	if (DsaPointerIsValid(slot->trace_ptr))
	{
		slot->trace_state = PWET_TRACE_ORPHANED;
		pg_atomic_fetch_add_u32(&slot->generation, 1);
	}
	LWLockRelease(pwet_lock);
}

/*
 * The writer's view of its ring for one run of writes (a batch of the drain
 * callback, a flush of the queue): the ring, its mask and the next position
 * are kept in locals, and write_pos is stored once at the end, when the last
 * slot's seq is even.  A reader that sees the old write_pos misses the newest
 * records only; one that sees the new one finds every slot complete.  Readers
 * check each slot's seq against its position anyway, so neither a slot being
 * written nor one a lap behind is ever emitted.
 */
typedef struct PwetRingCursor
{
	PwetTraceState *ring;
	uint64		mask;
	uint64		pos;
} PwetRingCursor;

static pg_always_inline void
pwet_cursor_open(PwetRingCursor *c)
{
	c->ring = pwet_my_ring;
	c->mask = c->ring->ring_mask;
	c->pos = pg_atomic_read_u64(&c->ring->write_pos);
}

static pg_always_inline void
pwet_cursor_close(const PwetRingCursor *c)
{
	/*
	 * The last slot's seq (made even by its own barrier and store) must be
	 * visible before the new position: without this a weakly ordered CPU may
	 * show a reader the new write_pos first, and the reader then rejects that
	 * last slot as not yet written.  Pairs with the pg_read_barrier() after
	 * the write_pos load in pwet_emit_ring(), the reader of another process's
	 * ring; the own-ring reader is this process and needs none.  A compiler
	 * barrier only on x86-64.
	 */
	pg_write_barrier();
	pg_atomic_write_u64(&c->ring->write_pos, c->pos);
}

/*
 * Append one record.  Single writer.  The slot's seq is odd until the fields
 * are complete and even, with the position encoded, afterwards.  No
 * allocation, lock or ereport.
 */
static pg_always_inline void
pwet_ring_write(PwetRingCursor *c, uint8 type, int64 ts_ns, int64 a, int64 b)
{
	PwetTraceRecord *rec = &c->ring->records[c->pos & c->mask];
	uint32		seq = (uint32) (c->pos * 2 + 1);

#ifdef USE_ASSERT_CHECKING

	/*
	 * Test point: a wait record is in flight (write_pos advanced, seq odd),
	 * the hazard the readers' identity check exists for.  The normal path
	 * publishes write_pos at the end of the run; an assert build publishes it
	 * here so that the test can hold the writer in this state.  Only in a
	 * build with assertions: the lookup of an injection point is a cost per
	 * record.
	 */
	if (type == PWET_TRACE_WAIT)
	{
		pg_atomic_write_u64(&c->ring->write_pos, c->pos + 1);
		INJECTION_POINT("pg-wait-event-tracing-trace-after-write-pos", NULL);
	}
#endif

	pg_atomic_write_u32(&rec->seq, seq);
	pg_write_barrier();
	rec->record_type = type;
	rec->timestamp_ns = ts_ns;
	rec->a = a;
	rec->b = b;
	pg_write_barrier();
	pg_atomic_write_u32(&rec->seq, seq + 1);
	c->pos++;
}

/* Copy record number pos out of a ring; false if the slot is not exactly it. */
static inline bool
pwet_ring_read(PwetTraceState *ts, uint64 pos, PwetTraceCopy *out)
{
	PwetTraceRecord *rec = &ts->records[pos & ts->ring_mask];
	uint32		expect = (uint32) (pos * 2 + 2);

	if (pg_atomic_read_u32(&rec->seq) != expect)
		return false;
	pg_read_barrier();
	out->record_type = rec->record_type;
	out->timestamp_ns = rec->timestamp_ns;
	out->a = rec->a;
	out->b = rec->b;
	pg_read_barrier();
	return pg_atomic_read_u32(&rec->seq) == expect;
}

/*
 * The tag as the shadow fields say it.  Below trace only MAGIC and LEVEL are
 * set.  A plain store inside core; callable anywhere.
 */
static inline void
pwet_tag_publish(void)
{
	uint32		tag = PWET_TAG(pwet_tag_level);

	if (pwet_tag_level == PWET_LEVEL_TRACE)
		tag |= pwet_tag_flags |
			((uint32) pwet_marker_seq_next & PWET_TAG_EPOCH_MASK);
	pgstat_set_wait_event_context(tag);
}

static void
pwet_set_tag(int level)
{
	pwet_tag_level = (uint32) level;
	pwet_tag_publish();
}

static inline int64
pwet_now_ns(void)
{
	instr_time	now;

	INSTR_TIME_SET_CURRENT(now);
	return INSTR_TIME_GET_NANOSEC(now);
}

/*
 * Queue one marker and advance the epoch.  The queue is the only place a
 * marker is written to: nothing here may drain (xact callbacks run with
 * interrupts held).  When it is full the marker is dropped and counted; the
 * epoch still advances, so later records merge after every marker that is
 * still queued, but never beyond PWET_EPOCH_CLAMP markers past the oldest
 * queued one, which keeps the 16-bit epoch unambiguous.
 */
static void
pwet_queue_marker(uint8 type, int64 query_id, int32 depth)
{
	PwetQueuedMarker *m;

	if (pwet_queue == NULL)
		return;

	if (pwet_queue_count >= PWET_QUEUE_SIZE)
	{
		pwet_n_markers_dropped++;
		if (pwet_marker_seq_next - pwet_queue[pwet_queue_head].seq <
			PWET_EPOCH_CLAMP)
			pwet_marker_seq_next++;
		if (pwet_identity_set)
			pg_atomic_write_u64(&pwet_ctl[MyProcNumber].pub_markers_dropped,
								pwet_n_markers_dropped);
		return;
	}

	m = &pwet_queue[(pwet_queue_head + pwet_queue_count) % PWET_QUEUE_SIZE];
	m->seq = pwet_marker_seq_next++;
	m->ts_ns = pwet_now_ns();
	m->query_id = query_id;
	m->depth = depth;
	m->type = type;
	pwet_queue_count++;
}

/* Write the oldest queued marker to the ring and drop it from the queue. */
static pg_always_inline void
pwet_queue_write_head(PwetRingCursor *c)
{
	PwetQueuedMarker *m = &pwet_queue[pwet_queue_head];

	pwet_ring_write(c, m->type, m->ts_ns, m->query_id, m->depth);
	pwet_queue_head = (pwet_queue_head + 1) % PWET_QUEUE_SIZE;
	pwet_queue_count--;
}

/*
 * Write every queued marker.  Legal only when nothing is buffered that
 * should come before them: right after a drain, or with no buffer at all.
 * Without a ring the markers are dropped and counted (the exit path and a
 * failed attach).
 */
static void
pwet_flush_markers(void)
{
	PwetRingCursor c;

	if (pwet_queue_count == 0)
		return;

	if (pwet_my_ring == NULL)
	{
		pwet_n_markers_dropped += pwet_queue_count;
		pwet_queue_count = 0;
		pwet_queue_head = 0;
		if (pwet_identity_set)
			pg_atomic_write_u64(&pwet_ctl[MyProcNumber].pub_markers_dropped,
								pwet_n_markers_dropped);
		return;
	}

	Assert(wait_event_report_state.buf == NULL ||
		   wait_event_report_state.buf->count == 0);
	pwet_cursor_open(&c);
	while (pwet_queue_count > 0)
		pwet_queue_write_head(&c);
	pwet_cursor_close(&c);
}

/* Deliver everything buffered, then write the markers that follow it. */
static void
pwet_drain_and_flush(void)
{
	if (pwet_registered && wait_event_report_state.buf != NULL &&
		!pwet_in_callback)
		pgstat_drain_wait_events();
	pwet_flush_markers();
}

/* ----------------------------------------------------------------------
 * Trace: nesting depth by frames on error_context_stack
 * ----------------------------------------------------------------------
 */

/*
 * Each executor-side hook (planner, ExecutorStart/Run/Finish/End) and
 * ProcessUtility puts a frame on error_context_stack around its chained
 * call, at the trace level only, and takes it off again on return.  A depth
 * is the number of frames of its kind on the stack, counted where a depth is
 * needed.  An error that unwinds a hook needs no code here: every recovery
 * point restores error_context_stack, and a frame pushed after it is gone
 * with it, so depths are right after any unwind without PG_TRY or counters.
 * The frame's callback does nothing, so no message gains a CONTEXT line; the
 * kind is in the argument so that no linker folds two empty functions.
 */
typedef enum PwetFrameKind
{
	PWET_FRAME_EXEC = 0,
	PWET_FRAME_UTILITY = 1,
} PwetFrameKind;

typedef struct PwetDepths
{
	int			exec;
	int			utility;
} PwetDepths;

typedef struct PwetFrame
{
	ErrorContextCallback cb;	/* must be first */
} PwetFrame;

static void
pwet_frame_callback(void *arg)
{
}

static pg_noinline PwetDepths
pwet_frame_depths(void)
{
	ErrorContextCallback *e;
	PwetDepths	d = {0, 0};

	for (e = error_context_stack; e != NULL; e = e->previous)
	{
		if (e->callback != pwet_frame_callback)
			continue;
		if ((uintptr_t) e->arg == PWET_FRAME_EXEC)
			d.exec++;
		else
			d.utility++;
	}
	return d;
}

static pg_always_inline void
pwet_frame_push(PwetFrame *frame, PwetFrameKind kind)
{
	frame->cb.callback = pwet_frame_callback;
	frame->cb.arg = (void *) (uintptr_t) kind;
	frame->cb.previous = error_context_stack;
	error_context_stack = &frame->cb;
}

/* Normal return of the hook that pushed the frame: it is on top. */
static pg_always_inline void
pwet_frame_pop(PwetFrame *frame)
{
	Assert(error_context_stack == &frame->cb || error_context_stack == NULL);
	error_context_stack = frame->cb.previous;
}

/* ----------------------------------------------------------------------
 * The drain callback
 * ----------------------------------------------------------------------
 */

/* Apply a reset that another session requested, if one is pending. */
static void
pwet_apply_pending_reset(void)
{
	uint32		gen;

	if (pwet_my_stats == NULL)
		return;
	gen = pg_atomic_read_u32(&pwet_ctl[MyProcNumber].reset_generation);
	if (gen != pwet_last_reset_generation)
	{
		pwet_last_reset_generation = gen;
		pwet_stats_reset(pwet_my_stats);
	}
}

/*
 * The trace half of one record: queued markers that precede it, a
 * synthesized Idle if it is the first ClientRead after a statement ended, and
 * the wait itself.  The record's 16-bit epoch is unwrapped against the
 * 64-bit marker counter: it is at most that counter, and by the queue-window
 * invariant (markers leave the queue only after a drain) less than 32768
 * below it.
 */
static pg_always_inline void
pwet_trace_record(PwetRingCursor *c, const WaitEventRecord *rec)
{
	uint32		tag = rec->context;
	uint64		epoch = pwet_marker_seq_next -
		(uint16) ((uint32) pwet_marker_seq_next - (tag & PWET_TAG_EPOCH_MASK));

	while (pwet_queue_count > 0 && pwet_queue[pwet_queue_head].seq < epoch)
		pwet_queue_write_head(c);

	if (rec->wait_event_info == WAIT_EVENT_CLIENT_READ &&
		(tag & (PWET_TAG_AFTER_STMT | PWET_TAG_IN_UTILITY)) ==
		PWET_TAG_AFTER_STMT && epoch != pwet_last_idle_epoch)
	{
		pwet_last_idle_epoch = epoch;
		pwet_ring_write(c, (tag & PWET_TAG_IN_XACT) ?
						PWET_TRACE_IDLE_IN_XACT : PWET_TRACE_IDLE,
						rec->end_ns - rec->duration_ns, 0, 0);
	}

	pwet_ring_write(c, PWET_TRACE_WAIT, rec->end_ns, rec->wait_event_info,
					rec->duration_ns);
}

/*
 * The trace half of a batch, entered only if a ring is attached: the records
 * tagged for trace in order, then the Dropped record, then the markers still
 * queued.  Every record the statistics accounted or counted as overflow is
 * here too; a record tagged for trace before the ring exists is stats only.
 * No allocation, lock or ereport.
 */
static pg_noinline void
pwet_trace_batch(const WaitEventRecord *records, int nrecords,
				 uint64 dropped_count, uint64 dropped_ns)
{
	PwetRingCursor c;
	int			i;

	pwet_cursor_open(&c);

	for (i = 0; i < nrecords; i++)
	{
		uint32		tag = records[i].context;

		if ((tag >> PWET_TAG_MAGIC_SHIFT) == PWET_TAG_MAGIC &&
			((tag >> PWET_TAG_LEVEL_SHIFT) & PWET_TAG_LEVEL_MASK) ==
			PWET_LEVEL_TRACE)
			pwet_trace_record(&c, &records[i]);
	}

	/*
	 * Placed after the batch's last record and before the markers still
	 * queued: core does not say when the dropped waits happened.
	 */
	if (dropped_count > 0 && pwet_level == PWET_CAPTURE_TRACE)
		pwet_ring_write(&c, PWET_TRACE_DROPPED,
						nrecords > 0 ? records[nrecords - 1].end_ns :
						pwet_now_ns(),
						(int64) dropped_count, (int64) dropped_ns);

	/* every wait that ended before now is in this batch: the rest follow it */
	while (pwet_queue_count > 0)
		pwet_queue_write_head(&c);

	pwet_cursor_close(&c);
}

/*
 * Account one batch into the attached payload, and at the trace level into
 * the ring.  No allocation, no lock, no ereport, no catalog access: it can
 * run from any CHECK_FOR_INTERRUPTS(), in any memory context and transaction
 * state.  The statistics are the stats level's, untouched; the ring is one
 * more test after them.
 */
static void
pwet_account_batch(const WaitEventRecord *records, int nrecords,
				   uint64 dropped_count, uint64 dropped_ns)
{
	PwetStats  *st = pwet_my_stats;
	PwetTimingEntry *flat = pwet_flat_events(st);
	PwetLedger *lg = pwet_my_ledger;
	PwetTotal  *lflat = pwet_ledger_flat(lg);
	bool		in_bracket = false;
	int			counted = 0;
	int			i;

	pwet_apply_pending_reset();

	/* one ledger bracket for the whole batch */
	pwet_ledger_begin(lg);
	if (unlikely(pwet_xact_pending))
		pwet_ledger_fold_xacts(lg);

	for (i = 0; i < nrecords; i++)
	{
		const WaitEventRecord *rec = &records[i];
		uint32		tag = rec->context;
		PwetTimingEntry *e;
		PwetTotal  *lt;
		int64		dur;
		int			idx;

		/* a record without our magic is foreign: account it as stats */
		if (likely((tag >> PWET_TAG_MAGIC_SHIFT) == PWET_TAG_MAGIC) &&
			((tag >> PWET_TAG_LEVEL_SHIFT) & PWET_TAG_LEVEL_MASK) ==
			PWET_LEVEL_OFF)
			continue;

		dur = rec->duration_ns;
		idx = pwet_event_index(rec->wait_event_info);
		if (idx >= 0)
		{
			e = &flat[idx];
			lt = &lflat[idx];
		}
		else if (idx == PWET_IDX_LWLOCK)
		{
			lt = pwet_ledger_lwlock(lg, (uint16) rec->wait_event_info);
			e = pwet_lwlock_lookup(st, (uint16) rec->wait_event_info,
								   &in_bracket);
			if (e == NULL)
			{
				st->lwlock_overflow_count++;
				pwet_ledger_add1(lg, lt, dur);
				continue;
			}
		}
		else
		{
			st->flat_overflow_count++;
			pwet_ledger_add1(lg, &lg->flat_overflow, dur);
			continue;
		}

		pwet_ledger_add1(lg, lt, dur);
		e->count++;
		e->total_ns += dur;
		if (dur > e->max_ns)
			e->max_ns = dur;
		e->histogram[pwet_timing_bucket(dur)]++;
		counted++;
	}

	if (in_bracket)
		pwet_struct_end(st);

	if (dropped_count > 0 && pwet_level != PWET_CAPTURE_OFF)
	{
		st->dropped_waits += (int64) dropped_count;
		st->dropped_ns += (int64) dropped_ns;
		pwet_n_dropped_waits += dropped_count;
		pwet_n_dropped_ns += dropped_ns;
		pwet_ledger_add(lg, &lg->dropped, dropped_count, dropped_ns);
	}
	pwet_ledger_end(lg);

	if (unlikely(pwet_my_ring != NULL))
		pwet_trace_batch(records, nrecords, dropped_count, dropped_ns);

	pwet_n_drains++;
	pwet_n_records += counted;
	pwet_publish_counters();
}

/*
 * The drain callback.  Throw-free: the payload and ring are attached by
 * reconcile, so this only accounts the batch.  With no payload (not attached
 * yet, released, or the process is exiting) the batch is dropped.  The
 * injection point for a consumer error comes first, before pwet_in_callback
 * is set, so an error escaping from it cannot leave the flag set; the
 * callback has no PG_TRY (core's own handler empties the buffer).
 */
static void
pwet_drain_cb(const WaitEventRecord *records, int nrecords,
			  uint64 dropped_count, uint64 dropped_ns, void *arg)
{
#ifdef USE_ASSERT_CHECKING
	/* a cache probe per batch: not in a build without assertions */
	INJECTION_POINT_CACHED("pg-wait-event-tracing-drain-error", NULL);
#endif

	/* reconcile attaches the ledger before the payload: both or neither */
	if (unlikely(pwet_my_stats == NULL || pwet_my_ledger == NULL))
		return;

	pwet_in_callback = true;
	pwet_account_batch(records, nrecords, dropped_count, dropped_ns);
	pwet_in_callback = false;
}

/* ----------------------------------------------------------------------
 * Trace: markers and statement hooks
 * ----------------------------------------------------------------------
 */

#define PWET_HOOK_PARSE		0x01
#define PWET_HOOK_PLANNER	0x02
#define PWET_HOOK_EXEC_START	0x04
#define PWET_HOOK_EXEC_RUN	0x08
#define PWET_HOOK_EXEC_FINISH	0x10
#define PWET_HOOK_EXEC_END	0x20
#define PWET_HOOK_UTILITY	0x40

static post_parse_analyze_hook_type prev_post_parse_analyze_hook = NULL;
static planner_hook_type prev_planner_hook = NULL;
static ExecutorStart_hook_type prev_ExecutorStart_hook = NULL;
static ExecutorRun_hook_type prev_ExecutorRun_hook = NULL;
static ExecutorFinish_hook_type prev_ExecutorFinish_hook = NULL;
static ExecutorEnd_hook_type prev_ExecutorEnd_hook = NULL;
static ProcessUtility_hook_type prev_ProcessUtility_hook = NULL;

static void pwet_post_parse_analyze(ParseState *pstate, Query *query,
									const JumbleState *jstate);
static PlannedStmt *pwet_planner(Query *parse, const char *query_string,
								 int cursorOptions, ParamListInfo boundParams,
								 ExplainState *es);
static void pwet_ExecutorStart(QueryDesc *queryDesc, int eflags);
static void pwet_ExecutorRun(QueryDesc *queryDesc, ScanDirection direction,
							 uint64 count);
static void pwet_ExecutorFinish(QueryDesc *queryDesc);
static void pwet_ExecutorEnd(QueryDesc *queryDesc);
static void pwet_ProcessUtility(PlannedStmt *pstmt, const char *queryString,
								bool readOnlyTree,
								ProcessUtilityContext context,
								ParamListInfo params,
								QueryEnvironment *queryEnv,
								DestReceiver *dest, QueryCompletion *qc);

/*
 * Install the statement hooks that are not installed yet, each bit set only
 * after its hook is in place.  A hook that an earlier trace episode left
 * installed (another module chained on top of it) is still in the chain and
 * is only reactivated by the level test.  Called by reconcile only.
 */
static void
pwet_install_hooks(void)
{
#define PWET_INSTALL(bit, global, prev, fn) \
	do { \
		if (!(pwet_hooks_installed & (bit))) \
		{ \
			prev = global; \
			global = fn; \
			pwet_hooks_installed |= (bit); \
		} \
	} while (0)

	PWET_INSTALL(PWET_HOOK_PARSE, post_parse_analyze_hook,
				 prev_post_parse_analyze_hook, pwet_post_parse_analyze);
	PWET_INSTALL(PWET_HOOK_PLANNER, planner_hook, prev_planner_hook,
				 pwet_planner);
	PWET_INSTALL(PWET_HOOK_EXEC_START, ExecutorStart_hook,
				 prev_ExecutorStart_hook, pwet_ExecutorStart);
	PWET_INSTALL(PWET_HOOK_EXEC_RUN, ExecutorRun_hook,
				 prev_ExecutorRun_hook, pwet_ExecutorRun);
	PWET_INSTALL(PWET_HOOK_EXEC_FINISH, ExecutorFinish_hook,
				 prev_ExecutorFinish_hook, pwet_ExecutorFinish);
	PWET_INSTALL(PWET_HOOK_EXEC_END, ExecutorEnd_hook,
				 prev_ExecutorEnd_hook, pwet_ExecutorEnd);
	PWET_INSTALL(PWET_HOOK_UTILITY, ProcessUtility_hook,
				 prev_ProcessUtility_hook, pwet_ProcessUtility);
#undef PWET_INSTALL
}

/*
 * Unhook if head (B2): each hook whose global still points at us gets its
 * saved predecessor back; one that another module has chained on top of
 * stays installed and inert (it tests the level first).  The prev_*
 * pointers are left alone, because an invocation of ours that is still on
 * the stack calls through them.  Not while a frame of ours is on the stack
 * (a SET ... = off inside a statement run under our hooks): that is
 * remembered as a pending reconcile (the trace transaction callback stays
 * registered for it) and completed by the reconcile at the next safe point
 * that finds none.
 */
static void
pwet_unhook_if_head(void)
{
	PwetDepths	d;

	if (pwet_hooks_installed == 0)
		return;

	d = pwet_frame_depths();
	if (d.exec > 0 || d.utility > 0)
	{
		/* a pending reconcile: it finishes the unhook at the next safe point */
		pwet_reconcile_pending = true;
		return;
	}

#define PWET_UNHOOK(bit, global, prev, fn) \
	do { \
		if ((pwet_hooks_installed & (bit)) && global == (fn)) \
		{ \
			global = prev; \
			pwet_hooks_installed &= ~(uint32) (bit); \
		} \
	} while (0)

	PWET_UNHOOK(PWET_HOOK_PARSE, post_parse_analyze_hook,
				prev_post_parse_analyze_hook, pwet_post_parse_analyze);
	PWET_UNHOOK(PWET_HOOK_PLANNER, planner_hook, prev_planner_hook,
				pwet_planner);
	PWET_UNHOOK(PWET_HOOK_EXEC_START, ExecutorStart_hook,
				prev_ExecutorStart_hook, pwet_ExecutorStart);
	PWET_UNHOOK(PWET_HOOK_EXEC_RUN, ExecutorRun_hook, prev_ExecutorRun_hook,
				pwet_ExecutorRun);
	PWET_UNHOOK(PWET_HOOK_EXEC_FINISH, ExecutorFinish_hook,
				prev_ExecutorFinish_hook, pwet_ExecutorFinish);
	PWET_UNHOOK(PWET_HOOK_EXEC_END, ExecutorEnd_hook, prev_ExecutorEnd_hook,
				pwet_ExecutorEnd);
	PWET_UNHOOK(PWET_HOOK_UTILITY, ProcessUtility_hook,
				prev_ProcessUtility_hook, pwet_ProcessUtility);
#undef PWET_UNHOOK

	/* what is left is inert and stays; nothing more to wait for */
}

static inline bool
pwet_tracing(void)
{
	return pwet_level == PWET_CAPTURE_TRACE;
}

/*
 * May this code drain right now?  Hooks run in places where interrupts are
 * held (ExecutorEnd from AtAbort_Portals()), where core's drain is not
 * allowed.
 */
static inline bool
pwet_can_drain_here(void)
{
	return InterruptHoldoffCount == 0 && CritSectionCount == 0 &&
		!proc_exit_inprogress && !pwet_in_callback && !pwet_exiting;
}

/*
 * Before a marker at a hook: if the queue is already getting full, drain and
 * flush first (legal: the drain precedes the flush), so that the new marker
 * finds room even after a stretch in which hooks ran with interrupts held and
 * could only queue (and drop) their markers.
 */
static inline void
pwet_before_marker(void)
{
	if (pwet_queue_count >= PWET_QUEUE_FLUSH_AT && pwet_can_drain_here())
		pwet_drain_and_flush();
}

/*
 * After a marker at a hook: if this ended a top-level statement and
 * drain_at_idle asks for it, drain and flush (so other sessions see an idle
 * backend's last statement).
 */
static inline void
pwet_after_marker(bool top_level_end)
{
	if (top_level_end && pwet_drain_at_idle && pwet_can_drain_here())
		pwet_drain_and_flush();
}

/*
 * The marker functions.  Each queues its marker, then applies the state
 * machine to the tag bits: start markers open a statement (AFTER_STATEMENT
 * off); ExecEnd and UtilityEnd end it only at executor and utility depth 0;
 * a transaction end only at utility depth 0.  Every marker also refreshes
 * IN_UTILITY and IN_XACT.  The new tag is published once, at the end.
 */
static void
pwet_marker_start(uint8 type, int64 query_id)
{
	PwetDepths	d = pwet_frame_depths();

	pwet_before_marker();
	pwet_queue_marker(type, query_id, d.exec);
	pwet_tag_flags &= ~(PWET_TAG_AFTER_STMT | PWET_TAG_IN_UTILITY |
						PWET_TAG_IN_XACT);
	/* UtilityStart is queued before its frame is pushed */
	if (d.utility > 0 || type == PWET_TRACE_UTILITY_START)
		pwet_tag_flags |= PWET_TAG_IN_UTILITY;
	if (IsTransactionState())
		pwet_tag_flags |= PWET_TAG_IN_XACT;
	pwet_tag_publish();
}

/*
 * may_drain is false in the PG_CATCH of ProcessUtility: an error is in flight
 * there, and a drain would run every consumer's callback under it.
 */
static void
pwet_marker_end(uint8 type, int64 query_id, bool may_drain)
{
	PwetDepths	d = pwet_frame_depths();
	bool		top = (d.exec == 0 && d.utility == 0);

	if (may_drain)
		pwet_before_marker();
	pwet_queue_marker(type, query_id, d.exec);
	pwet_tag_flags &= ~(PWET_TAG_IN_UTILITY | PWET_TAG_IN_XACT);
	if (top)
		pwet_tag_flags |= PWET_TAG_AFTER_STMT;
	if (d.utility > 0)
		pwet_tag_flags |= PWET_TAG_IN_UTILITY;
	if (IsTransactionState())
		pwet_tag_flags |= PWET_TAG_IN_XACT;
	pwet_tag_publish();
	if (may_drain)
		pwet_after_marker(top);
}

/* utility depth for TxnCommit/TxnAbort; 0 at process exit */
static int32
pwet_txn_marker_depth(void)
{
	if (proc_exit_inprogress)
		return 0;
	return pwet_frame_depths().utility;
}

static void
pwet_marker_txn(uint8 type)
{
	int32		depth = pwet_txn_marker_depth();

	pwet_queue_marker(type, 0, depth);
	if (depth == 0)
	{
		/* statement over; IsTransactionState() is already false here */
		pwet_tag_flags |= PWET_TAG_AFTER_STMT;
		pwet_tag_flags &= ~PWET_TAG_IN_XACT;
	}
	pwet_tag_publish();
}

static void
pwet_post_parse_analyze(ParseState *pstate, Query *query,
						const JumbleState *jstate)
{
	if (prev_post_parse_analyze_hook != NULL)
		prev_post_parse_analyze_hook(pstate, query, jstate);

	/*
	 * A reconcile left pending (an unhook that waited for depth 0, a change
	 * that arrived where reconcile cannot run): complete it here when no
	 * frame of ours is on the stack, with the full reconcile, so that what is
	 * wanted off is really off (the transaction callback goes too).
	 */
	if (unlikely(pwet_reconcile_pending) && !pwet_tracing())
	{
		PwetDepths	d = pwet_frame_depths();

		if (d.exec == 0 && d.utility == 0)
			pwet_reconcile_if_pending();
	}
	if (pwet_tracing())
		pwet_marker_start(PWET_TRACE_QUERY_START, query->queryId);
}

static PlannedStmt *
pwet_planner(Query *parse, const char *query_string, int cursorOptions,
			 ParamListInfo boundParams, ExplainState *es)
{
	PwetFrame	frame;
	PlannedStmt *result;
	bool		traced = pwet_tracing();

	if (traced)
		pwet_frame_push(&frame, PWET_FRAME_EXEC);
	if (prev_planner_hook != NULL)
		result = prev_planner_hook(parse, query_string, cursorOptions,
								   boundParams, es);
	else
		result = standard_planner(parse, query_string, cursorOptions,
								  boundParams, es);
	if (traced)
		pwet_frame_pop(&frame);

	return result;
}

static void
pwet_ExecutorStart(QueryDesc *queryDesc, int eflags)
{
	PwetFrame	frame;
	bool		traced = pwet_tracing();

	if (traced)
	{
		pwet_marker_start(PWET_TRACE_EXEC_START,
						  queryDesc->plannedstmt->queryId);
		pwet_frame_push(&frame, PWET_FRAME_EXEC);
	}
	if (prev_ExecutorStart_hook != NULL)
		prev_ExecutorStart_hook(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);
	if (traced)
		pwet_frame_pop(&frame);
}

static void
pwet_ExecutorRun(QueryDesc *queryDesc, ScanDirection direction, uint64 count)
{
	PwetFrame	frame;
	bool		traced = pwet_tracing();

	if (traced)
		pwet_frame_push(&frame, PWET_FRAME_EXEC);
	if (prev_ExecutorRun_hook != NULL)
		prev_ExecutorRun_hook(queryDesc, direction, count);
	else
		standard_ExecutorRun(queryDesc, direction, count);
	if (traced)
		pwet_frame_pop(&frame);
}

static void
pwet_ExecutorFinish(QueryDesc *queryDesc)
{
	PwetFrame	frame;
	bool		traced = pwet_tracing();

	if (traced)
		pwet_frame_push(&frame, PWET_FRAME_EXEC);
	if (prev_ExecutorFinish_hook != NULL)
		prev_ExecutorFinish_hook(queryDesc);
	else
		standard_ExecutorFinish(queryDesc);
	if (traced)
		pwet_frame_pop(&frame);
}

static void
pwet_ExecutorEnd(QueryDesc *queryDesc)
{
	int64		query_id = queryDesc->plannedstmt->queryId;
	PwetFrame	frame;
	bool		traced = pwet_tracing();

	if (traced)
		pwet_frame_push(&frame, PWET_FRAME_EXEC);
	if (prev_ExecutorEnd_hook != NULL)
		prev_ExecutorEnd_hook(queryDesc);
	else
		standard_ExecutorEnd(queryDesc);
	if (traced)
		pwet_frame_pop(&frame);

	/* waits inside the end call carry the epoch before this marker */
	if (pwet_tracing())
		pwet_marker_end(PWET_TRACE_EXEC_END, query_id, true);
}

/*
 * ProcessUtility.  UtilityEnd is also written when the statement fails: an
 * error raised inside a nested utility statement can be caught by an
 * EXCEPTION block of the procedure or DO block around it, and the statement
 * would otherwise stay open in the utility level that the attribution rule
 * computes from the markers.  That needs a PG_TRY, which is therefore only
 * in the traced path, which is a function of its own so that the sigjmp_buf
 * stays out of the hook at every other level, and only for a statement
 * whose UtilityStart was written.  The frame is pushed inside the PG_TRY, so
 * the PG_CATCH has already lost it when it writes UtilityEnd.  The catch only
 * queues a marker (may_drain is false); it never drains.
 */
static pg_noinline void
pwet_ProcessUtility_traced(PlannedStmt *pstmt, const char *queryString,
						   bool readOnlyTree, ProcessUtilityContext context,
						   ParamListInfo params, QueryEnvironment *queryEnv,
						   DestReceiver *dest, QueryCompletion *qc)
{
	int64		query_id = pstmt->queryId;
	PwetFrame	frame;

	pwet_marker_start(PWET_TRACE_UTILITY_START, query_id);

	PG_TRY();
	{
		pwet_frame_push(&frame, PWET_FRAME_UTILITY);
		if (prev_ProcessUtility_hook != NULL)
			prev_ProcessUtility_hook(pstmt, queryString, readOnlyTree,
									 context, params, queryEnv, dest, qc);
		else
			standard_ProcessUtility(pstmt, queryString, readOnlyTree,
									context, params, queryEnv, dest, qc);
		pwet_frame_pop(&frame);
	}
	PG_CATCH();
	{
		if (pwet_tracing())
			pwet_marker_end(PWET_TRACE_UTILITY_END, query_id, false);
		PG_RE_THROW();
	}
	PG_END_TRY();

	/* pstmt may be freed by now (ROLLBACK and the like): not used below */
	if (pwet_tracing())
		pwet_marker_end(PWET_TRACE_UTILITY_END, query_id, true);
}

static void
pwet_ProcessUtility(PlannedStmt *pstmt, const char *queryString,
					bool readOnlyTree, ProcessUtilityContext context,
					ParamListInfo params, QueryEnvironment *queryEnv,
					DestReceiver *dest, QueryCompletion *qc)
{
	int64		query_id;

	if (pwet_tracing())
	{
		pwet_ProcessUtility_traced(pstmt, queryString, readOnlyTree, context,
								   params, queryEnv, dest, qc);
		return;
	}

	query_id = pstmt->queryId;
	if (prev_ProcessUtility_hook != NULL)
		prev_ProcessUtility_hook(pstmt, queryString, readOnlyTree, context,
								 params, queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
								params, queryEnv, dest, qc);

	/* this very statement can have switched capture to trace (SET) */
	if (pwet_tracing())
		pwet_marker_end(PWET_TRACE_UTILITY_END, query_id, true);
}

/*
 * Subtransaction callback, registered at trace only.  It keeps IN_XACT
 * right across the events that happen after a statement's last marker:
 * START_SUB sets it (the new subtransaction is in progress), COMMIT_SUB sets
 * it without asking IsTransactionState() (the subtransaction is already
 * TRANS_COMMIT there although its parent is in progress), ABORT_SUB clears
 * it.  At ABORT_SUB it also walks the frames: a statement that failed inside
 * a savepoint at top level never reaches ExecutorEnd or UtilityEnd, and
 * PostgresMain() has already cleared error_context_stack, so with no frame of
 * ours left the statement is over (AFTER_STATEMENT, not IN_UTILITY); inside
 * a PL/pgSQL EXCEPTION block the enclosing hooks' frames are still there and
 * the enclosing hook ends the statement.
 */
static void
pwet_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
					  SubTransactionId parentSubid, void *arg)
{
	if (pwet_exiting || !pwet_tracing())
		return;

	switch (event)
	{
		case SUBXACT_EVENT_START_SUB:
			if (IsTransactionState())
				pwet_tag_flags |= PWET_TAG_IN_XACT;
			else
				pwet_tag_flags &= ~PWET_TAG_IN_XACT;
			break;
		case SUBXACT_EVENT_COMMIT_SUB:
			pwet_tag_flags |= PWET_TAG_IN_XACT;
			break;
		case SUBXACT_EVENT_ABORT_SUB:
			{
				PwetDepths	d = pwet_frame_depths();

				pwet_tag_flags &= ~PWET_TAG_IN_XACT;
				if (d.utility > 0)
					pwet_tag_flags |= PWET_TAG_IN_UTILITY;
				else
					pwet_tag_flags &= ~PWET_TAG_IN_UTILITY;
				if (d.exec == 0 && d.utility == 0)
					pwet_tag_flags |= PWET_TAG_AFTER_STMT;
			}
			break;
		default:
			return;
	}
	pwet_tag_publish();
}

/* ----------------------------------------------------------------------
 * Reconcile
 * ----------------------------------------------------------------------
 */

/*
 * Has this process got far enough in its start-up for reconcile to work?
 * With the custom statistics kind, its init_backend_cb says so.  Without the
 * kind (capture was off when the library was loaded) there is no such
 * callback, and the test is direct: a process of the server with a PGPROC.
 */
static inline bool
pwet_process_ready(void)
{
	if (pwet_kind_registered)
		return pwet_backend_ready;
	return IsUnderPostmaster && MyProc != NULL &&
		MyProcNumber != INVALID_PROC_NUMBER;
}

/* Is this a point where reconcile may drain, allocate and take locks? */
static inline bool
pwet_at_safe_point(void)
{
	return pwet_process_ready() && !pwet_exiting && !pwet_in_callback &&
		!pwet_in_reconcile && IsUnderPostmaster && pwet_ctl != NULL &&
		MyProcNumber != INVALID_PROC_NUMBER && MyProcNumber < PWET_NUM_SLOTS &&
		InterruptHoldoffCount == 0 && CritSectionCount == 0 &&
		!proc_exit_inprogress;
}

/*
 * Leave an error handler of reconcile: release the LWLocks the failed code
 * may hold (see the header: the caller holds none), then put back the
 * counters that ereport(ERROR) reset, then the memory context.  The order
 * matters: LWLockReleaseAll() balances its own HOLD/RESUME_INTERRUPTS and
 * must run while the count is still the zero that errfinish() left.
 */
static void
pwet_error_recover(MemoryContext oldcxt, const PwetHoldoffs *holdoffs)
{
	LWLockReleaseAll();
	pwet_restore_holdoffs(holdoffs);
	MemoryContextSwitchTo(oldcxt);
}

/*
 * Register the stats-level transaction callback.  Called by reconcile (and
 * by the assign hook for a pending change) when no callback of ours is
 * registered for the stats level.  The trace callback is registered after it
 * (trace setup) and so sits in front of it in the callback list: see
 * pwet_trace_xact_callback().
 */
static void
pwet_register_xact_callback(void)
{
	/*
	 * Assumes that no assign hook of this GUC runs inside CallXactCallbacks()
	 * (in core AtEOXact_GUC() comes after the callbacks); a foreign xact
	 * callback calling set_config() on it could remove the saved next item.
	 *
	 * Keep the order: the trace callback is called first.  A trace callback
	 * that survived a pending unhook at off is registered before this one, so
	 * it is taken out now and registered again by trace setup.
	 */
	if (pwet_trace_xact_registered)
	{
		UnregisterXactCallback(pwet_trace_xact_callback, NULL);
		pwet_trace_xact_registered = false;
	}
	RegisterXactCallback(pwet_xact_callback, NULL);
	pwet_xact_registered = true;
}

/*
 * Set up what the trace level needs, each step only if it is not done yet and
 * its flag set only after it succeeded: the marker queue, the ring, the
 * statement hooks, the subtransaction callback and the trace transaction
 * callback.  May throw.  The ring comes before the hooks so that a failure
 * leaves no hook behind.  The hooks are wanted again, so an unhook that was
 * pending from an earlier switch to off is no longer needed.
 */
static void
pwet_trace_setup(void)
{
	pwet_reconcile_pending = false;
	if (pwet_queue == NULL)
	{
		PwetQueuedMarker *q = MemoryContextAlloc(TopMemoryContext,
												 PWET_QUEUE_SIZE *
												 sizeof(PwetQueuedMarker));

		pwet_queue_head = 0;
		pwet_queue_count = 0;
		pwet_queue = q;
	}
	if (pwet_my_ring == NULL)
		pwet_attach_ring();
	pwet_install_hooks();
	if (!pwet_subxact_registered)
	{
		RegisterSubXactCallback(pwet_subxact_callback, NULL);
		pwet_subxact_registered = true;
	}
	if (!pwet_trace_xact_registered)
	{
		RegisterXactCallback(pwet_trace_xact_callback, NULL);
		pwet_trace_xact_registered = true;
	}
}

/*
 * Undo the trace level.  Whatever is buffered is delivered first and then the
 * markers behind it are written (the only legal order, B5-window); the ring is
 * freed, the queue released, the subtransaction callback removed and the
 * hooks that are still ours taken out.  The trace transaction callback goes
 * with them, unless the unhook had to wait for depth 0: it then stays to
 * complete it at PRE_COMMIT.  Idempotent, and valid for a partly set up trace
 * level.  May throw (ring release).
 */
static void
pwet_trace_teardown(void)
{
	pwet_tag_flags = 0;

	if (pwet_queue != NULL)
	{
		pwet_drain_and_flush();
		pfree(pwet_queue);
		pwet_queue = NULL;
		pwet_queue_head = 0;
		pwet_queue_count = 0;
	}
	if (pwet_my_ring != NULL)
		pwet_release_ring();
	if (pwet_subxact_registered)
	{
		UnregisterSubXactCallback(pwet_subxact_callback, NULL);
		pwet_subxact_registered = false;
	}
	pwet_unhook_if_head();
	if (pwet_trace_xact_registered && !pwet_reconcile_pending)
	{
		UnregisterXactCallback(pwet_trace_xact_callback, NULL);
		pwet_trace_xact_registered = false;
	}
}

/*
 * Change core's buffer capacity if it is ours and differs.  Core drains the
 * old buffer before it reallocates, which is the legal order with markers
 * queued.  A new buffer takes the global drain interval by itself.  May
 * throw.
 */
static void
pwet_resize_buffer(int cap)
{
	if (pwet_we_enabled_timing && wait_event_report_state.buf != NULL &&
		pwet_buf_cap != cap)
	{
		pgstat_set_wait_event_timing_enabled(true, cap);
		pwet_buf_cap = cap;
	}
}

/* Bring the process in line with the wanted level.  May throw. */
static void
pwet_reconcile_steps(void)
{
	int			want = pwet_forced_off ? PWET_CAPTURE_OFF : pwet_wanted;

	/* somebody else may have disabled timing since we enabled it */
	if (pwet_we_enabled_timing && wait_event_report_state.buf == NULL)
		pwet_we_enabled_timing = false;

	if (want != PWET_CAPTURE_OFF)
	{
		int			cap = (want == PWET_CAPTURE_TRACE) ?
			pwet_trace_buffer_records : WAIT_EVENT_BUF_DEFAULT_CAP;

		if (!pwet_registered)
		{
			/*
			 * If timing is already on for someone else (a buffer exists once
			 * we are registered), share it: it is not resized, and
			 * pwet_we_enabled_timing stays false so that it is never switched
			 * off for them later.  With no other consumer the check below
			 * finds no buffer and enables timing ourselves.
			 */
			if (!pwet_exit_registered)
			{
				/*
				 * Before the first registration, so that the exit callback
				 * runs after core's final drain (LIFO); kept for the life of
				 * the process, and a no-op when there is nothing to undo.
				 */
				before_shmem_exit(pwet_exit, (Datum) 0);
				pwet_exit_registered = true;
			}
			pwet_identity_publish();

#ifdef USE_ASSERT_CHECKING
			/* test points the drain callback runs through the cache */
			INJECTION_POINT_LOAD("pg-wait-event-tracing-drain-error");
#endif
			pgstat_register_wait_event_consumer(pwet_drain_cb, NULL);
			pwet_registered = true;
			pwet_we_enabled_timing = false;
		}

		if (!pwet_we_enabled_timing && wait_event_report_state.buf == NULL)
		{
			pwet_enable_attempted = true;
			pgstat_set_wait_event_timing_enabled(true, cap);
			pwet_enable_attempted = false;
			pwet_we_enabled_timing = true;
			pwet_buf_cap = cap;
			pgstat_set_wait_event_drain_interval(WAIT_EVENT_DRAIN_INTERVAL_NS);
		}

		/*
		 * The ledger, then the payload: allocation and locks, may throw; an
		 * error takes the process to off through the caller's handler.  The
		 * ledger comes first, so that a payload never exists without it.
		 */
		if (pwet_my_ledger == NULL)
			pwet_attach_ledger();
		if (pwet_my_stats == NULL)
			pwet_attach_payload();

		if (!pwet_xact_registered)
			pwet_register_xact_callback();

		if (want == PWET_CAPTURE_TRACE)
		{
			bool		entering = (pwet_level != PWET_CAPTURE_TRACE);

			if (entering)
			{
				/*
				 * Records already buffered, tagged for trace before there is
				 * a ring, are delivered now and count as stats.  The tag is
				 * set and the queue exists only after this.
				 */
				if (wait_event_report_state.buf != NULL)
					pgstat_drain_wait_events();
			}

			/*
			 * On every reconcile at trace, so that a changed
			 * trace_buffer_records takes effect at the next one (core drains
			 * before it reallocates); a reload that changes it marks a
			 * reconcile pending (pwet_assign_trace_buffer_records()).
			 */
			pwet_resize_buffer(cap);
			pwet_trace_setup();
			if (entering)
			{
				/*
				 * Tag at entry: no statement open (AFTER_STATEMENT, so the
				 * next ClientRead is an Idle), IN_XACT as it is, the epoch
				 * continuing the marker counter, and no Idle written yet.
				 */
				pwet_tag_flags = PWET_TAG_AFTER_STMT |
					(IsTransactionState() ? PWET_TAG_IN_XACT : 0);
				pwet_last_idle_epoch = UINT64_MAX;
			}
			pwet_set_tag(PWET_LEVEL_TRACE);
		}
		else
		{
			if (pwet_level == PWET_CAPTURE_TRACE || pwet_queue != NULL ||
				pwet_my_ring != NULL)
			{
				/* new records are stats; those buffered keep their tag */
				pwet_set_tag(PWET_LEVEL_STATS);
				pwet_trace_teardown();
				pwet_resize_buffer(cap);
			}
			else
				pwet_trace_teardown();
			pwet_set_tag(PWET_LEVEL_STATS);
		}
		pwet_level = want;
	}
	else
	{
		/* tag first: waits that start from now on are skipped */
		if (pwet_registered)
			pwet_set_tag(PWET_LEVEL_OFF);

		if (pwet_registered)
		{
			/*
			 * Turning timing off drains first, and our callback accounts the
			 * batch by each record's own level (the ring is still there);
			 * unregistering drains again if timing stays on for another
			 * consumer.  Timing that we did not enable is left on.
			 */
			if ((pwet_we_enabled_timing &&
				 wait_event_report_state.buf != NULL) ||
				pwet_enable_attempted)
				pgstat_set_wait_event_timing_enabled(false, 0);
			pwet_we_enabled_timing = false;
			pwet_enable_attempted = false;
			pgstat_unregister_wait_event_consumer(pwet_drain_cb, NULL);
			pwet_registered = false;
		}
		pwet_we_enabled_timing = false;

		pwet_trace_teardown();

		if (pwet_drain_interval_armed)
		{
			pgstat_set_wait_event_drain_interval(WAIT_EVENT_DRAIN_INTERVAL_NS);
			pwet_drain_interval_armed = false;
		}

		/*
		 * An unhook still waiting for depth 0 is completed by the trace
		 * callback's PRE_COMMIT, which teardown left registered; the stats
		 * callback goes.
		 */
		if (pwet_xact_registered)
		{
			UnregisterXactCallback(pwet_xact_callback, NULL);
			pwet_xact_registered = false;
		}
		if (pwet_my_stats != NULL)
			pwet_release_payload();
		/* the transaction ends still pending go in; the ledger stays */
		if (pwet_my_ledger != NULL && pwet_my_stats == NULL)
			pwet_detach_ledger();
		pwet_level = PWET_CAPTURE_OFF;
	}
}

/*
 * Last resort after a failed reconcile: leave the process at off without
 * raising anything.  Each step is tried on its own.
 */
static void
pwet_reconcile_force_off(void)
{
	MemoryContext oldcxt = CurrentMemoryContext;
	PwetHoldoffs holdoffs;

	pwet_forced_off = true;
	pwet_save_holdoffs(&holdoffs);

	PG_TRY();
	{
		pwet_reconcile_steps();
	}
	PG_CATCH();
	{
		pwet_error_recover(oldcxt, &holdoffs);
		FlushErrorState();

		/*
		 * The state flags are updated by the steps only after each step has
		 * succeeded, so they still describe what is really in place; they are
		 * not touched here (a consumer that stays registered must still be
		 * unregistered by the next attempt, and a callback registered twice
		 * would run twice).  The payload pointer is cleared by the release
		 * itself.  Not pending: the next SET or reload retries from the true
		 * state.
		 */
		pwet_level = PWET_CAPTURE_OFF;
		pwet_reconcile_failed = true;
	}
	PG_END_TRY();
}

/*
 * Make the process match the wanted level.  Declarative over the real state
 * flags; one PG_TRY turns an error into one LOG line, leaves the process at
 * off and records the failure for the process view.  Callers have checked
 * that this is a safe point.
 */
static void
pwet_reconcile(void)
{
	MemoryContext oldcxt = CurrentMemoryContext;
	PwetHoldoffs holdoffs;

	if (pwet_in_reconcile)
		return;

	pwet_in_reconcile = true;
	pwet_reconcile_pending = false;
	pwet_save_holdoffs(&holdoffs);

	PG_TRY();
	{
		pwet_reconcile_steps();
		if (!pwet_forced_off)
			pwet_reconcile_failed = false;
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		pwet_error_recover(oldcxt, &holdoffs);
		edata = CopyErrorData();
		FlushErrorState();

		/* a DSA chunk allocated for a payload that was never published */
		if (DsaPointerIsValid(pwet_attaching_ptr) && pwet_stats_dsa != NULL)
			dsa_free(pwet_stats_dsa, pwet_attaching_ptr);
		pwet_attaching_ptr = InvalidDsaPointer;
		if (DsaPointerIsValid(pwet_attaching_ring_ptr) &&
			pwet_trace_dsa != NULL)
			dsa_free(pwet_trace_dsa, pwet_attaching_ring_ptr);
		pwet_attaching_ring_ptr = InvalidDsaPointer;
		ereport(LOG,
				(errmsg("pg_wait_event_tracing: could not change the capture level, capture is turned off in this process: %s",
						edata->message)));
		FreeErrorData(edata);
		pwet_reconcile_failed = true;

		/*
		 * Transaction ends pending since the last batch are kept: they were
		 * counted only while the payload was attached, that is while the
		 * drain callback accounted this process's waits, and the off below
		 * adds them after its drain.
		 */
		pwet_reconcile_force_off();
	}
	PG_END_TRY();

	pwet_in_reconcile = false;
	pwet_publish_flags();
}

static void
pwet_reconcile_if_pending(void)
{
	if (pwet_reconcile_pending && pwet_at_safe_point())
		pwet_reconcile();
}

/*
 * Is this the postmaster (or a single-user process) applying a changed
 * setting after start-up, as opposed to the library loading?
 */
static inline bool
pwet_in_postmaster_reload(void)
{
	return IsPostmasterEnvironment && !IsUnderPostmaster &&
		!process_shared_preload_libraries_in_progress;
}

/*
 * GUC check hook for trace_ring_size: the ring's record count must be a power
 * of two for the writer's mask indexing.  A record is 32 bytes, so the size
 * in KB is a power of two exactly when the record count is.
 */
static bool
pwet_check_trace_ring_size(int *newval, void **extra, GucSource source)
{
	int			v = *newval;

	if (v <= 0 || (v & (v - 1)) != 0)
	{
		GUC_check_errdetail("pg_wait_event_tracing.trace_ring_size must be a positive power of two.");
		return false;
	}
	return true;
}

/*
 * Assign hook of trace_buffer_records (PGC_SIGHUP).  A process already at
 * trace takes a changed capacity at its next reconcile point (core drains the
 * old buffer before it reallocates, which reconcile then does), so the change
 * is only marked pending here: an assign hook of a reload is not a point
 * where this module drains.  At off and stats, and wherever timing is not
 * ours to resize, the capacity is not used and nothing happens; the next
 * switch to trace reads the setting.
 *
 * A backend reaches the next point at the latest at the commit of its next
 * statement.  An auxiliary process has no statements: it reconciles when a
 * reload applies pg_wait_event_tracing.capture from the configuration files,
 * which a reload does whether or not that value changed.  So the change is
 * applied in the same reload when the effective capture line comes after the
 * trace_buffer_records line (the files are applied in order,
 * postgresql.auto.conf last), else at the next reload; and not before a
 * restart when capture is set on the command line, which no reload applies.
 * Meanwhile the process view shows the process as pending.
 */
static void
pwet_assign_trace_buffer_records(int newval, void *extra)
{
	if (pwet_level == PWET_CAPTURE_TRACE && pwet_we_enabled_timing &&
		newval != pwet_buf_cap)
	{
		pwet_reconcile_pending = true;
		pwet_publish_flags();
	}
}

/*
 * Assign hook.  The wanted level is stored and the tag level changes at
 * once, which is a plain store and allowed anywhere, so waits that start
 * from now on are accounted or skipped accordingly.  Reconciling needs a
 * point where draining and allocating is allowed; where there is none (for
 * instance AtEOXact_GUC() reverting a SET LOCAL while a commit holds
 * interrupts) the change is only marked pending, and nothing else happens:
 * the pending reconcile completes at the next safe point.
 */
static void
pwet_assign_capture(int newval, void *extra)
{
	pwet_wanted = newval;
	pwet_forced_off = false;

	/*
	 * only the LEVEL bits of the shadow tag change here; reconcile does the
	 * rest
	 */
	if (pwet_registered)
		pwet_set_tag(newval == PWET_CAPTURE_OFF ? PWET_LEVEL_OFF :
					 newval == PWET_CAPTURE_TRACE ? PWET_LEVEL_TRACE :
					 PWET_LEVEL_STATS);

	if (pwet_at_safe_point())
	{
		/*
		 * loads the test point for the unsafe branch below (no cost
		 * otherwise)
		 */
		INJECTION_POINT_LOAD("pg-wait-event-tracing-assign-register");
		pwet_reconcile();
	}
	else
	{
		/*
		 * Nothing to complete when the new level is off and nothing is
		 * registered, enabled or attached: a process that starts with the
		 * default (the assign hook runs before it has a PGPROC) must not show
		 * a pending change.
		 */
		pwet_reconcile_pending = (newval != PWET_CAPTURE_OFF ||
								  pwet_registered || pwet_xact_registered ||
								  pwet_my_stats != NULL ||
								  pwet_enable_attempted ||
								  (pwet_reconcile_pending &&
								   pwet_hooks_installed != 0));

		/*
		 * A pending change to a level that is on must find the transaction
		 * callback that completes it at the next commit, even if the process
		 * is off just now (a SET LOCAL ... = off reverting at commit): the
		 * callback is registered only while capture is on.  Registering is a
		 * small allocation in TopMemoryContext and needs no safe point.
		 * Reconcile keeps the registration if the level is on and removes it
		 * again otherwise.
		 *
		 * The postmaster registers it too at every reload with capture on
		 * (not while the library is loading): the processes it forks
		 * afterwards inherit the callback and the pending change, and a
		 * backend completes it in the commit of its start-up transaction.
		 * Going back to off, the postmaster removes it again, so that an off
		 * server has no callback in any new process.
		 *
		 * The allocation can fail, and this hook can run in a commit that has
		 * already been recorded, where an error is a PANIC.  Hold-offs are
		 * put back and the change stays pending.  No LWLock is released here:
		 * the code inside the PG_TRY takes none, and the lock state of a
		 * commit or abort in progress is not ours to change.  An error is
		 * caught only if it is still an ERROR: in a critical section it is a
		 * PANIC, and during proc_exit a FATAL, and there is nothing to
		 * register at exit anyway.  FlushErrorState() empties the whole error
		 * stack, so an error that an outer handler is still processing would
		 * be lost too; the only error raised here is an out-of-memory in a
		 * 24-byte allocation, and core's own handlers copy or emit the error
		 * before they run code that could get here.
		 */
		if (newval != PWET_CAPTURE_OFF)
		{
			if (!pwet_exiting && !proc_exit_inprogress &&
				!pwet_xact_registered &&
				(pwet_process_ready() || pwet_in_postmaster_reload()))
			{
				MemoryContext oldcxt = CurrentMemoryContext;
				PwetHoldoffs holdoffs;

				pwet_save_holdoffs(&holdoffs);
				PG_TRY();
				{
					INJECTION_POINT_CACHED("pg-wait-event-tracing-assign-register",
										   NULL);
					pwet_register_xact_callback();
				}
				PG_CATCH();
				{
					pwet_restore_holdoffs(&holdoffs);
					MemoryContextSwitchTo(oldcxt);
					FlushErrorState();
				}
				PG_END_TRY();
			}
		}
		else if (pwet_in_postmaster_reload())
		{
			if (pwet_xact_registered)
			{
				UnregisterXactCallback(pwet_xact_callback, NULL);
				pwet_xact_registered = false;
			}
			pwet_reconcile_pending = false;
		}
		pwet_publish_flags();
	}
}

/* ----------------------------------------------------------------------
 * Process start, exit and transaction callback
 * ----------------------------------------------------------------------
 */

/*
 * Transaction callback, registered while capture is on.  It counts the
 * transaction ends for the ledger, completes a pending reconcile at the last
 * point before commit where interrupts are not yet held, and, with
 * drain_at_idle, asks for an early drain through the
 * public drain interval: at PRE_COMMIT the interval is set to zero, so the
 * commit's own WAL flush wait raises core's time trigger when it ends, and
 * the commit/abort callback puts the default back.  The interval is armed
 * only if a buffer exists and restored only if we armed it.
 */
static void
pwet_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_PRE_PREPARE:
			pwet_reconcile_if_pending();
			if (pwet_drain_at_idle && pwet_xact_registered &&
				!pwet_drain_interval_armed &&
				wait_event_report_state.buf != NULL)
			{
				pgstat_set_wait_event_drain_interval(0);
				pwet_drain_interval_armed = true;
			}
			break;

		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PREPARE:
		case XACT_EVENT_ABORT:

			/*
			 * Count the transaction end while this process captures: its
			 * payload is attached, which is the drain callback's own
			 * condition for accounting a batch (the payload implies the
			 * ledger: reconcile attaches the ledger first and lets it go
			 * last), and capture is still wanted (a SET LOCAL value counts:
			 * the GUC is restored after the callbacks).  Not in parallel
			 * workers, whose leader counts the transaction.  Added to the
			 * ledger in the bracket of the next batch, so a count pending
			 * belongs to a transaction whose waits are accounted.
			 */
			if (pwet_my_stats != NULL && pwet_wanted != PWET_CAPTURE_OFF &&
				!IsParallelWorker())
			{
				pwet_pending_xact[event == XACT_EVENT_COMMIT ? PWET_XACT_COMMIT :
								  event == XACT_EVENT_ABORT ? PWET_XACT_ABORT :
								  PWET_XACT_PREPARE]++;
				pwet_xact_pending = true;
			}
			if (pwet_drain_interval_armed)
			{
				pgstat_set_wait_event_drain_interval(WAIT_EVENT_DRAIN_INTERVAL_NS);
				pwet_drain_interval_armed = false;
			}
			break;

		default:
			break;
	}
}

/*
 * Transaction callback of the trace level, registered by trace setup after
 * the one above (so it is called first) and removed at teardown, or when a
 * pending unhook has completed.  Only this one knows about markers and the
 * exit order, so that the callback above is the stats level's, unchanged.
 *
 * At exit this callback does nothing.  Without the custom kind pwet_exit()
 * runs before the exit-time abort, and the statement hooks may still queue
 * markers during that abort; nothing is drained or written then (the hooks
 * check pwet_exiting before they drain), the ring is already orphaned and the
 * queue goes with the process.
 *
 * It completes a pending reconcile (an unhook that waited for depth 0) at
 * PRE_COMMIT, but only if the callback above is not registered: that one
 * completes it otherwise, and a reconcile that removes this callback runs
 * safely from the callback above only because this one has already been
 * called (the list is walked with the next item saved).
 */
static void
pwet_trace_xact_callback(XactEvent event, void *arg)
{
	if (pwet_exiting)
		return;

	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_PRE_PREPARE:
			if (!pwet_xact_registered)
				pwet_reconcile_if_pending();
			break;

		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PREPARE:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PARALLEL_ABORT:
			if (pwet_tracing() && pwet_queue != NULL)
			{
				bool		commit = (event == XACT_EVENT_COMMIT ||
									  event == XACT_EVENT_PREPARE ||
									  event == XACT_EVENT_PARALLEL_COMMIT);

				pwet_marker_txn(commit ? PWET_TRACE_TXN_COMMIT :
								PWET_TRACE_TXN_ABORT);
			}
			break;

		default:
			break;
	}
}

/*
 * Exit callback, registered first in every process, so it runs after core's
 * final drain (before_shmem_exit callbacks run last-in first-out).  A process
 * that never enabled capture has nothing to do: one flag test, no shared
 * memory touched.
 */
static void
pwet_exit(int code, Datum arg)
{
	if (!pwet_identity_set && !pwet_registered)
		return;

	pwet_exiting = true;
	pwet_reconcile_pending = false;

	/*
	 * Unregistering drains if core's final drain has not run; afterwards the
	 * registry is empty and this is a no-op.
	 */
	if (pwet_registered)
	{
		pgstat_unregister_wait_event_consumer(pwet_drain_cb, NULL);
		pwet_registered = false;
	}

	/*
	 * The markers still queued follow whatever the unregistration (or core's
	 * final drain before it) delivered, so they can be written now.  With no
	 * ring (never attached, or reconcile has not run since the level changed)
	 * they are dropped and counted: nothing is attached here.  The ring then
	 * becomes post-mortem data.
	 */
	if (pwet_queue != NULL)
	{
		/*
		 * A consumer error in core's final drain is a FATAL inside
		 * proc_exit(): errstart() raises it from ERROR, so the PG_CATCH of
		 * wait_event_timing_shutdown() and the PG_FINALLY of the drain never
		 * run, and the buffer is left with draining set and its records in
		 * it.  The queued markers must not be written behind records that
		 * were never delivered: drop them and count them, as the no-ring
		 * branch of pwet_flush_markers() does.
		 */
		if (wait_event_report_state.buf != NULL &&
			wait_event_report_state.buf->count > 0)
		{
			pwet_n_markers_dropped += pwet_queue_count;
			pwet_queue_count = 0;
			pwet_queue_head = 0;
			if (pwet_identity_set)
				pg_atomic_write_u64(&pwet_ctl[MyProcNumber].pub_markers_dropped,
									pwet_n_markers_dropped);
		}
		else
			pwet_flush_markers();
		pwet_publish_counters();
	}

	/*
	 * The ledger: the transaction ends still pending go in (those of an
	 * exit-time abort that ran before this callback included), then it is
	 * closed for good.  Nothing writes it between here and ProcKill(), which
	 * releases the ProcNumber to a successor that continues it.
	 */
	pwet_ledger_flush_xacts();
	pwet_my_ledger = NULL;
	pwet_ledger_closed = true;

	if (pwet_my_ring != NULL)
		pwet_orphan_ring();

	/* from here on the identity is gone before the payload is touched */
	pwet_identity_clear();
	if (pwet_ctl != NULL)
	{
		PwetSlot   *slot = &pwet_ctl[MyProcNumber];

		pwet_my_stats = NULL;
		if (pwet_stats_dsa != NULL)
		{
			LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
			if (DsaPointerIsValid(slot->stats_ptr))
			{
				dsa_free(pwet_stats_dsa, slot->stats_ptr);
				slot->stats_ptr = InvalidDsaPointer;
				pg_atomic_fetch_add_u32(&slot->generation, 1);
			}
			LWLockRelease(pwet_lock);
		}
	}

	/* what is left of the capture state of this process */
	pwet_level = PWET_CAPTURE_OFF;
	pwet_ledger_discard_xacts();
}

/*
 * Called once in every process that runs BaseInit(), by pgstat_initialize();
 * the custom statistics kind exists only if capture was configured on when
 * the library was loaded.  Registers the exit callback first, then reconciles
 * if capture is configured.  The postmaster's statics are inherited by a
 * forked child and a child of EXEC_BACKEND has run the assign hook before it
 * gets here, so "wanted" and "pending" may already be set; what has to hold
 * is that nothing is registered yet.
 */
static void
pwet_pgstat_init_backend(void)
{
	if (!IsUnderPostmaster || pwet_ctl == NULL ||
		MyProcNumber == INVALID_PROC_NUMBER || MyProcNumber >= PWET_NUM_SLOTS)
		return;

	/* the postmaster may have registered the xact callback: it is inherited */
	Assert(!pwet_registered && pwet_hooks_installed == 0 &&
		   !pwet_we_enabled_timing && !pwet_enable_attempted);
	Assert(wait_event_report_state.buf == NULL);

	if (!pwet_exit_registered)
	{
		before_shmem_exit(pwet_exit, (Datum) 0);
		pwet_exit_registered = true;
	}
	pwet_backend_ready = true;

	if (pwet_wanted != PWET_CAPTURE_OFF)
		pwet_reconcile();
	pwet_reconcile_pending = false;
}

static const PgStat_KindInfo pwet_pgstat_kind = {
	.name = "pg_wait_event_tracing",
	.fixed_amount = false,
	.write_to_file = false,
	.init_backend_cb = pwet_pgstat_init_backend,
};

/* ----------------------------------------------------------------------
 * Own-process synchronisation
 * ----------------------------------------------------------------------
 */

/*
 * Bring this process's view up to date at a safe point: complete a pending
 * reconcile, deliver everything buffered, apply a requested reset.  Called by
 * the module's SQL readers and by reset, so a session always sees its own
 * latest waits.
 */
static void
pwet_sync_self(void)
{
	pwet_reconcile_if_pending();

	pwet_drain_and_flush();

	pwet_apply_pending_reset();
	pwet_reconcile_if_pending();
}

/*
 * Names of wait events for the readers (pwet_event_name(), in "Instance
 * totals" below): a custom event id that is not registered gets a
 * placeholder name instead of an error.
 */
typedef struct PwetCustomName PwetCustomName;

typedef struct PwetNames
{
	PwetCustomName *custom;
	int			ncustom;		/* -1: not looked up yet */
} PwetNames;

static pg_always_inline const char *pwet_event_name(uint32 info,
													PwetNames *names);

/* ----------------------------------------------------------------------
 * SQL: readers
 * ----------------------------------------------------------------------
 */

/*
 * Resolve a pid argument to a [start, end) range of ProcNumbers.  Returns
 * false if the SRF should emit zero rows (unknown pid).
 */
static bool
pwet_pid_range(FunctionCallInfo fcinfo, int argnum, int *out_start, int *out_end)
{
	if (PG_ARGISNULL(argnum))
	{
		*out_start = 0;
		*out_end = PWET_NUM_SLOTS;
		return true;
	}
	else
	{
		int			target_pid = PG_GETARG_INT32(argnum);
		PGPROC	   *proc;
		int			procnumber;

		proc = BackendPidGetProc(target_pid);
		if (proc == NULL)
			proc = AuxiliaryPidGetProc(target_pid);
		if (proc == NULL)
			return false;

		procnumber = GetNumberFromPGProc(proc);
		if (procnumber < 0 || procnumber >= PWET_NUM_SLOTS)
			return false;

		*out_start = procnumber;
		*out_end = procnumber + 1;
		return true;
	}
}

/*
 * Lock-free read of a slot's owner identity, with the read barrier between
 * the two fields.  The caller compares them with the live PgBackendStatus
 * entry.
 */
static inline void
pwet_read_identity(PwetSlot *slot, uint32 *pid, uint64 *start)
{
	*pid = pg_atomic_read_u32(&slot->owner_pid);
	pg_read_barrier();
	*start = pg_atomic_read_u64(&slot->owner_start);
}

static inline bool
pwet_identity_matches(PwetSlot *slot, PgBackendStatus *beentry)
{
	uint32		pid;
	uint64		start;

	pwet_read_identity(slot, &pid, &start);
	return pid == (uint32) beentry->st_procpid &&
		start == (uint64) beentry->st_proc_start_timestamp;
}

/*
 * Copy len bytes of a payload into dst, accepting the copy only if no
 * structural change overlapped it: the SHARED struct_seq must be even before
 * the copy and unchanged after it.  Counter fields are not covered: they
 * remain approximate within a row, by design.
 */
static bool
pwet_copy_stable(PwetStats *src, void *dst, Size len)
{
	uint32		seq = pg_atomic_read_u32(&src->struct_seq);

	if (seq & 1)
		return false;
	pg_read_barrier();
	memcpy(dst, src, len);
	pg_read_barrier();
	return pg_atomic_read_u32(&src->struct_seq) == seq;
}

/*
 * Validate an accepted copy before indexing with its dimensions: they must
 * equal what the (PGC_POSTMASTER) configuration dictates, num_used must be in
 * range, and every occupied hash row must name a dense slot below num_used,
 * with exactly num_used rows occupied.
 */
static bool
pwet_snapshot_valid(PwetStats *snapshot)
{
	PwetLWLockHash *hash = &snapshot->lwlock_hash;
	PwetLWLockHashEntry *entries;
	int			used = 0;
	int			i;

	if (hash->max_entries != pwet_max_tranches ||
		hash->hash_size != pwet_hash_size_for(pwet_max_tranches) ||
		hash->num_used < 0 || hash->num_used > hash->max_entries)
		return false;

	entries = pwet_lwlock_hash_entries(snapshot);
	for (i = 0; i < hash->hash_size; i++)
	{
		if (entries[i].tranche_id == PWET_LWLOCK_EMPTY)
			continue;
		if (entries[i].dense_idx >= hash->num_used)
			return false;
		used++;
	}

	return used == hash->num_used;
}

/*
 * Read a process's payload into *snapshot.  Returns false if the slot does
 * not belong to beentry's process or holds no payload.  A copy that
 * overlapped a structural change is retried, with the identity re-read.
 */
static bool
pwet_read_payload(int procnumber, PgBackendStatus *beentry, PwetStats *snapshot)
{
	PwetSlot   *slot = &pwet_ctl[procnumber];
	Size		len = pwet_stats_payload_size(pwet_max_tranches);

	/*
	 * Nothing to read, and no reason to attach to (and so create) the DSA
	 * area, unless some process has a payload.  The unlocked test is only a
	 * shortcut; the decisive one is made under the lock below.
	 */
	if (!DsaPointerIsValid(slot->stats_ptr) || !pwet_ensure_stats_dsa())
		return false;

	for (;;)
	{
		bool		owned;
		bool		stable = false;

		LWLockAcquire(pwet_lock, LW_SHARED);
		owned = DsaPointerIsValid(slot->stats_ptr) &&
			pwet_identity_matches(slot, beentry);
		if (owned)
		{
			stable = pwet_copy_stable(dsa_get_address(pwet_stats_dsa,
													  slot->stats_ptr),
									  snapshot, len);
			pg_read_barrier();
			/* the owner may have left meanwhile */
			stable = stable && pwet_identity_matches(slot, beentry);
		}
		LWLockRelease(pwet_lock);

		if (!owned)
			return false;
		if (stable)
			return true;

		CHECK_FOR_INTERRUPTS();
	}
}

static void
pwet_emit_timing_row(ReturnSetInfo *rsinfo, PgBackendStatus *beentry,
					 int procnumber, uint32 wait_event_info,
					 PwetTimingEntry *entry, ArrayType *histogram,
					 int64 *histogram_data, PwetNames *names)
{
	Datum		values[10];
	bool		nulls[10] = {0};
	const char *event_type;
	const char *event_name;
	int			i;

	event_type = pgstat_get_wait_event_type(wait_event_info);
	if (event_type == NULL)
		return;
	event_name = pwet_event_name(wait_event_info, names);

	values[0] = Int32GetDatum(beentry->st_procpid);
	values[1] = CStringGetTextDatum(GetBackendTypeDesc(beentry->st_backendType));
	values[2] = Int32GetDatum(procnumber);
	values[3] = CStringGetTextDatum(event_type);
	values[4] = CStringGetTextDatum(event_name);
	values[5] = Int64GetDatum(entry->count);
	values[6] = Float8GetDatum((double) entry->total_ns / 1000000.0);
	values[7] = Float8GetDatum(entry->count > 0
							   ? (double) entry->total_ns /
							   entry->count / 1000.0 : 0.0);
	values[8] = Float8GetDatum((double) entry->max_ns / 1000.0);
	for (i = 0; i < PWET_HISTOGRAM_BUCKETS; i++)
		histogram_data[i] = entry->histogram[i];
	values[9] = PointerGetDatum(histogram);

	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
}

/*
 * pg_stat_get_wait_event_timing(pid int4, OUT ...)
 *
 * One row per (process, wait event) with a non-zero count.  pid NULL means
 * every process.  A process shows what it has drained; the calling session
 * first drains its own buffer.
 */
Datum
pg_stat_get_wait_event_timing(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	ArrayType  *histogram;
	int64	   *histogram_data;
	PwetStats  *snapshot;
	PwetNames	names = {NULL, -1};
	int			start_idx;
	int			end_idx;
	int			procnumber;

	InitMaterializedSRF(fcinfo, 0);

	pwet_sync_self();

	if (!pwet_pid_range(fcinfo, 0, &start_idx, &end_idx))
		PG_RETURN_VOID();

	snapshot = palloc(pwet_stats_payload_size(pwet_max_tranches));

	{
		Datum		zeros[PWET_HISTOGRAM_BUCKETS];

		memset(zeros, 0, sizeof(zeros));
		histogram = construct_array_builtin(zeros, PWET_HISTOGRAM_BUCKETS,
											INT8OID);
		histogram_data = (int64 *) ARR_DATA_PTR(histogram);
	}

	for (procnumber = start_idx; procnumber < end_idx; procnumber++)
	{
		PgBackendStatus *beentry;
		int			i;

		beentry = pgstat_get_beentry_by_proc_number(procnumber);
		if (beentry == NULL || beentry->st_procpid == 0 ||
			!PWET_HAS_STATS_PRIVS(beentry->st_userid))
			continue;

		if (!pwet_read_payload(procnumber, beentry, snapshot) ||
			!pwet_snapshot_valid(snapshot))
			continue;

		{
			PwetTimingEntry *flat = pwet_flat_events(snapshot);

			for (i = 0; i < (int) PWET_NUM_DENSE_CLASSES; i++)
			{
				uint32		class_id = pwet_dense_classes[i].class_id;
				int			base = pwet_class_base[class_id >> 24];
				int			nevents = pwet_class_n[class_id >> 24];
				int			j;

				for (j = 0; j < nevents; j++)
				{
					PwetTimingEntry *entry = &flat[base + j];

					if (entry->count == 0)
						continue;
					pwet_emit_timing_row(rsinfo, beentry, procnumber,
										 class_id | (uint32) j,
										 entry, histogram, histogram_data,
										 &names);
				}
			}
		}

		{
			PwetLWLockHashEntry *entries = pwet_lwlock_hash_entries(snapshot);
			PwetTimingEntry *events = pwet_lwlock_hash_events(snapshot);

			for (i = 0; i < snapshot->lwlock_hash.hash_size; i++)
			{
				PwetLWLockHashEntry *hash_entry = &entries[i];
				PwetTimingEntry *entry;

				if (hash_entry->tranche_id == PWET_LWLOCK_EMPTY)
					continue;
				entry = &events[hash_entry->dense_idx];
				if (entry->count == 0)
					continue;
				pwet_emit_timing_row(rsinfo, beentry, procnumber,
									 PG_WAIT_LWLOCK | hash_entry->tranche_id,
									 entry, histogram, histogram_data,
									 &names);
			}
		}
	}

	pfree(snapshot);
	PG_RETURN_VOID();
}

/*
 * pg_stat_get_wait_event_timing_overflow(pid int4, OUT ...)
 *
 * One row per process that has an attached payload, with the truncation
 * counters: tranches that did not fit the dictionary, events outside the
 * flat table, resets, and waits core dropped because its buffer was full
 * (their count and total time; per-event detail is lost, the time is not).
 */
Datum
pg_stat_get_wait_event_timing_overflow(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	PwetStats  *snapshot;
	int			start_idx;
	int			end_idx;
	int			procnumber;

	InitMaterializedSRF(fcinfo, 0);

	pwet_sync_self();

	if (!pwet_pid_range(fcinfo, 0, &start_idx, &end_idx))
		PG_RETURN_VOID();

	snapshot = palloc(pwet_stats_payload_size(pwet_max_tranches));

	for (procnumber = start_idx; procnumber < end_idx; procnumber++)
	{
		PgBackendStatus *beentry;
		Datum		values[8];
		bool		nulls[8] = {0};

		beentry = pgstat_get_beentry_by_proc_number(procnumber);
		if (beentry == NULL || beentry->st_procpid == 0 ||
			!PWET_HAS_STATS_PRIVS(beentry->st_userid))
			continue;

		if (!pwet_read_payload(procnumber, beentry, snapshot) ||
			!pwet_snapshot_valid(snapshot))
			continue;

		values[0] = Int32GetDatum(beentry->st_procpid);
		values[1] = CStringGetTextDatum(GetBackendTypeDesc(beentry->st_backendType));
		values[2] = Int32GetDatum(procnumber);
		values[3] = Int64GetDatum(snapshot->lwlock_overflow_count);
		values[4] = Int64GetDatum(snapshot->flat_overflow_count);
		values[5] = Int64GetDatum(snapshot->reset_count);
		values[6] = Int64GetDatum(snapshot->dropped_waits);
		values[7] = Int64GetDatum(snapshot->dropped_ns);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	pfree(snapshot);
	PG_RETURN_VOID();
}

/* ----------------------------------------------------------------------
 * SQL: trace readers
 * ----------------------------------------------------------------------
 */

/* Decoded, SRF-shaped view of one trace record */
typedef struct PwetTraceRowFields
{
	const char *event_type;
	const char *event_name;
	double		duration_us;
	int64		query_id;
	int32		depth;
} PwetTraceRowFields;

/*
 * Decode a record into the SRF's row shape.  False if nothing should be
 * emitted: a type this build does not know, or a wait event 0.  The check
 * for a NULL type is defensive: pgstat_get_wait_event_type() returns NULL
 * only for 0, and "???" for a class it does not know.
 */
static bool
pwet_decode_trace_record(const PwetTraceCopy *rec, PwetTraceRowFields *out,
						 PwetNames *names)
{
	const char *marker_name = NULL;

	out->duration_us = 0;
	out->query_id = 0;
	out->depth = 0;

	switch (rec->record_type)
	{
		case PWET_TRACE_WAIT:
			if ((uint32) rec->a == 0)
				return false;
			out->event_type = pgstat_get_wait_event_type((uint32) rec->a);
			if (out->event_type == NULL)
				return false;
			out->event_name = pwet_event_name((uint32) rec->a, names);
			out->duration_us = (double) rec->b / 1000.0;
			return true;
		case PWET_TRACE_QUERY_START:
			marker_name = "QueryStart";
			break;
		case PWET_TRACE_EXEC_START:
			marker_name = "ExecStart";
			break;
		case PWET_TRACE_EXEC_END:
			marker_name = "ExecEnd";
			break;
		case PWET_TRACE_UTILITY_START:
			marker_name = "UtilityStart";
			break;
		case PWET_TRACE_UTILITY_END:
			marker_name = "UtilityEnd";
			break;
		case PWET_TRACE_TXN_COMMIT:
			out->event_type = "Query";
			out->event_name = "TxnCommit";
			out->depth = (int32) rec->b;
			return true;
		case PWET_TRACE_TXN_ABORT:
			out->event_type = "Query";
			out->event_name = "TxnAbort";
			out->depth = (int32) rec->b;
			return true;
		case PWET_TRACE_IDLE:
			out->event_type = "Query";
			out->event_name = "Idle";
			return true;
		case PWET_TRACE_IDLE_IN_XACT:
			out->event_type = "Query";
			out->event_name = "IdleInTransaction";
			return true;
		case PWET_TRACE_DROPPED:
			/* waits core dropped: query_id carries their number */
			out->event_type = "Dropped";
			out->event_name = "Dropped";
			out->query_id = rec->a;
			out->duration_us = (double) rec->b / 1000.0;
			return true;
		default:
			return false;
	}

	out->event_type = "Query";
	out->event_name = marker_name;
	out->query_id = rec->a;
	out->depth = (int32) rec->b;
	return true;
}

/* Own-session row shape: no owner_pid column (it is always MyProcPid). */
static void
pwet_emit_trace_row(ReturnSetInfo *rsinfo, uint64 ring_index,
					const PwetTraceCopy *rec, PwetNames *names)
{
	PwetTraceRowFields f;
	Datum		values[7];
	bool		nulls[7] = {0};

	if (!pwet_decode_trace_record(rec, &f, names))
		return;

	values[0] = Int64GetDatum((int64) ring_index);
	values[1] = Int64GetDatum(rec->timestamp_ns);
	values[2] = CStringGetTextDatum(f.event_type);
	values[3] = CStringGetTextDatum(f.event_name);
	values[4] = Float8GetDatum(f.duration_us);
	values[5] = Int64GetDatum(f.query_id);
	values[6] = Int32GetDatum(f.depth);

	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
}

/* Cross-backend row shape: leads with the pid of the ring's producer. */
static void
pwet_emit_trace_row_for_procnumber(ReturnSetInfo *rsinfo, int owner_pid,
								   uint64 ring_index, const PwetTraceCopy *rec,
								   PwetNames *names)
{
	PwetTraceRowFields f;
	Datum		values[8];
	bool		nulls[8] = {0};

	if (!pwet_decode_trace_record(rec, &f, names))
		return;

	values[0] = Int32GetDatum(owner_pid);
	values[1] = Int64GetDatum((int64) ring_index);
	values[2] = Int64GetDatum(rec->timestamp_ns);
	values[3] = CStringGetTextDatum(f.event_type);
	values[4] = CStringGetTextDatum(f.event_name);
	values[5] = Float8GetDatum(f.duration_us);
	values[6] = Int64GetDatum(f.query_id);
	values[7] = Int32GetDatum(f.depth);

	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
}

/*
 * pg_get_backend_wait_event_trace(): the calling session's own ring.  The
 * session is the ring's only writer; it first delivers what it has buffered
 * and writes the markers behind it.
 */
Datum
pg_get_backend_wait_event_trace(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	PwetNames	names = {NULL, -1};
	uint64		write_pos;
	uint64		read_start;
	uint64		ring_size;
	uint64		i;

	InitMaterializedSRF(fcinfo, 0);

	pwet_sync_self();
	if (pwet_my_ring == NULL)
		PG_RETURN_VOID();

	write_pos = pg_atomic_read_u64(&pwet_my_ring->write_pos);
	if (write_pos == 0)
		PG_RETURN_VOID();

	ring_size = (uint64) pwet_my_ring->ring_mask + 1;
	read_start = write_pos > ring_size ? write_pos - ring_size : 0;

	for (i = read_start; i < write_pos; i++)
	{
		PwetTraceCopy copy;

		if (pwet_ring_read(pwet_my_ring, i, &copy))
			pwet_emit_trace_row(rsinfo, i, &copy, &names);
	}

	PG_RETURN_VOID();
}

/*
 * Snapshot procnumber's ring and emit it.  The worst-case buffers are
 * allocated before the lock; the lock (shared) keeps the ring's identity and
 * address stable for the walk, and is released before any row is emitted,
 * because a large result can spill to disk.  Active and orphaned rings are
 * read alike: for an active one the owner is appending and the position
 * encoded seq check catches torn reads, for an orphan it is a pass-through.
 * The shared lock is held across the copy of up to pwet_ring_records() records
 * (about a millisecond for the default 4 MiB ring), which delays the attach,
 * orphaning and exit of other tracing processes by that long, as in the
 * earlier implementation; copying with only the address pinned would need a
 * reference count.
 */
static void
pwet_emit_ring(int procnumber, ReturnSetInfo *rsinfo)
{
	PwetSlot   *slot = &pwet_ctl[procnumber];
	PwetTraceState *ts;
	uint64		write_pos;
	uint64		read_start;
	uint64		ring_size;
	uint64		i;
	PwetTraceCopy *valid_records;
	uint64	   *valid_indexes;
	uint64		valid_count = 0;
	int			owner_pid;
	PwetNames	names = {NULL, -1};

	valid_records = palloc(sizeof(PwetTraceCopy) * pwet_ring_records());
	valid_indexes = palloc(sizeof(uint64) * pwet_ring_records());

	LWLockAcquire(pwet_lock, LW_SHARED);

	if (slot->trace_state == PWET_TRACE_FREE ||
		!DsaPointerIsValid(slot->trace_ptr))
	{
		LWLockRelease(pwet_lock);
		pfree(valid_records);
		pfree(valid_indexes);
		return;
	}

	ts = dsa_get_address(pwet_trace_dsa, slot->trace_ptr);
	owner_pid = slot->trace_owner_pid;

	write_pos = pg_atomic_read_u64(&ts->write_pos);

	/*
	 * Pairs with the pg_write_barrier() in pwet_cursor_close(): the seq of
	 * every slot below write_pos is read after write_pos itself, so the last
	 * slot of the run that published write_pos is seen complete.  A compiler
	 * barrier only on x86-64.
	 */
	pg_read_barrier();
	ring_size = (uint64) ts->ring_mask + 1;
	read_start = write_pos > ring_size ? write_pos - ring_size : 0;

	for (i = read_start; i < write_pos; i++)
	{
		if (pwet_ring_read(ts, i, &valid_records[valid_count]))
			valid_indexes[valid_count++] = i;
	}

	LWLockRelease(pwet_lock);

	for (i = 0; i < valid_count; i++)
		pwet_emit_trace_row_for_procnumber(rsinfo, owner_pid,
										   valid_indexes[i], &valid_records[i],
										   &names);

	pfree(valid_records);
	pfree(valid_indexes);
}

/*
 * pg_get_wait_event_trace(procnumber): the ring of whichever process holds
 * or last held the ProcNumber.  The calling session's own ring is synced
 * first, so a session always sees its own completed waits.
 */
Datum
pg_get_wait_event_trace(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	int32		procnumber = PG_GETARG_INT32(0);

	InitMaterializedSRF(fcinfo, 0);

	if (procnumber < 0 || procnumber >= PWET_NUM_SLOTS)
		PG_RETURN_VOID();

	if (procnumber == MyProcNumber)
		pwet_sync_self();

	/* unlocked shortcut for a free slot */
	if (pwet_ctl[procnumber].trace_state == PWET_TRACE_FREE)
		PG_RETURN_VOID();

	if (!pwet_ensure_trace_dsa())
		PG_RETURN_VOID();

	pwet_emit_ring(procnumber, rsinfo);

	PG_RETURN_VOID();
}

/*
 * pg_stat_clear_orphaned_wait_event_rings(): free every ring whose owner has
 * exited.  Superuser only: it can disrupt any concurrent reader of an
 * orphan.  One slot per lock acquisition, so a long sweep never holds the
 * lock for more than one slot's work.
 */
Datum
pg_stat_clear_orphaned_wait_event_rings(PG_FUNCTION_ARGS)
{
	int64		freed = 0;
	int			i;

	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("permission denied to clear orphaned wait event trace rings"),
				 errdetail("Only roles with the %s attribute may free orphaned trace rings.",
						   "SUPERUSER")));

	if (!pwet_ensure_trace_dsa())
		PG_RETURN_INT64(0);

	for (i = 0; i < PWET_NUM_SLOTS; i++)
	{
		PwetSlot   *slot = &pwet_ctl[i];

		CHECK_FOR_INTERRUPTS();

		if (slot->trace_state != PWET_TRACE_ORPHANED)
			continue;

		LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
		if (slot->trace_state == PWET_TRACE_ORPHANED &&
			DsaPointerIsValid(slot->trace_ptr))
		{
			dsa_free(pwet_trace_dsa, slot->trace_ptr);
			slot->trace_ptr = InvalidDsaPointer;
			slot->trace_state = PWET_TRACE_FREE;
			slot->trace_owner_pid = 0;
			slot->trace_owner_start = 0;
			pg_atomic_fetch_add_u32(&slot->generation, 1);
			freed++;
		}
		LWLockRelease(pwet_lock);
	}

	PG_RETURN_INT64(freed);
}

/* ----------------------------------------------------------------------
 * SQL: reset
 * ----------------------------------------------------------------------
 */

static void
pwet_reset_own(void)
{
	pwet_sync_self();

	if (pwet_my_stats != NULL)
		pwet_stats_reset(pwet_my_stats);
}

/*
 * Replicate the target-authorization checks of pg_signal_backend(): a
 * non-superuser cannot touch a superuser-owned or role-less target, and
 * otherwise needs privileges of the target role or of pg_signal_backend.
 */
static void
pwet_check_reset_privileges(Oid target_role)
{
	if (!OidIsValid(target_role) || superuser_arg(target_role))
	{
		if (!superuser())
			ereport(ERROR,
					(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("permission denied to reset another backend's wait event timing statistics"),
					 errdetail("Only roles with the %s attribute may reset statistics of a superuser-owned or role-less backend.",
							   "SUPERUSER")));
	}
	else if (!has_privs_of_role(GetUserId(), target_role) &&
			 !has_privs_of_role(GetUserId(), ROLE_PG_SIGNAL_BACKEND))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("permission denied to reset another backend's wait event timing statistics"),
				 errdetail("Only roles with privileges of the target role or the \"%s\" role may reset another backend's wait event timing statistics.",
						   "pg_signal_backend")));
}

/*
 * Request a reset on the given slot, if it is still owned by
 * target_pid/target_start.  The owning process applies it at its next drain,
 * or its next call of one of the module's SQL functions.  Re-checking the
 * owner identity under the lock that publishes the request keeps it from
 * landing on a successor that has since reused the ProcNumber.
 */
static void
pwet_request_reset(int procnumber, int target_pid, TimestampTz target_start)
{
	PwetSlot   *slot = &pwet_ctl[procnumber];
	uint32		pid;
	uint64		start;

	INJECTION_POINT("pg-wait-event-tracing-reset-before-publish", NULL);

	LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
	pwet_read_identity(slot, &pid, &start);
	if (pid == (uint32) target_pid && start == (uint64) target_start)
		pg_atomic_fetch_add_u32(&slot->reset_generation, 1);
	LWLockRelease(pwet_lock);
}

/*
 * pg_stat_reset_wait_event_timing(pid int4)
 *
 *   NULL or own pid : reset the caller's own counters synchronously.
 *   another pid     : request a cross-backend reset, subject to the same
 *                     target authorization as pg_signal_backend().
 *   unknown pid     : silent no-op (a WARNING, as pg_signal_backend()).
 */
Datum
pg_stat_reset_wait_event_timing(PG_FUNCTION_ARGS)
{
	int			target_pid;
	PGPROC	   *proc;
	int			procnumber;
	PgBackendStatus *beentry;

	if (PG_ARGISNULL(0) || PG_GETARG_INT32(0) == MyProcPid)
	{
		pwet_reset_own();
		PG_RETURN_VOID();
	}

	target_pid = PG_GETARG_INT32(0);

	proc = BackendPidGetProc(target_pid);
	if (proc == NULL)
	{
		ereport(WARNING,
				(errmsg("PID %d is not a PostgreSQL backend process",
						target_pid)));
		PG_RETURN_VOID();
	}

	procnumber = GetNumberFromPGProc(proc);
	if (procnumber < 0 || procnumber >= PWET_NUM_SLOTS)
		PG_RETURN_VOID();

	pwet_check_reset_privileges(proc->roleId);

	beentry = pgstat_get_beentry_by_proc_number(procnumber);
	if (beentry == NULL || beentry->st_procpid != target_pid)
		PG_RETURN_VOID();		/* gone by the time we got here */

	pwet_request_reset(procnumber, target_pid,
					   beentry->st_proc_start_timestamp);

	PG_RETURN_VOID();
}

/*
 * pg_stat_reset_wait_event_timing_all(): request a reset on every slot.
 * Superuser-only, whatever the script's GRANTs say.
 */
Datum
pg_stat_reset_wait_event_timing_all(PG_FUNCTION_ARGS)
{
	int			i;

	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("permission denied to reset wait event timing statistics for all backends"),
				 errdetail("Only roles with the %s attribute may reset statistics for all backends.",
						   "SUPERUSER")));

	/*
	 * Bumping an unowned slot's generation is harmless (nothing consumes it);
	 * a slot that gets a new owner concurrently takes the current generation
	 * at attach.
	 */
	LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
	for (i = 0; i < PWET_NUM_SLOTS; i++)
		pg_atomic_fetch_add_u32(&pwet_ctl[i].reset_generation, 1);
	LWLockRelease(pwet_lock);

	PG_RETURN_VOID();
}

/* ----------------------------------------------------------------------
 * SQL: capacity, hooks, process view, benchmark
 * ----------------------------------------------------------------------
 */

/*
 * pg_wait_event_tracing_capacity(): one row per dense class plus LWLock
 * (whose capacity is max_tranches), to be compared with "SELECT type,
 * count(*) FROM pg_wait_events GROUP BY type".
 */
Datum
pg_wait_event_tracing_capacity(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Datum		values[2];
	bool		nulls[2] = {0};
	int			i;

	InitMaterializedSRF(fcinfo, 0);

	for (i = 0; i < (int) PWET_NUM_DENSE_CLASSES; i++)
	{
		values[0] = CStringGetTextDatum(pwet_dense_classes[i].name);
		values[1] = Int32GetDatum(pwet_class_n[pwet_dense_classes[i].class_id >> 24]);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	values[0] = CStringGetTextDatum("LWLock");
	values[1] = Int32GetDatum(pwet_max_tranches);
	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);

	PG_RETURN_VOID();
}

/* pg_wait_event_tracing_hooks_installed(): any statement hook here? */
Datum
pg_wait_event_tracing_hooks_installed(PG_FUNCTION_ARGS)
{
	pwet_sync_self();
	PG_RETURN_BOOL(pwet_hooks_installed != 0);
}

static const char *
pwet_level_name(int level)
{
	switch (level)
	{
		case PWET_CAPTURE_STATS:
			return "stats";
		case PWET_CAPTURE_TRACE:
			return "trace";
		default:
			return "off";
	}
}

/*
 * pg_wait_event_tracing_get_processes(): what each process last published
 * about its capture state; the calling process reports its live state.  A
 * process that never enabled capture has published nothing and shows the
 * defaults (off, nothing registered).
 */
Datum
pg_wait_event_tracing_get_processes(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	int			procnumber;

	InitMaterializedSRF(fcinfo, 0);

	/* no sync here: a pending change must stay visible as pending */
	for (procnumber = 0; procnumber < PWET_NUM_SLOTS; procnumber++)
	{
		PgBackendStatus *beentry;
		PwetSlot   *slot = &pwet_ctl[procnumber];
		Datum		values[14];
		bool		nulls[14] = {0};
		uint32		flags = 0;
		uint64		drains = 0,
					records = 0,
					dropped = 0,
					markers_dropped = 0;

		beentry = pgstat_get_beentry_by_proc_number(procnumber);
		if (beentry == NULL || beentry->st_procpid == 0)
			continue;

		if (procnumber == MyProcNumber)
		{
			flags = pwet_flags_now();
			drains = pwet_n_drains;
			records = pwet_n_records;
			dropped = pwet_n_dropped_waits;
			markers_dropped = pwet_n_markers_dropped;
		}
		else if (pwet_identity_matches(slot, beentry))
		{
			uint32		f = pg_atomic_read_u32(&slot->pub_flags);
			uint64		d = pg_atomic_read_u64(&slot->pub_drains);
			uint64		r = pg_atomic_read_u64(&slot->pub_records);
			uint64		dw = pg_atomic_read_u64(&slot->pub_dropped_waits);
			uint64		md = pg_atomic_read_u64(&slot->pub_markers_dropped);

			/* the owner may have been replaced while we read */
			pg_read_barrier();
			if (pwet_identity_matches(slot, beentry))
			{
				flags = f;
				drains = d;
				records = r;
				dropped = dw;
				markers_dropped = md;
			}
		}

		values[0] = Int32GetDatum(beentry->st_procpid);
		values[1] = CStringGetTextDatum(GetBackendTypeDesc(beentry->st_backendType));
		values[2] = Int32GetDatum(procnumber);
		values[3] = CStringGetTextDatum(pwet_level_name((flags >> PWET_PUB_LEVEL_SHIFT) & 0xFF));
		values[4] = BoolGetDatum((flags & PWET_PUB_REGISTERED) != 0);
		values[5] = BoolGetDatum((flags & PWET_PUB_TIMING) != 0);
		values[6] = Int32GetDatum((int32) (flags >> PWET_PUB_HOOKS_SHIFT));
		values[7] = Int64GetDatum((int64) drains);
		values[8] = Int64GetDatum((int64) records);
		values[9] = Int64GetDatum((int64) dropped);
		values[10] = Int64GetDatum((int64) markers_dropped);
		values[11] = BoolGetDatum((flags & PWET_PUB_FAILED) != 0);
		values[12] = BoolGetDatum((flags & PWET_PUB_PENDING) != 0);
		values[13] = BoolGetDatum((flags & PWET_PUB_XACT) != 0);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	PG_RETURN_VOID();
}

/*
 * pg_wait_event_tracing_bench_drain(n int, k int DEFAULT 200,
 *		OUT fixed_ns_per_record float8, OUT random_ns_per_record float8)
 *
 * Microbenchmark of the stats drain callback, for superusers.  The callback
 * is fed batches of n records (three quarters flat events of several
 * classes, one quarter LWLock tranches, all with a valid stats tag) k times
 * on a private payload and a private ledger, and the time per record is
 * returned twice:
 *
 *   fixed_ns_per_record   one batch with a repeating pattern, fed k times;
 *                         the branch predictor learns it, so this is a lower
 *                         bound;
 *   random_ns_per_record  PWET_BENCH_BATCHES distinct batches with random
 *                         events, tranches and log-uniform durations
 *                         (2^7..2^25 ns), cycled k times in total.  The gate
 *                         is judged on this one.  At n = 1536 the 64 batches
 *                         are about 2.3 MiB of records, which stream from L3,
 *                         whereas a real drain finds its buffer in L1/L2: the
 *                         figure is slightly pessimistic for the loads.
 *
 * The process's own capture state, payload and published counters are not
 * touched.
 */
#define PWET_BENCH_BATCHES 64

static const uint32 pwet_bench_classes[] = {PG_WAIT_IPC, PG_WAIT_IO,
PG_WAIT_CLIENT, PG_WAIT_TIMEOUT, PG_WAIT_ACTIVITY};

static void
pwet_bench_fill_fixed(WaitEventRecord *recs, int n, uint32 tag)
{
	for (int i = 0; i < n; i++)
	{
		int			ev = (i * 7) % 4;

		if (i % 4 == 3)
			recs[i].wait_event_info = PG_WAIT_LWLOCK | (uint32) (1 + (i / 4) % 32);
		else
			recs[i].wait_event_info =
				pwet_bench_classes[i % lengthof(pwet_bench_classes)] | (uint32) ev;
		recs[i].context = tag;
		recs[i].duration_ns = INT64CONST(1) << (7 + (i * 7) % 18);
		recs[i].end_ns = i;
	}
}

static void
pwet_bench_fill_random(WaitEventRecord *recs, int n, pg_prng_state *prng,
					   uint32 tag)
{
	for (int i = 0; i < n; i++)
	{
		int			e = (int) pg_prng_uint64_range(prng, 7, 25);

		if (pg_prng_uint64_range(prng, 0, 3) == 3)
			recs[i].wait_event_info = PG_WAIT_LWLOCK |
				(uint32) pg_prng_uint64_range(prng, 1, 32);
		else
		{
			int			ncls = lengthof(pwet_bench_classes);
			uint32		cls;
			int			nev;

			cls = pwet_bench_classes[pg_prng_uint64_range(prng, 0, ncls - 1)];
			nev = pwet_class_n[cls >> 24];

			recs[i].wait_event_info = cls |
				(uint32) pg_prng_uint64_range(prng, 0, Max(nev, 1) - 1);
		}
		recs[i].context = tag;
		recs[i].duration_ns = (INT64CONST(1) << e) |
			(int64) pg_prng_uint64_range(prng, 0, (INT64CONST(1) << e) - 1);
		recs[i].end_ns = i;
	}
}

/* ns per record for k batches taken round-robin from nbatch batches */
static double
pwet_bench_time(WaitEventRecord *recs, int nbatch, int n, int k)
{
	instr_time	t0,
				t1;

	/* warm up one pass over every batch, then measure */
	for (int b = 0; b < nbatch; b++)
		pwet_drain_cb(recs + (size_t) b * n, n, 0, 0, NULL);
	INSTR_TIME_SET_CURRENT(t0);
	for (int j = 0; j < k; j++)
		pwet_drain_cb(recs + (size_t) (j % nbatch) * n, n, 0, 0, NULL);
	INSTR_TIME_SET_CURRENT(t1);
	INSTR_TIME_SUBTRACT(t1, t0);
	return (double) INSTR_TIME_GET_NANOSEC(t1) / ((double) n * (double) k);
}

static Datum
pwet_bench_common(PG_FUNCTION_ARGS, bool trace)
{
	int			n = PG_GETARG_INT32(0);
	int			k = PG_ARGISNULL(1) ? 200 : PG_GETARG_INT32(1);
	int			ring_records = (trace && PG_NARGS() > 2 && !PG_ARGISNULL(2)) ?
		PG_GETARG_INT32(2) : 4096;
	WaitEventRecord *fixed;
	WaitEventRecord *random_recs;
	PwetStats  *priv;
	PwetLedger *priv_ledger;
	PwetStats  *saved_stats = pwet_my_stats;
	PwetLedger *saved_ledger = pwet_my_ledger;
	bool		saved_xact_pending = pwet_xact_pending;
	PwetTraceState *saved_ring = pwet_my_ring;
	PwetQueuedMarker *saved_queue = pwet_queue;
	int			saved_qhead = pwet_queue_head;
	int			saved_qcount = pwet_queue_count;
	PwetTraceState *priv_ring = NULL;
	uint32		tag = PWET_TAG(trace ? PWET_LEVEL_TRACE : PWET_LEVEL_STATS);
	bool		saved_identity = pwet_identity_set;
	bool		saved_forced = pwet_forced_off;
	int			saved_level = pwet_level;
	uint64		saved_ctr[4] = {pwet_n_drains, pwet_n_records,
	pwet_n_dropped_waits, pwet_n_dropped_ns};
	uint32		saved_reset_gen = pwet_last_reset_generation;
	pg_prng_state prng;
	double		fixed_ns = 0,
				random_ns = 0;
	TupleDesc	tupdesc;
	Datum		values[2];
	bool		nulls[2] = {0};

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");
	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser to run the wait event drain benchmark")));
	if (n < 1 || n > 65536 || k < 1 || k > 1000000)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("record count must be 1..65536 and repetitions 1..1000000")));
	if (trace && (ring_records < 256 || ring_records > (1 << 22) ||
				  (ring_records & (ring_records - 1)) != 0))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("ring record count must be a power of two, 256..4194304")));
	if (pwet_ctl == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pg_wait_event_tracing is not loaded")));

	fixed = palloc(mul_size(n, sizeof(WaitEventRecord)));
	pwet_bench_fill_fixed(fixed, n, tag);

	random_recs = palloc(mul_size(mul_size(n, PWET_BENCH_BATCHES),
								  sizeof(WaitEventRecord)));
	pg_prng_seed(&prng, UINT64CONST(0x5EED5EED));
	for (int b = 0; b < PWET_BENCH_BATCHES; b++)
		pwet_bench_fill_random(random_recs + (size_t) b * n, n, &prng, tag);

	priv = palloc0(pwet_stats_payload_size(pwet_max_tranches));
	pg_atomic_init_u32(&priv->struct_seq, 0);
	pwet_stats_reinit(priv, pwet_max_tranches);

	/* a private ledger: the drain callback accounts into both */
	priv_ledger = palloc0(pwet_ledger_size());
	pg_atomic_init_u32(&priv_ledger->changecount, 0);
	priv_ledger->nflat = pwet_nflat;
	priv_ledger->hash_size = pwet_ledger_hash_size;

	if (trace)
	{
		/* a private ring (wrapping, as a busy one does) and an empty queue */
		priv_ring = palloc0(add_size(offsetof(PwetTraceState, records),
									 mul_size(ring_records,
											  sizeof(PwetTraceRecord))));
		pg_atomic_init_u64(&priv_ring->write_pos, 0);
		priv_ring->ring_mask = ring_records - 1;
	}

	PG_TRY();
	{
		pwet_my_stats = priv;
		pwet_my_ledger = priv_ledger;
		pwet_xact_pending = false;
		pwet_my_ring = priv_ring;
		pwet_queue_count = 0;
		/* do not publish the benchmark's counters */
		pwet_identity_set = false;
		pwet_forced_off = false;
		pwet_level = trace ? PWET_CAPTURE_TRACE : PWET_CAPTURE_STATS;
		pwet_last_reset_generation =
			pg_atomic_read_u32(&pwet_ctl[MyProcNumber].reset_generation);

		fixed_ns = pwet_bench_time(fixed, 1, n, k);
		random_ns = pwet_bench_time(random_recs, PWET_BENCH_BATCHES, n, k);
	}
	PG_FINALLY();
	{
		pwet_my_stats = saved_stats;
		pwet_my_ledger = saved_ledger;
		pwet_xact_pending = saved_xact_pending;
		pwet_my_ring = saved_ring;
		pwet_queue = saved_queue;
		pwet_queue_head = saved_qhead;
		pwet_queue_count = saved_qcount;
		pwet_identity_set = saved_identity;
		pwet_forced_off = saved_forced;
		pwet_level = saved_level;
		pwet_n_drains = saved_ctr[0];
		pwet_n_records = saved_ctr[1];
		pwet_n_dropped_waits = saved_ctr[2];
		pwet_n_dropped_ns = saved_ctr[3];
		pwet_last_reset_generation = saved_reset_gen;
	}
	PG_END_TRY();

	pfree(priv);
	pfree(priv_ledger);
	if (priv_ring != NULL)
		pfree(priv_ring);
	pfree(fixed);
	pfree(random_recs);

	values[0] = Float8GetDatum(fixed_ns);
	values[1] = Float8GetDatum(random_ns);
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

Datum
pg_wait_event_tracing_bench_drain(PG_FUNCTION_ARGS)
{
	return pwet_bench_common(fcinfo, false);
}

/*
 * pg_wait_event_tracing_bench_trace(n, k, ring_records): the same measurement
 * for the trace path (statistics accounting plus the ring write of every
 * record, with an empty marker queue) on a private ring of ring_records
 * records, 4096 (128 KiB, cache resident) by default.  The real ring is
 * pwet_ring_records() records (trace_ring_size, 4 MiB by default), whose
 * writes stream to L3 or memory.
 */
Datum
pg_wait_event_tracing_bench_trace(PG_FUNCTION_ARGS)
{
	return pwet_bench_common(fcinfo, true);
}

/* ----------------------------------------------------------------------
 * Instance totals
 * ----------------------------------------------------------------------
 */

/*
 * The totals views sum every lifetime ledger (see the header comment), so
 * they include processes that have exited, and subtract the baseline that
 * the last pg_stat_reset_wait_event_totals() published.  They start from
 * zero at every server start, a crash restart included.
 *
 * Event keys: the full wait_event_info code (the class is the top byte), or
 * one of the reserved negative keys of the rows that stand for waits without
 * an event of their own.  No real key is negative.
 *
 * The reader consists of the SQL functions of this section, with its helpers
 * inlined into them, and has no static variable.  Its shared state (the
 * incarnation, the reset generation and the baseline) is in a small named
 * DSM segment that the first reader or reset creates.
 */
#define PWET_KEY_LWLOCK_OVERFLOW (-1)
#define PWET_KEY_FLAT_OVERFLOW (-2)
#define PWET_KEY_DROPPED (-3)

/*
 * Reading a ledger.  A reader takes no lock: it reads a part of a ledger
 * between two loads of changecount and keeps what it read only if the count
 * was even before and is unchanged after, that is, if no writer bracket
 * (pwet_ledger_begin(), pwet_ledger_end()) overlapped it; otherwise it reads
 * that part again.  Interrupts are checked between retries, so a writer
 * stalled inside its bracket cannot make the reader uncancellable.  That
 * holds only if the caller holds no LWLock (CHECK_FOR_INTERRUPTS() does
 * nothing while interrupts are held), so a caller must not hold one,
 * pwet_lock included, while it reads.  After 100 retries on one ledger the
 * reader sleeps 100 us before each further one; pg_usleep() reports no wait
 * event, so a reader that waits for a writer stopped for good (SIGSTOP, a
 * debugger) shows none in pg_stat_activity.  The caller gets the ledger from
 * the slot's ledger_ptr, read under pwet_lock (as pwet_totals_scan() does)
 * or followed by a read barrier, so that the ledger header the publisher
 * initialized is seen.
 */

/* Count a retry on src; wait a little once there have been many */
static pg_always_inline void
pwet_ledger_read_retry(PwetLedger *src, int *retries)
{
	(*retries)++;
#ifdef USE_ASSERT_CHECKING
	pwet_test_ledger_retries++;
	if (pwet_test_ledger_retry_hook != NULL)
		pwet_test_ledger_retry_hook(src, *retries);
#endif
	CHECK_FOR_INTERRUPTS();
	if (*retries > 100)
		pg_usleep(100);
}

/* Start reading src: wait until its changecount is even, and return it */
static pg_always_inline uint32
pwet_ledger_read_begin(PwetLedger *src, int *retries)
{
	for (;;)
	{
		uint32		cc = pg_atomic_read_u32(&src->changecount);

		if ((cc & 1) == 0)
		{
			pg_read_barrier();
			return cc;
		}
		pwet_ledger_read_retry(src, retries);
	}
}

/* Finish reading src, started at cc: true if what was read can be kept */
static pg_always_inline bool
pwet_ledger_read_end(PwetLedger *src, uint32 cc, int *retries)
{
#ifdef USE_ASSERT_CHECKING
	if (pwet_test_ledger_copy_hook != NULL)
		pwet_test_ledger_copy_hook(src);
#endif
	pg_read_barrier();
	if (pg_atomic_read_u32(&src->changecount) == cc)
		return true;
	pwet_ledger_read_retry(src, retries);
	return false;
}

/* Dictionary cells read in one bracket, scanned in place */
#define PWET_LEDGER_READ_CELLS 1024

/*
 * Read one ledger (src) for the totals views, without a lock.
 *
 * head gets the header and, if events, the flat pairs: sizeof(PwetLedger)
 * plus pwet_nflat pairs, read in one bracket.  If events, cells (room for
 * max_tranches) gets the dictionary cells in use, and their number is
 * returned; otherwise the dictionary is not read and 0 is returned.  -1
 * means that the ledger is not laid out as this process would lay it out;
 * the caller raises the error.
 *
 * The dictionary is read PWET_LEDGER_READ_CELLS cells at a time, each part in
 * a bracket of its own, so a writer's batch makes the reader read again only
 * the part it overlapped.  A part is scanned in place and only the cells in
 * use are copied.  Cells are never cleared or moved, so the cells found in
 * earlier parts are still in use; once as many cells have been found as
 * num_used read in the bracket of the latest part, the cells not scanned yet
 * were all empty then, and the scan stops.  A ledger with no cell in use is
 * not scanned.  Each pair is thus read as it was at one moment of the read,
 * which is all the sums need: each counter only grows, and the totals are
 * not a snapshot across ledgers either.
 */
static pg_always_inline int
pwet_ledger_read(PwetLedger *src, PwetLedger *head, PwetLedgerCell *cells,
				 bool events)
{
	PwetLedgerCell *src_cells = pwet_ledger_cells(src);
	Size		len = sizeof(PwetLedger);
	int			retries = 0;
	int			ncells = 0;
	uint32		num_used;
	uint32		cc;

	if (events)
		len += (Size) pwet_nflat * sizeof(PwetTotal);
	do
	{
		cc = pwet_ledger_read_begin(src, &retries);
		memcpy(head, src, len);
	} while (!pwet_ledger_read_end(src, cc, &retries));

	/* set at allocation and never changed; at most max_tranches cells used */
	if (head->nflat != pwet_nflat ||
		head->hash_size != pwet_ledger_hash_size ||
		head->num_used > (uint32) pwet_max_tranches)
		return -1;
	if (!events)
		return 0;

	num_used = head->num_used;
	for (int start = 0;
		 start < pwet_ledger_hash_size && (uint32) ncells < num_used;
		 start += PWET_LEDGER_READ_CELLS)
	{
		int			end = Min(start + PWET_LEDGER_READ_CELLS,
							  pwet_ledger_hash_size);
		int			n;

		do
		{
			cc = pwet_ledger_read_begin(src, &retries);
			n = ncells;
			num_used = src->num_used;
			for (int j = start; j < end; j++)
			{
				if (src_cells[j].tranche_plus1 == 0)
					continue;
				if (n < pwet_max_tranches)
					cells[n] = src_cells[j];
				n++;
			}
		} while (!pwet_ledger_read_end(src, cc, &retries));

		/* the cells found so far are in use, so num_used counts them */
		if (num_used > (uint32) pwet_max_tranches || (uint32) n > num_used)
			return -1;
		ncells = n;
	}

	return ncells;
}

/*
 * Sums over all ledgers.  Each ledger counter is at most PG_INT64_MAX, so a
 * sum over all ledgers can exceed a bigint, while the sum minus the baseline
 * of the last reset still fits.  Sums are therefore kept as 64 low bits and
 * a carry count, and only the difference with the baseline has to fit a
 * bigint.
 */
typedef struct PwetWide
{
	uint64		lo;
	uint64		hi;
} PwetWide;

typedef struct PwetWidePair
{
	PwetWide	calls;
	PwetWide	total_ns;
} PwetWidePair;

/* The sum of one LWLock tranche over all ledgers; tranche_id is the key */
typedef struct PwetTrancheTotal
{
	uint16		tranche_id;
	PwetWidePair total;
} PwetTrancheTotal;

/* A tranche of the result: the sum minus the baseline */
typedef struct PwetTrancheResult
{
	uint16		tranche_id;
	PwetTotal	total;
} PwetTrancheResult;

/* The sums of a ledger header: the reserved pairs and the transactions */
typedef struct PwetTotalsHead
{
	PwetWidePair lwlock_overflow;
	PwetWidePair flat_overflow;
	PwetWidePair dropped;
	PwetWide	xact[3];		/* by PWET_XACT_* */
} PwetTotalsHead;

/*
 * The baseline a reset publishes, in the stats DSA area: the sums of the
 * scan that the reset made.  The header is followed by nflat flat pairs, by
 * dense index, and by ntranches PwetTrancheTotal in id order.  It is
 * written once, before it is published, and freed when the next reset
 * replaces it; readers copy it under pwet_lock.
 */
typedef struct PwetBaseline
{
	int32		nflat;
	int32		ntranches;
	PwetTotalsHead head;
} PwetBaseline;

#define PWET_BASELINE_FLAT(b) \
	((PwetWidePair *) ((char *) (b) + sizeof(PwetBaseline)))
#define PWET_BASELINE_TRANCHES(b) \
	((PwetTrancheTotal *) ((char *) PWET_BASELINE_FLAT(b) + \
						   (Size) (b)->nflat * sizeof(PwetWidePair)))

static pg_always_inline Size
pwet_baseline_size(int nflat, int ntranches)
{
	return sizeof(PwetBaseline) + (Size) nflat * sizeof(PwetWidePair) +
		(Size) ntranches * sizeof(PwetTrancheTotal);
}

/*
 * The shared state of the totals, in the named DSM segment
 * PWET_TOTALS_CTL_NAME, created and initialized (pwet_totals_ctl_init(), at
 * the end of this file) by the first process that needs it.  The DSM
 * registry is created anew at every shared memory initialization, so a new
 * incarnation follows every server start and every crash restart; the
 * incarnation never changes otherwise.  The other fields are protected by
 * pwet_lock: a reset changes them in exclusive mode; a reader reads them
 * together with the ledger pointers, and copies the baseline, in shared
 * mode.
 */
#define PWET_TOTALS_CTL_NAME "pg_wait_event_tracing_totals"

typedef struct PwetTotalsCtl
{
	uint64		incarnation;	/* random, written once */
	uint64		reset_generation;	/* resets so far */
	TimestampTz reset_scan_start;	/* wall clock around the scan of the */
	TimestampTz reset_scan_end; /* last reset; 0 before the first reset */
	dsa_pointer baseline;		/* PwetBaseline, or invalid: all zero */
#ifdef USE_ASSERT_CHECKING
	/* Test only: suspend one reader between its scan and its check */
	pg_atomic_uint32 test_arm;
	pg_atomic_uint32 test_waiting;
	pg_atomic_uint32 test_release;
	pg_atomic_uint32 test_retries;
	/* Test only: baselines allocated and not freed */
	pg_atomic_uint32 test_baselines;
#endif
} PwetTotalsCtl;

static void pwet_totals_ctl_init(void *ptr, void *arg);

/*
 * The shared state of the totals, created on first use.  May throw.  Every
 * call looks the segment up in the DSM registry: a dshash lookup under an
 * exclusive partition lock, then dsm_find_mapping(); the first use of the
 * registry in the server also creates the registry's own table.  That is
 * the price of not caching the address in a new static variable, which
 * would move the module's hot data.
 */
static pg_always_inline PwetTotalsCtl *
pwet_totals_ctl(void)
{
	bool		found;

	return (PwetTotalsCtl *) GetNamedDSMSegment(PWET_TOTALS_CTL_NAME,
												sizeof(PwetTotalsCtl),
												pwet_totals_ctl_init,
												&found, NULL);
}

/*
 * A monotonic clock that every process of the server reads alike, in
 * nanoseconds, to order the scans of two snapshots and measure the time
 * between them.  instr_time is not used: its source can be changed per
 * session (timing_clock_source).  The wall clock is informational only.
 */
static pg_always_inline int64
pwet_mono_ns(void)
{
#ifndef WIN32
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (int64) ts.tv_sec * NS_PER_S + (int64) ts.tv_nsec;
#else
	LARGE_INTEGER qpc;
	LARGE_INTEGER freq;

	QueryPerformanceCounter(&qpc);
	QueryPerformanceFrequency(&freq);
	return (qpc.QuadPart / freq.QuadPart) * NS_PER_S +
		((qpc.QuadPart % freq.QuadPart) * NS_PER_S) / freq.QuadPart;
#endif
}

/*
 * The sum of all ledgers minus the baseline (pwet_totals_scan()).  Sparse:
 * the flat events have one pair each (their number comes from the running
 * binary), and of the LWLock tranches only those that some ledger holds are
 * there, in id order; both only for the readers that need the events, not
 * for the info view.
 */
typedef struct PwetTotalsScan
{
	/* what was read */
	int			ledgers;		/* ProcNumbers that have a ledger */
	int			invalid_ledgers;	/* of those, the invalid ones */
	PwetWidePair *flat;			/* pwet_nflat sums, by dense index */
	PwetTrancheTotal *tranches; /* in id order */
	int			ntranches;
	PwetTotalsHead head;
	uint64		generation;		/* of the baseline subtracted */
	TimestampTz reset_scan_start;
	TimestampTz reset_scan_end;
	TimestampTz scan_start;		/* wall clock around the scan */
	TimestampTz scan_end;
	int64		mono_start;		/* pwet_mono_ns() around the scan */
	int64		mono_end;

	/* the result: the sums minus the baseline */
	PwetTotal  *flat_result;	/* pwet_nflat pairs */
	PwetTrancheResult *tranche_result;	/* the tranches with calls */
	int			ntranche_result;
	PwetTotal	lwlock_overflow;
	PwetTotal	flat_overflow;
	PwetTotal	dropped;
	uint64		xact[3];
	bool		lwlock_overflow_ok;
	bool		flat_overflow_ok;
	bool		dropped_ok;
	bool		xact_ok[3];
	bool		negative;		/* a sum below the baseline: a bug */
	bool		refused;		/* an event or reserved pair is not a bigint */
	int64		refused_key;	/* the event key of the first such pair */
} PwetTotalsScan;

static pg_always_inline void
pwet_wide_add(PwetWide *a, uint64 v)
{
	a->lo += v;
	if (a->lo < v)
		a->hi++;
}

static pg_always_inline void
pwet_wide_pair_add(PwetWidePair *a, const PwetTotal *b)
{
	pwet_wide_add(&a->calls, b->calls);
	pwet_wide_add(&a->total_ns, b->total_ns);
}

/*
 * *out = a - b if that is a bigint; false otherwise, and *negative set if it
 * is below zero.
 */
static pg_always_inline bool
pwet_wide_sub(const PwetWide *a, const PwetWide *b, uint64 *out,
			  bool *negative)
{
	uint64		borrow = a->lo < b->lo ? 1 : 0;

	if (a->hi < b->hi || a->hi - b->hi < borrow)
	{
		*negative = true;
		return false;
	}
	if (a->hi - b->hi - borrow != 0 || a->lo - b->lo > (uint64) PG_INT64_MAX)
		return false;
	*out = a->lo - b->lo;
	return true;
}

/* *out = a - b for a pair; false if either is not a bigint */
static pg_always_inline bool
pwet_pair_result(PwetTotalsScan *scan, const PwetWidePair *a,
				 const PwetWidePair *b, PwetTotal *out)
{
	bool		calls_ok;
	bool		ns_ok;

	out->calls = 0;
	out->total_ns = 0;
	calls_ok = pwet_wide_sub(&a->calls, &b->calls, &out->calls,
							 &scan->negative);
	ns_ok = pwet_wide_sub(&a->total_ns, &b->total_ns, &out->total_ns,
						  &scan->negative);
	return calls_ok && ns_ok;
}

/* A pair of the result is not a bigint; remember the first key */
static pg_always_inline void
pwet_totals_refuse(PwetTotalsScan *scan, int64 key)
{
	if (!scan->refused)
	{
		scan->refused = true;
		scan->refused_key = key;
	}
}

/* The wait_event_info of a dense index (the inverse of pwet_event_index()) */
static pg_always_inline uint32
pwet_flat_info(int idx)
{
	for (int i = 0; i < (int) PWET_NUM_DENSE_CLASSES; i++)
	{
		uint32		class_id = pwet_dense_classes[i].class_id;
		int			base = pwet_class_base[class_id >> 24];

		if (idx >= base && idx < base + pwet_class_n[class_id >> 24])
			return class_id | (uint32) (idx - base);
	}
	Assert(false);
	return 0;
}

/*
 * Sort n tranche totals by id: a counting sort on each of the two bytes of
 * the id, so the cost is linear in the number of tranches seen whatever
 * their ids are.
 */
static pg_always_inline void
pwet_sort_tranche_totals(PwetTrancheTotal *totals, int n)
{
	PwetTrancheTotal *src = totals;
	PwetTrancheTotal *dst = palloc_array(PwetTrancheTotal, Max(n, 1));

	for (int shift = 0; shift < 16; shift += 8)
	{
		int			start[257] = {0};
		PwetTrancheTotal *tmp;

		for (int i = 0; i < n; i++)
			start[((src[i].tranche_id >> shift) & 0xFF) + 1]++;
		for (int b = 0; b < 256; b++)
			start[b + 1] += start[b];
		for (int i = 0; i < n; i++)
			dst[start[(src[i].tranche_id >> shift) & 0xFF]++] = src[i];
		tmp = src;
		src = dst;
		dst = tmp;
	}

	/* two passes: the sorted result is back in totals */
	Assert(src == totals);
	pfree(dst);
}

#ifdef USE_ASSERT_CHECKING
/*
 * Test only: if armed, the next reader that gets here waits, holding no
 * lock and interruptibly, until it is released, so that a test can publish
 * a reset while a scan is in flight.  Not inlined: it uses PG_TRY().
 */
static void
pwet_test_totals_pause(PwetTotalsCtl *ctl)
{
	uint32		expected = 1;

	if (!pg_atomic_compare_exchange_u32(&ctl->test_arm, &expected, 0))
		return;
	pg_atomic_write_u32(&ctl->test_waiting, 1);
	PG_TRY();
	{
		while (pg_atomic_read_u32(&ctl->test_release) == 0)
		{
			CHECK_FOR_INTERRUPTS();
			pg_usleep(1000);
		}
	}
	PG_FINALLY();
	{
		pg_atomic_write_u32(&ctl->test_waiting, 0);
	}
	PG_END_TRY();
}
#endif

/*
 * Read every ledger into the sums of *scan, in the caller's memory context:
 * with events the flat events and the tranches too, without (the info view)
 * only the header of each ledger.  Called only if a ledger exists: it
 * attaches the stats DSA area.
 */
static pg_always_inline void
pwet_totals_read_ledgers(PwetTotalsScan *scan, dsa_pointer *ptrs, int nptrs,
						 bool events)
{
	PwetLedger *head;
	PwetLedgerCell *cells = NULL;
	HASHCTL		ctl;
	HTAB	   *htab = NULL;
	HASH_SEQ_STATUS hstat;
	PwetTrancheTotal *t;
	int			i;

	if (!pwet_ensure_stats_dsa())
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("could not attach to the wait event statistics memory")));

	if (events)
	{
		ctl.keysize = sizeof(uint16);
		ctl.entrysize = sizeof(PwetTrancheTotal);
		ctl.hcxt = CurrentMemoryContext;
		htab = hash_create("pg_wait_event_tracing tranche totals", 64, &ctl,
						   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
		head = palloc(sizeof(PwetLedger) +
					  (Size) pwet_nflat * sizeof(PwetTotal));
		cells = palloc_array(PwetLedgerCell, pwet_max_tranches);
	}
	else
		head = palloc(sizeof(PwetLedger));

	for (i = 0; i < nptrs; i++)
	{
		int			ncells;
		int			j;

		CHECK_FOR_INTERRUPTS();
		ncells = pwet_ledger_read(dsa_get_address(pwet_stats_dsa, ptrs[i]),
								  head, cells, events);
		if (ncells < 0)
			elog(ERROR, "a lifetime wait event ledger has an unexpected layout");

		scan->ledgers++;
		if (head->invalid)
			scan->invalid_ledgers++;

		if (events)
		{
			PwetTotal  *flat = pwet_ledger_flat(head);

			for (j = 0; j < pwet_nflat; j++)
			{
				if (flat[j].calls != 0)
					pwet_wide_pair_add(&scan->flat[j], &flat[j]);
			}

			for (j = 0; j < ncells; j++)
			{
				uint16		id;
				bool		found;

				if (cells[j].total.calls == 0)
					continue;
				/* a cell in use holds tranche_plus1 from 1 to 65536 */
				if (cells[j].tranche_plus1 - 1 > (uint32) PG_UINT16_MAX)
					elog(ERROR, "a lifetime wait event ledger has an unexpected tranche id %u",
						 cells[j].tranche_plus1 - 1);
				id = (uint16) (cells[j].tranche_plus1 - 1);
				t = hash_search(htab, &id, HASH_ENTER, &found);
				if (!found)
					memset(&t->total, 0, sizeof(t->total));
				pwet_wide_pair_add(&t->total, &cells[j].total);
			}
		}

		pwet_wide_pair_add(&scan->head.lwlock_overflow, &head->lwlock_overflow);
		pwet_wide_pair_add(&scan->head.flat_overflow, &head->flat_overflow);
		pwet_wide_pair_add(&scan->head.dropped, &head->dropped);
		pwet_wide_add(&scan->head.xact[PWET_XACT_COMMIT], head->xact_commit);
		pwet_wide_add(&scan->head.xact[PWET_XACT_ABORT], head->xact_abort);
		pwet_wide_add(&scan->head.xact[PWET_XACT_PREPARE], head->xact_prepare);
	}
	pfree(head);
	if (!events)
		return;
	pfree(cells);

	/* the tranches seen, in id order */
	scan->ntranches = (int) hash_get_num_entries(htab);
	scan->tranches = palloc_array(PwetTrancheTotal, Max(scan->ntranches, 1));
	i = 0;
	hash_seq_init(&hstat, htab);
	while ((t = hash_seq_search(&hstat)) != NULL)
		scan->tranches[i++] = *t;
	Assert(i == scan->ntranches);
	hash_destroy(htab);
	pwet_sort_tranche_totals(scan->tranches, scan->ntranches);
}

/*
 * Subtract the baseline (NULL: none, all zero) from the sums of *scan into
 * its result fields; with events also the flat pairs and the tranches.
 */
static pg_always_inline void
pwet_totals_subtract(PwetTotalsScan *scan, const PwetBaseline *base,
					 bool events)
{
	PwetTotalsHead zero_head;
	const PwetTotalsHead *bh;

	memset(&zero_head, 0, sizeof(zero_head));
	bh = base != NULL ? &base->head : &zero_head;

	scan->lwlock_overflow_ok =
		pwet_pair_result(scan, &scan->head.lwlock_overflow,
						 &bh->lwlock_overflow, &scan->lwlock_overflow);
	scan->flat_overflow_ok =
		pwet_pair_result(scan, &scan->head.flat_overflow,
						 &bh->flat_overflow, &scan->flat_overflow);
	scan->dropped_ok =
		pwet_pair_result(scan, &scan->head.dropped, &bh->dropped,
						 &scan->dropped);
	for (int j = 0; j < 3; j++)
		scan->xact_ok[j] = pwet_wide_sub(&scan->head.xact[j], &bh->xact[j],
										 &scan->xact[j], &scan->negative);

	if (!events)
		return;

	{
		PwetWidePair zero;
		const PwetWidePair *bflat = base != NULL ? PWET_BASELINE_FLAT(base) : NULL;
		const PwetTrancheTotal *btr = base != NULL ? PWET_BASELINE_TRANCHES(base) : NULL;
		int			nbtr = base != NULL ? base->ntranches : 0;
		int			b = 0;

		memset(&zero, 0, sizeof(zero));
		scan->flat_result = palloc0_array(PwetTotal, Max(pwet_nflat, 1));
		for (int j = 0; j < pwet_nflat; j++)
		{
			if (!pwet_pair_result(scan, &scan->flat[j],
								  bflat != NULL ? &bflat[j] : &zero,
								  &scan->flat_result[j]))
				pwet_totals_refuse(scan, (int64) pwet_flat_info(j));
		}

		/* both in id order; a baseline tranche missing from the sums is lost */
		scan->tranche_result = palloc_array(PwetTrancheResult,
											Max(scan->ntranches, 1));
		scan->ntranche_result = 0;
		for (int j = 0; j < scan->ntranches; j++)
		{
			const PwetTrancheTotal *t = &scan->tranches[j];
			const PwetWidePair *bp = &zero;
			PwetTrancheResult *r = &scan->tranche_result[scan->ntranche_result];

			while (b < nbtr && btr[b].tranche_id < t->tranche_id)
			{
				scan->negative = true;
				b++;
			}
			if (b < nbtr && btr[b].tranche_id == t->tranche_id)
				bp = &btr[b++].total;
			r->tranche_id = t->tranche_id;
			if (!pwet_pair_result(scan, &t->total, bp, &r->total))
				pwet_totals_refuse(scan, (int64) (PG_WAIT_LWLOCK | t->tranche_id));
			if (r->total.calls != 0)
				scan->ntranche_result++;
		}
		if (b < nbtr)
			scan->negative = true;
	}

	if (!scan->lwlock_overflow_ok)
		pwet_totals_refuse(scan, PWET_KEY_LWLOCK_OVERFLOW);
	if (!scan->flat_overflow_ok)
		pwet_totals_refuse(scan, PWET_KEY_FLAT_OVERFLOW);
	if (!scan->dropped_ok)
		pwet_totals_refuse(scan, PWET_KEY_DROPPED);
}

/*
 * Read the totals into *scan, in the caller's memory context: the sums of
 * every ledger (pwet_totals_read_ledgers()) and, if subtract, the result:
 * the sums minus the baseline of the last reset.  ctl is the shared state
 * of the totals (pwet_totals_ctl()).  The calling session first accounts
 * what it has buffered and its pending transaction ends, so it sees its own
 * waits.
 *
 * The ledger pointers, the reset generation and the baseline pointer are
 * read together under pwet_lock in shared mode, so every ledger that the
 * baseline covers is among the ledgers read (a ledger is never freed).
 * The ledgers are then read without the lock, which is the long part, and
 * the baseline is copied under the lock again if the generation did not
 * move; if a reset published a new baseline meanwhile, the whole read
 * starts over.  The scan takes as long as it takes; a reset waits for no
 * reader and no reader waits for a reset, but a stream of resets that keep
 * publishing during a reader's scans delays that reader for as long as it
 * lasts (resets are for superusers only).  Every ledger counter only grows,
 * and the baseline was published before the scan started, so a result below
 * zero is a bug (scan->negative).
 *
 * Cost.  Finding the ledgers walks the control table once under the shared
 * lock, PWET_NUM_SLOTS pointer loads.  Each ledger is then read without a
 * lock (pwet_ledger_read()).  Without events that is its header, 96 bytes.
 * With events it is the header and the pwet_nflat flat pairs, which are
 * summed, and the dictionary up to the last cell in use: hash_size cell
 * tests at most, in place, a copy and a hash probe per cell in use; then
 * the distinct tranches seen are sorted.  The baseline is copied once, under
 * pwet_lock in shared mode: its header without events, its pwet_nflat flat
 * pairs and its tranches with events.  A tranche takes 40 bytes on 64-bit
 * platforms, and the baseline holds every tranche id that some ledger held
 * at the reset, so the copy can reach about 2.6 MB with max_tranches at its
 * maximum (65534); an exclusive acquirer of pwet_lock (a ledger or payload
 * attach) waits for it.  Nothing depends on the range of tranche ids.
 *
 * An invalid ledger is counted, and its values are still summed so that the
 * info view can show them.  Without any ledger the stats DSA area is not
 * attached, so a reader does not create it.
 */
static pg_always_inline void
pwet_totals_scan(PwetTotalsScan *scan, bool events, PwetTotalsCtl *ctl,
				 bool subtract)
{
	dsa_pointer *ptrs;
	PwetBaseline *base = NULL;

	pwet_sync_self();
	pwet_ledger_flush_xacts();

	ptrs = palloc_array(dsa_pointer, PWET_NUM_SLOTS);
	for (;;)
	{
		dsa_pointer base_ptr = InvalidDsaPointer;
		int			nptrs = 0;
		bool		same;

		memset(scan, 0, sizeof(*scan));
		if (events)
			scan->flat = palloc0_array(PwetWidePair, Max(pwet_nflat, 1));

		LWLockAcquire(pwet_lock, LW_SHARED);
		for (int i = 0; i < PWET_NUM_SLOTS; i++)
		{
			if (DsaPointerIsValid(pwet_ctl[i].ledger_ptr))
				ptrs[nptrs++] = pwet_ctl[i].ledger_ptr;
		}
		scan->generation = ctl->reset_generation;
		scan->reset_scan_start = ctl->reset_scan_start;
		scan->reset_scan_end = ctl->reset_scan_end;
		base_ptr = ctl->baseline;
		LWLockRelease(pwet_lock);

		scan->scan_start = GetCurrentTimestamp();
		scan->mono_start = pwet_mono_ns();
		if (nptrs > 0)
			pwet_totals_read_ledgers(scan, ptrs, nptrs, events);
		scan->mono_end = pwet_mono_ns();
		scan->scan_end = GetCurrentTimestamp();
#ifdef USE_ASSERT_CHECKING
		pwet_test_totals_pause(ctl);
#endif

		/* a baseline exists only once a ledger does, and ledgers stay */
		Assert(!DsaPointerIsValid(base_ptr) || nptrs > 0);
		if (!subtract || !DsaPointerIsValid(base_ptr))
			break;

		/* copy the baseline if it is still the one of this generation */
		LWLockAcquire(pwet_lock, LW_SHARED);
		same = ctl->reset_generation == scan->generation;
		if (same)
		{
			PwetBaseline *src = dsa_get_address(pwet_stats_dsa, base_ptr);
			Size		len = events ?
				pwet_baseline_size(src->nflat, src->ntranches) :
				sizeof(PwetBaseline);

			base = palloc(len);
			memcpy(base, src, len);
		}
		LWLockRelease(pwet_lock);
		if (same)
			break;

#ifdef USE_ASSERT_CHECKING
		pg_atomic_fetch_add_u32(&ctl->test_retries, 1);
#endif
		if (events)
		{
			pfree(scan->flat);
			if (scan->tranches != NULL)
				pfree(scan->tranches);
		}
		CHECK_FOR_INTERRUPTS();
	}
	pfree(ptrs);

	if (base != NULL && events && base->nflat != pwet_nflat)
		elog(ERROR, "the wait event totals baseline has an unexpected layout");
	if (subtract)
		pwet_totals_subtract(scan, base, events);
}

/*
 * Names of the registered custom (Extension and InjectionPoint) wait events.
 *
 * Names are resolved only for keys known to resolve, or as far as possible.
 * The built-in classes never raise an error in the resolvers.  An LWLock
 * tranche id resolves if every wait reported with it came from a lock:
 * LWLockInitialize() accepts only a registered tranche, and registrations
 * are never removed.  A module that reports PG_WAIT_LWLOCK | id itself, with
 * an id it never registered, makes the core resolver raise an error, and as
 * ledgers are never cleared the totals view, pg_wait_event_snapshot() and
 * so pg_wait_event_report() then fail until the server restarts; avoiding
 * that needs a resolver in core that does not raise.  A
 * custom event id is resolved only through the table of the names currently
 * registered: the resolver that takes an id raises an error for an unknown
 * one, so an id missing from that table gets a placeholder name.
 */
struct PwetCustomName
{
	uint32		info;
	const char *name;
};

static pg_always_inline int
pwet_collect_custom_names(PwetCustomName **map)
{
	static const uint32 classes[] = {PG_WAIT_EXTENSION, PG_WAIT_INJECTIONPOINT};
	PwetCustomName *result = NULL;
	int			n = 0;

	for (int c = 0; c < (int) lengthof(classes); c++)
	{
		int			count;
		char	  **names = GetWaitEventCustomNames(classes[c], &count);

		if (count == 0)
			continue;
		result = result == NULL ?
			palloc_array(PwetCustomName, n + count) :
			repalloc_array(result, PwetCustomName, n + count);
		for (int k = 0; k < count; k++)
		{
			/* the name exists, so this finds it and never allocates an id */
			result[n].info = classes[c] == PG_WAIT_EXTENSION ?
				WaitEventExtensionNew(names[k]) :
				WaitEventInjectionPointNew(names[k]);
			result[n].name = names[k];
			n++;
		}
	}

	*map = result;
	return n;
}

/*
 * The name of a wait event with captured waits; never NULL.  An unknown id
 * gets the placeholder unknown_<id>.
 */
static pg_always_inline const char *
pwet_event_name(uint32 info, PwetNames *names)
{
	uint32		class_id = info & PWET_WAIT_EVENT_CLASS_MASK;
	const char *name = NULL;

	/*
	 * The unnamed built-in Extension event is not in the table of custom
	 * names; core names it "Extension".
	 */
	if (info == PG_WAIT_EXTENSION)
		return "Extension";
	if (class_id == PG_WAIT_EXTENSION || class_id == PG_WAIT_INJECTIONPOINT)
	{
		if (names->ncustom < 0)
			names->ncustom = pwet_collect_custom_names(&names->custom);
		for (int k = 0; k < names->ncustom; k++)
		{
			if (names->custom[k].info == info)
			{
				name = names->custom[k].name;
				break;
			}
		}
	}
	else
		name = pgstat_get_wait_event(info);

	if (name == NULL)
		name = psprintf("unknown_%u", info & PWET_WAIT_EVENT_ID_MASK);
	return name;
}

static pg_always_inline void
pwet_totals_put_row(ReturnSetInfo *rsinfo, const char *type, const char *name,
					int64 key, const PwetTotal *t)
{
	Datum		values[6];
	bool		nulls[6] = {0};

	values[0] = CStringGetTextDatum(type);
	values[1] = CStringGetTextDatum(name);
	values[2] = Int64GetDatum(key);
	values[3] = Int64GetDatum((int64) t->calls);
	values[4] = Float8GetDatum((double) t->total_ns / 1000000.0);
	if (t->calls > 0)
		values[5] = Float8GetDatum((double) t->total_ns / (double) t->calls /
								   1000.0);
	else
		nulls[5] = true;
	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
}

/*
 * The errors that the totals view, the snapshot and the reset share: an
 * invalid ledger, and a sum below the baseline.
 */
static pg_always_inline void
pwet_totals_check(const PwetTotalsScan *scan)
{
	if (scan->invalid_ledgers > 0)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("wait event totals are invalid: %d lifetime ledger(s) exceeded the bigint range",
						scan->invalid_ledgers),
				 errhint("See pg_stat_wait_event_totals_info; the totals are valid again only after a server restart.")));
	if (scan->negative)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("wait event totals went below the reset baseline"),
				 errdetail("This is a bug: lifetime ledgers never decrease.")));
}

/* The totals view's error for a pair that is not a bigint */
static pg_always_inline void
pwet_totals_check_refused(const PwetTotalsScan *scan)
{
	if (scan->refused)
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("wait event totals exceed the bigint range"),
				 errdetail("The first sum found out of range is that of event key %lld.",
						   (long long) scan->refused_key)));
}

PG_FUNCTION_INFO_V1(pg_stat_get_wait_event_totals);

/*
 * pg_stat_get_wait_event_totals(OUT wait_event_type text, OUT wait_event text,
 *		OUT event_key bigint, OUT calls bigint, OUT total_time_ms float8,
 *		OUT avg_time_us float8)
 *
 * One row per wait event with at least one captured wait since the last
 * reset (or the server start), summed over every process that ever
 * captured, then the three rows with reserved keys, which are always there:
 * -1 the LWLock tranches that did not fit a ledger's dictionary, -2 the
 * events outside the flat table, -3 the waits core dropped because a
 * process's buffer was full (count and time, no event).  Raises an error if
 * a ledger is invalid or a value does not fit a bigint; the info view still
 * shows the diagnostics then.
 */
Datum
pg_stat_get_wait_event_totals(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	PwetTotalsScan scan;
	PwetNames	names = {NULL, -1};
	PwetTotal  *t;
	uint32		info;

	InitMaterializedSRF(fcinfo, 0);

	pwet_totals_scan(&scan, true, pwet_totals_ctl(), true);
	pwet_totals_check(&scan);
	pwet_totals_check_refused(&scan);

	/* flat events by dense index, which follows the code; then tranches */
	for (int c = 0; c < (int) PWET_NUM_DENSE_CLASSES; c++)
	{
		uint32		class_id = pwet_dense_classes[c].class_id;
		int			base = pwet_class_base[class_id >> 24];

		for (int j = 0; j < pwet_class_n[class_id >> 24]; j++)
		{
			t = &scan.flat_result[base + j];
			info = class_id | (uint32) j;
			if (t->calls == 0)
				continue;
			pwet_totals_put_row(rsinfo, pgstat_get_wait_event_type(info),
								pwet_event_name(info, &names), (int64) info,
								t);
		}
	}

	for (int i = 0; i < scan.ntranche_result; i++)
	{
		info = PG_WAIT_LWLOCK | scan.tranche_result[i].tranche_id;
		pwet_totals_put_row(rsinfo, "LWLock", pwet_event_name(info, &names),
							(int64) info, &scan.tranche_result[i].total);
	}

	pwet_totals_put_row(rsinfo, "LWLock", "(overflow)",
						PWET_KEY_LWLOCK_OVERFLOW, &scan.lwlock_overflow);
	pwet_totals_put_row(rsinfo, "(overflow)", "(overflow)",
						PWET_KEY_FLAT_OVERFLOW, &scan.flat_overflow);
	pwet_totals_put_row(rsinfo, "(dropped)", "(dropped)",
						PWET_KEY_DROPPED, &scan.dropped);

	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(pg_stat_get_wait_event_totals_info);

/*
 * pg_stat_get_wait_event_totals_info(OUT incarnation text, ...)
 *
 * One row of bookkeeping: the incarnation (random, new at every shared
 * memory initialization, so a change means that the totals restarted from
 * zero), the pairs of the reserved rows, the number of invalid ledgers, the
 * number of ProcNumbers (ledger_slots), the processes that capture now
 * (advisory: read without a lock, own process included), the reset
 * generation and the wall-clock times of the last reset's scan, the
 * transactions that ended while capturing, and how many ProcNumbers have a
 * ledger.  It never raises an error for invalid accounting, so the
 * diagnostics stay readable; a column whose value does not fit a bigint, or
 * came out below the baseline, is NULL.
 */
Datum
pg_stat_get_wait_event_totals_info(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	PwetTotalsCtl *ctl;
	PwetTotalsScan scan;
	Datum		values[17];
	bool		nulls[17] = {0};
	int			capturing = 0;
	int			i;

	InitMaterializedSRF(fcinfo, 0);

	ctl = pwet_totals_ctl();
	pwet_totals_scan(&scan, false, ctl, true);

	for (i = 0; i < PWET_NUM_SLOTS; i++)
	{
		PwetSlot   *slot = &pwet_ctl[i];
		PgBackendStatus *beentry;

		if (i == MyProcNumber)
		{
			if (pwet_my_stats != NULL)
				capturing++;
			continue;
		}
		if (!DsaPointerIsValid(slot->stats_ptr))
			continue;
		beentry = pgstat_get_beentry_by_proc_number(i);
		if (beentry != NULL && beentry->st_procpid != 0 &&
			pwet_identity_matches(slot, beentry))
			capturing++;
	}

	values[0] = CStringGetTextDatum(psprintf("%016" PRIx64, ctl->incarnation));
	if (!scan.lwlock_overflow_ok || scan.negative)
		nulls[1] = nulls[2] = true;
	else
	{
		values[1] = Int64GetDatum((int64) scan.lwlock_overflow.calls);
		values[2] = Float8GetDatum((double) scan.lwlock_overflow.total_ns /
								   1000000.0);
	}
	if (!scan.flat_overflow_ok || scan.negative)
		nulls[3] = nulls[4] = true;
	else
	{
		values[3] = Int64GetDatum((int64) scan.flat_overflow.calls);
		values[4] = Float8GetDatum((double) scan.flat_overflow.total_ns /
								   1000000.0);
	}
	values[5] = Int32GetDatum(scan.invalid_ledgers);
	values[6] = Int32GetDatum(PWET_NUM_SLOTS);
	values[7] = Int32GetDatum(capturing);
	values[8] = Int64GetDatum((int64) scan.generation);
	if (scan.reset_scan_end == 0)
		nulls[9] = nulls[10] = true;
	else
	{
		values[9] = TimestampTzGetDatum(scan.reset_scan_end);
		values[10] = TimestampTzGetDatum(scan.reset_scan_start);
	}
	for (i = 0; i < 3; i++)
	{
		if (!scan.xact_ok[i] || scan.negative)
			nulls[11 + i] = true;
		else
			values[11 + i] = Int64GetDatum((int64) scan.xact[i]);
	}
	if (!scan.dropped_ok || scan.negative)
		nulls[14] = nulls[15] = true;
	else
	{
		values[14] = Int64GetDatum((int64) scan.dropped.calls);
		values[15] = Float8GetDatum((double) scan.dropped.total_ns / 1000000.0);
	}
	values[16] = Int32GetDatum(scan.ledgers);
	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);

	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(pg_stat_reset_wait_event_totals);

/*
 * pg_stat_reset_wait_event_totals()
 *
 * Superuser only.  The ledgers are never modified.  A reset reads every
 * ledger without a lock, like a reader, and publishes the sums as the new
 * baseline, together with the wall-clock times of its scan, and advances
 * the reset generation, under pwet_lock in exclusive mode, if no other
 * reset published meanwhile (otherwise it reads again).  It is therefore a
 * scan-based cut, not an instantaneous global one: a wait that a process
 * had not delivered to its ledger when the scan read that ledger is counted
 * after the reset.  The previous baseline is freed.  A reset with no ledger
 * publishes no baseline and creates no DSA area.  Refuses to run while a
 * ledger is invalid.
 */
Datum
pg_stat_reset_wait_event_totals(PG_FUNCTION_ARGS)
{
	PwetTotalsCtl *ctl;

	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("permission denied to reset wait event totals"),
				 errdetail("Only roles with the %s attribute may reset wait event totals.",
						   "SUPERUSER")));

	ctl = pwet_totals_ctl();
	for (;;)
	{
		PwetTotalsScan scan;
		dsa_pointer new_ptr = InvalidDsaPointer;
		dsa_pointer old_ptr = InvalidDsaPointer;
		bool		published = false;

		pwet_totals_scan(&scan, true, ctl, false);
		pwet_totals_check(&scan);

		if (scan.ledgers > 0)
		{
			PwetBaseline *b;

			new_ptr = dsa_allocate(pwet_stats_dsa,
								   pwet_baseline_size(pwet_nflat,
													  scan.ntranches));
#ifdef USE_ASSERT_CHECKING
			pg_atomic_fetch_add_u32(&ctl->test_baselines, 1);
#endif
			b = dsa_get_address(pwet_stats_dsa, new_ptr);
			b->nflat = pwet_nflat;
			b->ntranches = scan.ntranches;
			b->head = scan.head;
			memcpy(PWET_BASELINE_FLAT(b), scan.flat,
				   (Size) pwet_nflat * sizeof(PwetWidePair));
			memcpy(PWET_BASELINE_TRANCHES(b), scan.tranches,
				   (Size) scan.ntranches * sizeof(PwetTrancheTotal));
		}

		LWLockAcquire(pwet_lock, LW_EXCLUSIVE);
		if (ctl->reset_generation == scan.generation)
		{
			old_ptr = ctl->baseline;
			ctl->baseline = new_ptr;
			ctl->reset_scan_start = scan.scan_start;
			ctl->reset_scan_end = scan.scan_end;
			ctl->reset_generation++;
			published = true;
		}
		LWLockRelease(pwet_lock);

		/* no reader holds a baseline pointer outside the lock */
		if (!published)
			old_ptr = new_ptr;
		if (DsaPointerIsValid(old_ptr))
		{
			dsa_free(pwet_stats_dsa, old_ptr);
#ifdef USE_ASSERT_CHECKING
			pg_atomic_fetch_sub_u32(&ctl->test_baselines, 1);
#endif
		}
		if (published)
			break;
		CHECK_FOR_INTERRUPTS();
	}

	PG_RETURN_VOID();
}

/* jsonb construction for pg_wait_event_snapshot() */
static pg_always_inline void
pwet_json_key(JsonbInState *state, const char *key)
{
	JsonbValue	k;

	k.type = jbvString;
	k.val.string.val = (char *) key;
	k.val.string.len = strlen(key);
	pushJsonbValue(state, WJB_KEY, &k);
}

static pg_always_inline void
pwet_json_int(JsonbInState *state, const char *key, int64 v)
{
	JsonbValue	val;

	if (key != NULL)
		pwet_json_key(state, key);
	val.type = jbvNumeric;
	val.val.numeric = int64_to_numeric(v);
	pushJsonbValue(state, key != NULL ? WJB_VALUE : WJB_ELEM, &val);
}

static pg_always_inline void
pwet_json_str(JsonbInState *state, const char *key, const char *v)
{
	JsonbValue	val;

	pwet_json_key(state, key);
	val.type = jbvString;
	val.val.string.val = (char *) v;
	val.val.string.len = strlen(v);
	pushJsonbValue(state, WJB_VALUE, &val);
}

static pg_always_inline void
pwet_json_pair(JsonbInState *state, const char *key, const PwetTotal *t)
{
	pwet_json_key(state, key);
	pushJsonbValue(state, WJB_BEGIN_OBJECT, NULL);
	pwet_json_int(state, "calls", (int64) t->calls);
	pwet_json_int(state, "total_ns", (int64) t->total_ns);
	pushJsonbValue(state, WJB_END_OBJECT, NULL);
}

static pg_always_inline void
pwet_json_event(JsonbInState *state, uint32 info, const char *type,
				const char *name, const PwetTotal *t)
{
	pushJsonbValue(state, WJB_BEGIN_OBJECT, NULL);
	pwet_json_int(state, "event_key", (int64) info);
	pwet_json_str(state, "type", type);
	pwet_json_str(state, "name", name);
	pwet_json_int(state, "calls", (int64) t->calls);
	pwet_json_int(state, "total_ns", (int64) t->total_ns);
	pushJsonbValue(state, WJB_END_OBJECT, NULL);
}

PG_FUNCTION_INFO_V1(pg_wait_event_snapshot);

/*
 * pg_wait_event_snapshot() returns jsonb
 *
 * The totals since the last reset as one document with exact integers:
 * schema_version; incarnation; reset_generation; scan_start and scan_end,
 * wall-clock microseconds since 2000-01-01 00:00:00 UTC before and after
 * the scan (informational); scan_start_mono_ns and scan_end_mono_ns, the
 * monotonic clock around the scan, which orders snapshots and measures the
 * time between them; ledgers; the transaction counters; the reserved pairs
 * lwlock_overflow, flat_overflow and dropped; and the events
 * [{event_key, type, name, calls, total_ns}]: the flat events by class and
 * code, then the LWLock tranches by id.  Valid with no event.  Raises an
 * error where the totals view does, and if a transaction counter does not
 * fit a bigint.
 */
Datum
pg_wait_event_snapshot(PG_FUNCTION_ARGS)
{
	PwetTotalsCtl *ctl;
	PwetTotalsScan scan;
	PwetNames	names = {NULL, -1};
	JsonbInState state;
	PwetTotal  *t;
	uint32		info;

	ctl = pwet_totals_ctl();
	pwet_totals_scan(&scan, true, ctl, true);
	pwet_totals_check(&scan);
	pwet_totals_check_refused(&scan);
	if (!scan.xact_ok[0] || !scan.xact_ok[1] || !scan.xact_ok[2])
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("wait event transaction counts exceed the bigint range")));

	memset(&state, 0, sizeof(state));
	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	pwet_json_int(&state, "schema_version", 1);
	pwet_json_str(&state, "incarnation",
				  psprintf("%016" PRIx64, ctl->incarnation));
	pwet_json_int(&state, "reset_generation", (int64) scan.generation);
	pwet_json_int(&state, "scan_start", (int64) scan.scan_start);
	pwet_json_int(&state, "scan_end", (int64) scan.scan_end);
	pwet_json_int(&state, "scan_start_mono_ns", scan.mono_start);
	pwet_json_int(&state, "scan_end_mono_ns", scan.mono_end);
	pwet_json_int(&state, "ledgers", scan.ledgers);
	pwet_json_int(&state, "xact_commit", (int64) scan.xact[PWET_XACT_COMMIT]);
	pwet_json_int(&state, "xact_abort", (int64) scan.xact[PWET_XACT_ABORT]);
	pwet_json_int(&state, "xact_prepare",
				  (int64) scan.xact[PWET_XACT_PREPARE]);
	pwet_json_pair(&state, "lwlock_overflow", &scan.lwlock_overflow);
	pwet_json_pair(&state, "flat_overflow", &scan.flat_overflow);
	pwet_json_pair(&state, "dropped", &scan.dropped);

	pwet_json_key(&state, "events");
	pushJsonbValue(&state, WJB_BEGIN_ARRAY, NULL);
	for (int c = 0; c < (int) PWET_NUM_DENSE_CLASSES; c++)
	{
		uint32		class_id = pwet_dense_classes[c].class_id;
		int			base = pwet_class_base[class_id >> 24];

		for (int j = 0; j < pwet_class_n[class_id >> 24]; j++)
		{
			t = &scan.flat_result[base + j];
			info = class_id | (uint32) j;
			if (t->calls == 0)
				continue;
			pwet_json_event(&state, info, pgstat_get_wait_event_type(info),
							pwet_event_name(info, &names), t);
		}
	}
	for (int i = 0; i < scan.ntranche_result; i++)
	{
		info = PG_WAIT_LWLOCK | scan.tranche_result[i].tranche_id;
		pwet_json_event(&state, info, "LWLock", pwet_event_name(info, &names),
						&scan.tranche_result[i].total);
	}
	pushJsonbValue(&state, WJB_END_ARRAY, NULL);

	pushJsonbValue(&state, WJB_END_OBJECT, NULL);
	PG_RETURN_POINTER(JsonbValueToJsonb(state.result));
}

/* ----------------------------------------------------------------------
 * Module initialization
 * ----------------------------------------------------------------------
 */

void
_PG_init(void)
{
	if (!process_shared_preload_libraries_in_progress)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pg_wait_event_tracing must be loaded via \"shared_preload_libraries\"")));

	/* the event index must exist before the assign hook can run */
	pwet_size_event_index();

	DefineCustomEnumVariable("pg_wait_event_tracing.capture",
							 "Controls wait event collection.",
							 NULL,
							 &pwet_capture,
							 PWET_CAPTURE_OFF,
							 pwet_capture_options,
							 PGC_SUSET,
							 GUC_NOT_IN_SAMPLE,
							 NULL,
							 pwet_assign_capture,
							 NULL);
	DefineCustomIntVariable("pg_wait_event_tracing.max_tranches",
							"Maximum distinct LWLock tranches tracked per backend.",
							"Also sizes the lifetime ledger that every ProcNumber gets at its first capture and keeps, never freed, while the server runs: about 20 kB at the default of 192, about 3 MB at the maximum of 65534, per ProcNumber that has ever captured.",
							&pwet_max_tranches,
							192,
							16,
							65534,
							PGC_POSTMASTER,
							GUC_NOT_IN_SAMPLE,
							NULL,
							NULL,
							NULL);

	/*
	 * The capacity of the local wait event buffer of a tracing process.
	 */
	DefineCustomIntVariable("pg_wait_event_tracing.trace_buffer_records",
							"Records in the local wait event buffer at the trace level.",
							"A process already at trace applies a reloaded value at its next reconcile point: a backend at the latest at the commit of its next statement, an auxiliary process at the next reload that applies pg_wait_event_tracing.capture from the configuration files (the same reload if that line comes later in the files); with capture set on the command line, not before a restart.",
							&pwet_trace_buffer_records,
							WAIT_EVENT_BUF_DEFAULT_CAP,
							WAIT_EVENT_BUF_MIN_CAP,
							WAIT_EVENT_BUF_MAX_CAP,
							PGC_SIGHUP,
							GUC_NOT_IN_SAMPLE,
							NULL,
							pwet_assign_trace_buffer_records,
							NULL);
	DefineCustomIntVariable("pg_wait_event_tracing.trace_ring_size",
							"Per-backend trace ring size.",
							NULL,
							&pwet_trace_ring_size,
							4096,
							8,
							32768,
							PGC_POSTMASTER,
							GUC_UNIT_KB | GUC_NOT_IN_SAMPLE,
							pwet_check_trace_ring_size,
							NULL,
							NULL);
	DefineCustomBoolVariable("pg_wait_event_tracing.drain_at_idle",
							 "Asks for a drain at the end of each transaction, so other sessions see an idle backend's last waits sooner.",
							 NULL,
							 &pwet_drain_at_idle,
							 false,
							 PGC_SUSET,
							 GUC_NOT_IN_SAMPLE,
							 NULL,
							 NULL,
							 NULL);
	MarkGUCPrefixReserved("pg_wait_event_tracing");

	/* max_tranches is PGC_POSTMASTER: every process sizes ledgers alike */
	pwet_ledger_hash_size = pwet_hash_size_for(pwet_max_tranches);

	/*
	 * Only a server that starts with capture on has a per-process start hook
	 * (A1): the kind makes every statistics flush and snapshot walk one more
	 * kind, which an off server must not pay.  pwet_capture holds the
	 * configured value now.  Under EXEC_BACKEND a child decides from the
	 * value the postmaster passed on, which can differ from the postmaster's
	 * current one; the kind has no entries and no shared memory, so a
	 * mismatch is harmless.
	 */
	if (pwet_capture != PWET_CAPTURE_OFF)
	{
		pgstat_register_kind(PWET_PGSTAT_KIND, &pwet_pgstat_kind);
		pwet_kind_registered = true;
	}

	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = pwet_shmem_request;
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = pwet_shmem_startup;
}

#ifdef USE_ASSERT_CHECKING

/*
 * Assert-build-only test entry points.  They are NOT part of the extension
 * script; the TAP tests create the SQL functions themselves (CREATE FUNCTION
 * ... AS 'pg_wait_event_tracing', '<symbol>').  They exercise static
 * functions on private payloads, and produce synthetic LWLock waits.
 */
PG_FUNCTION_INFO_V1(pwet_test_lwlock_table);
PG_FUNCTION_INFO_V1(pwet_test_struct_seq);
PG_FUNCTION_INFO_V1(pwet_test_new_tranches);
PG_FUNCTION_INFO_V1(pwet_test_waits);
PG_FUNCTION_INFO_V1(pwet_test_set_interval);
PG_FUNCTION_INFO_V1(pwet_test_hold_markers);
PG_FUNCTION_INFO_V1(pwet_test_kind_registered);
PG_FUNCTION_INFO_V1(pwet_test_load_drain_error);
PG_FUNCTION_INFO_V1(pwet_test_fill_registry);

#define PWET_TEST_CHECK(cond) \
	do { \
		if (!(cond)) \
			elog(ERROR, "pwet test check failed: %s (line %d)", \
				 #cond, __LINE__); \
	} while (0)

static PwetStats *
pwet_test_new_payload(int max_entries)
{
	PwetStats  *p = palloc0(pwet_stats_payload_size(max_entries));

	pg_atomic_init_u32(&p->struct_seq, 0);
	pwet_stats_reinit(p, max_entries);
	return p;
}

/* Find (or insert) key; if expect_count >= 0, also check its row's count. */
static bool
pwet_test_find(PwetStats *p, uint16 key, int64 expect_count)
{
	bool		in_bracket = false;
	PwetTimingEntry *e = pwet_lwlock_lookup(p, key, &in_bracket);

	if (in_bracket)
		pwet_struct_end(p);
	if (e == NULL)
		return false;
	if (expect_count >= 0)
		return e->count == expect_count;
	return true;
}

/*
 * A full table keeps finding every admitted tranche, however far it sits
 * from its home slot.  hash_size 32, max_entries 16, keys base + 32 * k all
 * share one home slot, so the cluster is 16 long and wraps around the end of
 * the hash array.
 */
Datum
pwet_test_lwlock_table(PG_FUNCTION_ARGS)
{
	PwetStats  *p = pwet_test_new_payload(16);
	PwetLWLockHashEntry *entries = pwet_lwlock_hash_entries(p);
	int			round;
	int			k;

	PWET_TEST_CHECK(p->lwlock_hash.hash_size == 32);
	PWET_TEST_CHECK(p->lwlock_hash.max_entries == 16);

	for (round = 0; round < 2; round++)
	{
		/* Round 0 uses keys 1 + 32k; round 1 (after a clear) 2 + 32k. */
		int			base = 1 + round;

		for (k = 0; k < 16; k++)
		{
			bool		in_bracket = false;
			PwetTimingEntry *e = pwet_lwlock_lookup(p, base + 32 * k,
													&in_bracket);

			if (in_bracket)
				pwet_struct_end(p);
			PWET_TEST_CHECK(e != NULL);
			PWET_TEST_CHECK(e == &pwet_lwlock_hash_events(p)[k]);
			e->count = k + 1;
		}
		PWET_TEST_CHECK(p->lwlock_hash.num_used == 16);

		/* Table full: every admitted key must still be found, unchanged. */
		for (k = 0; k < 16; k++)
			PWET_TEST_CHECK(pwet_test_find(p, base + 32 * k, k + 1));
		PWET_TEST_CHECK(p->lwlock_hash.num_used == 16);

		/* A key never admitted is refused without changing occupancy. */
		{
			bool		in_bracket = false;

			PWET_TEST_CHECK(pwet_lwlock_lookup(p, base + 32 * 16,
											   &in_bracket) == NULL);
			PWET_TEST_CHECK(!in_bracket);
		}
		PWET_TEST_CHECK(p->lwlock_hash.num_used == 16);
		PWET_TEST_CHECK(pwet_test_find(p, base + 32 * 15, 16));

		/* Round 0's cluster (home slot 17) wraps past the array's end. */
		if (round == 0)
			PWET_TEST_CHECK(entries[0].tranche_id != PWET_LWLOCK_EMPTY);

		/* Clear, then refill with the other key set. */
		pwet_stats_reset(p);
		PWET_TEST_CHECK(p->lwlock_hash.num_used == 0);
		for (k = 0; k < 32; k++)
			PWET_TEST_CHECK(entries[k].tranche_id == PWET_LWLOCK_EMPTY);
		PWET_TEST_CHECK(pwet_lwlock_hash_events(p)[0].count == 0);

		/* the empty-slot marker is a valid tranche id and is never admitted */
		{
			bool		in_bracket = false;

			PWET_TEST_CHECK(pwet_lwlock_lookup(p, PWET_LWLOCK_EMPTY,
											   &in_bracket) == NULL);
			PWET_TEST_CHECK(!in_bracket);
			PWET_TEST_CHECK(p->lwlock_hash.num_used == 0);
		}
	}

	PG_RETURN_VOID();
}

/* Structural sequence counter and reader validation. */
Datum
pwet_test_struct_seq(PG_FUNCTION_ARGS)
{
	Size		len = pwet_stats_payload_size(pwet_max_tranches);
	PwetStats  *p = pwet_test_new_payload(pwet_max_tranches);
	PwetStats  *snap = palloc(len);
	uint32		s0;
	uint32		s1;
	int			i;

	/* A fresh payload is even and valid. */
	s0 = pg_atomic_read_u32(&p->struct_seq);
	PWET_TEST_CHECK((s0 & 1) == 0);
	PWET_TEST_CHECK(pwet_copy_stable(p, snap, len));
	PWET_TEST_CHECK(pwet_snapshot_valid(snap));

	/*
	 * An insertion opens the bracket and leaves it to the caller; a hit
	 * leaves the sequence alone.
	 */
	{
		bool		in_bracket = false;

		PWET_TEST_CHECK(pwet_lwlock_lookup(p, 7, &in_bracket) != NULL);
		PWET_TEST_CHECK(in_bracket);
		PWET_TEST_CHECK((pg_atomic_read_u32(&p->struct_seq) & 1) == 1);
		PWET_TEST_CHECK(!pwet_copy_stable(p, snap, len));
		/* a second insertion in the same batch reuses the open bracket */
		PWET_TEST_CHECK(pwet_lwlock_lookup(p, 9, &in_bracket) != NULL);
		pwet_struct_end(p);
		s1 = pg_atomic_read_u32(&p->struct_seq);
		PWET_TEST_CHECK((s1 & 1) == 0 && s1 == s0 + 2);

		in_bracket = false;
		PWET_TEST_CHECK(pwet_lwlock_lookup(p, 7, &in_bracket) != NULL);
		PWET_TEST_CHECK(!in_bracket);
		PWET_TEST_CHECK(pg_atomic_read_u32(&p->struct_seq) == s1);
	}
	PWET_TEST_CHECK(pwet_copy_stable(p, snap, len));
	PWET_TEST_CHECK(pwet_snapshot_valid(snap));
	PWET_TEST_CHECK(snap->lwlock_hash.num_used == 2);

	/* Reset leaves it even and increased. */
	s0 = pg_atomic_read_u32(&p->struct_seq);
	pwet_stats_reset(p);
	s1 = pg_atomic_read_u32(&p->struct_seq);
	PWET_TEST_CHECK((s1 & 1) == 0 && s1 > s0);

	/* Reinitialization advances it, never rewinds. */
	s0 = s1;
	pwet_stats_reinit(p, pwet_max_tranches);
	s1 = pg_atomic_read_u32(&p->struct_seq);
	PWET_TEST_CHECK((s1 & 1) == 0 && s1 > s0);

	/* Reader rejects an odd sequence. */
	pg_atomic_write_u32(&p->struct_seq, s1 + 1);
	PWET_TEST_CHECK(!pwet_copy_stable(p, snap, len));
	pg_atomic_write_u32(&p->struct_seq, s1);
	PWET_TEST_CHECK(pwet_copy_stable(p, snap, len));

	/* Validation: dense_idx >= num_used is rejected. */
	PWET_TEST_CHECK(pwet_test_find(p, 5, -1));
	PWET_TEST_CHECK(pwet_copy_stable(p, snap, len));
	PWET_TEST_CHECK(pwet_snapshot_valid(snap));
	for (i = 0; i < snap->lwlock_hash.hash_size; i++)
		if (pwet_lwlock_hash_entries(snap)[i].tranche_id == 5)
			pwet_lwlock_hash_entries(snap)[i].dense_idx = 1;
	PWET_TEST_CHECK(!pwet_snapshot_valid(snap));

	/* Validation: occupied-row count must equal num_used. */
	PWET_TEST_CHECK(pwet_copy_stable(p, snap, len));
	snap->lwlock_hash.num_used = 0;
	PWET_TEST_CHECK(!pwet_snapshot_valid(snap));

	/* Validation: out-of-range num_used and foreign dimensions. */
	PWET_TEST_CHECK(pwet_copy_stable(p, snap, len));
	snap->lwlock_hash.num_used = -1;
	PWET_TEST_CHECK(!pwet_snapshot_valid(snap));
	snap->lwlock_hash.num_used = snap->lwlock_hash.max_entries + 1;
	PWET_TEST_CHECK(!pwet_snapshot_valid(snap));
	PWET_TEST_CHECK(pwet_copy_stable(p, snap, len));
	snap->lwlock_hash.hash_size *= 2;
	PWET_TEST_CHECK(!pwet_snapshot_valid(snap));
	PWET_TEST_CHECK(pwet_copy_stable(p, snap, len));
	snap->lwlock_hash.max_entries++;
	PWET_TEST_CHECK(!pwet_snapshot_valid(snap));

	PG_RETURN_VOID();
}

/* pwet_test_new_tranches(prefix text, n int) returns int4[] */
Datum
pwet_test_new_tranches(PG_FUNCTION_ARGS)
{
	char	   *prefix = text_to_cstring(PG_GETARG_TEXT_PP(0));
	int			n = PG_GETARG_INT32(1);
	Datum	   *ids = palloc(sizeof(Datum) * n);
	int			k;

	for (k = 0; k < n; k++)
	{
		char		name[NAMEDATALEN];

		snprintf(name, sizeof(name), "%s%d", prefix, k);
		ids[k] = Int32GetDatum(LWLockNewTrancheId(name));
	}

	PG_RETURN_ARRAYTYPE_P(construct_array_builtin(ids, n, INT4OID));
}

/*
 * pwet_test_waits(ids int4[], rounds int, first int) returns void
 *
 * Report rounds * length(ids) synthetic LWLock waits through the plain
 * wait-event pair, visiting the tranches round-robin starting at index first.
 */
Datum
pwet_test_waits(PG_FUNCTION_ARGS)
{
	ArrayType  *arr = PG_GETARG_ARRAYTYPE_P(0);
	int			rounds = PG_GETARG_INT32(1);
	int			first = PG_GETARG_INT32(2);
	int32	   *ids = (int32 *) ARR_DATA_PTR(arr);
	int			n = ArrayGetNItems(ARR_NDIM(arr), ARR_DIMS(arr));
	int			i;

	for (i = 0; i < rounds * n; i++)
	{
		pgstat_report_wait_start(PG_WAIT_LWLOCK | (uint32) ids[(first + i) % n]);
		pgstat_report_wait_end();
	}

	PG_RETURN_VOID();
}

/* pwet_test_set_interval(ns int8): change the drain interval of this backend */
Datum
pwet_test_set_interval(PG_FUNCTION_ARGS)
{
	pgstat_set_wait_event_drain_interval(PG_GETARG_INT64(0));
	PG_RETURN_VOID();
}

/*
 * pwet_test_kind_registered(): does core know our custom statistics kind?
 * Asked of core's kind table, not of a flag of ours (R0: no kind with capture
 * off at library load).
 */
Datum
pwet_test_kind_registered(PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(pgstat_get_kind_info(PWET_PGSTAT_KIND) != NULL);
}

static void
pwet_test_noop_cb(const WaitEventRecord *records, int nrecords,
				  uint64 dropped_count, uint64 dropped_ns, void *arg)
{
}

/*
 * pwet_test_fill_registry(n int): register n no-op consumers (distinct
 * arguments) with core, to fill its registry (WAIT_EVENT_MAX_CONSUMERS).
 */
Datum
pwet_test_fill_registry(PG_FUNCTION_ARGS)
{
	int			n = PG_GETARG_INT32(0);
	int			i;

	for (i = 1; i <= n; i++)
		pgstat_register_wait_event_consumer(pwet_test_noop_cb,
											(void *) (intptr_t) i);
	PG_RETURN_VOID();
}

/*
 * pwet_test_hold_markers(n int): queue n ExecEnd markers the way the hooks do,
 * with interrupts held, where nothing may be drained: the queue fills up, the
 * rest is dropped and counted.  No SQL path reaches this in the core of this
 * tree (AtAbort_Portals() runs no ExecutorEnd for a portal that a test can
 * create), so the test calls the hook's marker function directly.
 */
Datum
pwet_test_hold_markers(PG_FUNCTION_ARGS)
{
	int			n = PG_GETARG_INT32(0);

	HOLD_INTERRUPTS();
	for (int i = 0; i < n; i++)
		if (pwet_tracing() && pwet_queue != NULL)
			pwet_marker_end(PWET_TRACE_EXEC_END, 0, true);
	RESUME_INTERRUPTS();
	PG_RETURN_VOID();
}

/*
 * pwet_test_load_drain_error(): load the drain-error injection point into
 * this backend's cache, for a test that attaches the point after capture was
 * switched on (reconcile loads it only when it registers the consumer).
 */
Datum
pwet_test_load_drain_error(PG_FUNCTION_ARGS)
{
	INJECTION_POINT_LOAD("pg-wait-event-tracing-drain-error");
	PG_RETURN_VOID();
}

/*
 * Lifetime ledgers: test entry points.  They reach states no test can reach
 * by emitting waits (counter ranges, a stalled or interrupted writer); what
 * the ledgers hold is read through the totals views.
 *
 * Event keys as in the totals views: a wait_event_info, or -1 for the LWLock
 * overflow pair, -2 for the flat overflow pair, -3 for the dropped pair.
 */
PG_FUNCTION_INFO_V1(pwet_test_ledger_dictionary);
PG_FUNCTION_INFO_V1(pwet_test_ledger_set);
PG_FUNCTION_INFO_V1(pwet_test_ledger_add_xacts);
PG_FUNCTION_INFO_V1(pwet_test_ledger_changecount);
PG_FUNCTION_INFO_V1(pwet_test_ledger_torn_read);
PG_FUNCTION_INFO_V1(pwet_test_ledger_odd_read);

/* The pair of key in a ledger, admitting a tranche if needed (in a bracket) */
static PwetTotal *
pwet_test_ledger_pair(PwetLedger *l, int64 key)
{
	if (key == PWET_KEY_LWLOCK_OVERFLOW)
		return &l->lwlock_overflow;
	if (key == PWET_KEY_FLAT_OVERFLOW)
		return &l->flat_overflow;
	if (key == PWET_KEY_DROPPED)
		return &l->dropped;
	return pwet_ledger_target(l, (uint32) key);
}

/*
 * The pair of key in what pwet_ledger_read() returned (head with the flat
 * pairs, and the cells in use): zero if absent
 */
static PwetTotal
pwet_test_ledger_get(PwetLedger *head, PwetLedgerCell *cells, int ncells,
					 int64 key)
{
	PwetTotal	zero = {0, 0};

	if (key >= 0 && pwet_event_index((uint32) key) == PWET_IDX_LWLOCK)
	{
		for (int i = 0; i < ncells; i++)
		{
			if (cells[i].tranche_plus1 == (uint32) (uint16) key + 1)
				return cells[i].total;
		}
		return zero;
	}
	return *pwet_test_ledger_pair(head, key);
}

/* A full writer bracket around one completed wait (or n of them) */
static void
pwet_test_ledger_add(PwetLedger *l, int64 key, uint64 n, uint64 ns)
{
	pwet_ledger_begin(l);
	pwet_ledger_add(l, pwet_test_ledger_pair(l, key), n, ns);
	pwet_ledger_end(l);
}

/* The ledger of a ProcNumber, or NULL if that ProcNumber never captured */
static PwetLedger *
pwet_test_ledger_at(int procnumber)
{
	dsa_pointer ptr;

	PWET_TEST_CHECK(procnumber >= 0 && procnumber < PWET_NUM_SLOTS);
	LWLockAcquire(pwet_lock, LW_SHARED);
	ptr = pwet_ctl[procnumber].ledger_ptr;
	LWLockRelease(pwet_lock);
	if (!DsaPointerIsValid(ptr) || !pwet_ensure_stats_dsa())
		return NULL;
	return dsa_get_address(pwet_stats_dsa, ptr);
}

/* This process's own ledger, with everything buffered accounted */
static PwetLedger *
pwet_test_my_ledger(void)
{
	pwet_sync_self();
	pwet_ledger_flush_xacts();
	PWET_TEST_CHECK(pwet_my_ledger != NULL);
	return pwet_my_ledger;
}

/*
 * pwet_test_ledger_dictionary() returns void
 *
 * The dictionary on a private ledger (needs max_tranches = 16, so 32 cells):
 * keys 1 + 32 * k share one home cell, so the 16 admitted keys form a cluster
 * that wraps around the end of the cell array.  With the table full every
 * admitted key is still found with its count, a further key goes to the
 * overflow pair with count and time and gets no cell, and admitted keys do
 * not move.
 */
Datum
pwet_test_ledger_dictionary(PG_FUNCTION_ARGS)
{
	PwetLedger *l = palloc0(pwet_ledger_size());
	PwetLedgerCell *cells = pwet_ledger_cells(l);
	int			home = ((uint32) 1 * 2654435761U) & 31;
	int			wrapped = 0;
	int			pos[16];
	int			k;
	bool		insert;

	PWET_TEST_CHECK(pwet_max_tranches == 16 && pwet_ledger_hash_size == 32);
	pg_atomic_init_u32(&l->changecount, 0);

	for (k = 0; k < 16; k++)
		pwet_test_ledger_add(l, PG_WAIT_LWLOCK | (1 + 32 * k), 1, 10 + k);
	PWET_TEST_CHECK(l->num_used == 16);

	for (k = 0; k < 16; k++)
	{
		PwetLedgerCell *cell = pwet_ledger_find_cell(l, 1 + 32 * k, &insert);

		PWET_TEST_CHECK(cell != NULL && !insert);
		PWET_TEST_CHECK(cell->total.calls == 1 &&
						cell->total.total_ns == (uint64) (10 + k));
		pos[k] = cell - cells;
		if (pos[k] < home)
			wrapped++;
	}
	PWET_TEST_CHECK(wrapped > 0);

	/* full: one more tranche overflows, with count and time */
	for (k = 0; k < 3; k++)
		pwet_test_ledger_add(l, PG_WAIT_LWLOCK | (1 + 32 * 16), 1, 100);
	PWET_TEST_CHECK(l->num_used == 16);
	PWET_TEST_CHECK(l->lwlock_overflow.calls == 3 &&
					l->lwlock_overflow.total_ns == 300);
	PWET_TEST_CHECK(pwet_ledger_find_cell(l, 1 + 32 * 16, &insert) == NULL);

	/* admitted keys are still found, did not move, and keep counting */
	for (k = 0; k < 16; k++)
	{
		PwetLedgerCell *cell;

		pwet_test_ledger_add(l, PG_WAIT_LWLOCK | (1 + 32 * k), 1, 1);
		cell = pwet_ledger_find_cell(l, 1 + 32 * k, &insert);
		PWET_TEST_CHECK(cell != NULL && !insert && cell - cells == pos[k]);
		PWET_TEST_CHECK(cell->total.calls == 2 &&
						cell->total.total_ns == (uint64) (11 + k));
	}
	PWET_TEST_CHECK(l->lwlock_overflow.calls == 3);
	PWET_TEST_CHECK(l->invalid == 0);
	PWET_TEST_CHECK((pg_atomic_read_u32(&l->changecount) & 1) == 0);

	pfree(l);
	PG_RETURN_VOID();
}

/*
 * pwet_test_ledger_set(key bigint, calls bigint, total_ns bigint)
 *
 * Set a pair of this process's own ledger, inside the write bracket, to
 * reach counter ranges no test could reach by emitting.
 */
Datum
pwet_test_ledger_set(PG_FUNCTION_ARGS)
{
	int64		key = PG_GETARG_INT64(0);
	PwetLedger *l;
	PwetTotal  *pair;

	/* the counters never exceed a bigint: no negative values */
	PWET_TEST_CHECK(PG_GETARG_INT64(1) >= 0 && PG_GETARG_INT64(2) >= 0);
	l = pwet_test_my_ledger();
	pwet_ledger_begin(l);
	pair = pwet_test_ledger_pair(l, key);
	pair->calls = (uint64) PG_GETARG_INT64(1);
	pair->total_ns = (uint64) PG_GETARG_INT64(2);
	pwet_ledger_end(l);

	PG_RETURN_VOID();
}

/*
 * pwet_test_ledger_add_xacts(commit bigint, abort bigint, prepare bigint)
 *
 * Add to the transaction counters of this process's own ledger, inside the
 * write bracket, to reach counter ranges no test could reach by committing.
 */
Datum
pwet_test_ledger_add_xacts(PG_FUNCTION_ARGS)
{
	uint64		add[3];
	PwetLedger *l;

	for (int i = 0; i < 3; i++)
	{
		PWET_TEST_CHECK(PG_GETARG_INT64(i) >= 0);
		add[i] = (uint64) PG_GETARG_INT64(i);
	}
	l = pwet_test_my_ledger();
	/* each counter stays a bigint, as pwet_ledger_fold_xacts() keeps it */
	PWET_TEST_CHECK(l->xact_commit <= (uint64) PG_INT64_MAX - add[0] &&
					l->xact_abort <= (uint64) PG_INT64_MAX - add[1] &&
					l->xact_prepare <= (uint64) PG_INT64_MAX - add[2]);
	pwet_ledger_begin(l);
	l->xact_commit += add[0];
	l->xact_abort += add[1];
	l->xact_prepare += add[2];
	pwet_ledger_end(l);

	PG_RETURN_VOID();
}

/*
 * pwet_test_ledger_changecount(procnumber int, value bigint) returns bigint
 *
 * The changecount of a ProcNumber's ledger; if value >= 0, also store it (a
 * stand-in for a writer stalled inside its bracket when odd, or for a count
 * close to wraparound when set on one's own ledger).
 */
Datum
pwet_test_ledger_changecount(PG_FUNCTION_ARGS)
{
	int			procnumber = PG_GETARG_INT32(0);
	int64		value = PG_GETARG_INT64(1);
	PwetLedger *l;
	uint32		old;

	if (procnumber == MyProcNumber)
		l = pwet_test_my_ledger();
	else
		l = pwet_test_ledger_at(procnumber);
	PWET_TEST_CHECK(l != NULL);
	old = pg_atomic_read_u32(&l->changecount);
	if (value >= 0)
		pg_atomic_write_u32(&l->changecount, (uint32) value);

	PG_RETURN_INT64((int64) old);
}

static int64 pwet_test_hook_key;
static int	pwet_test_hook_release_at;
static uint32 pwet_test_hook_release_value;

/* Copy hook: one complete writer bracket lands inside the reader's copy */
static void
pwet_test_hook_torn(PwetLedger *src)
{
	pwet_test_ledger_copy_hook = NULL;
	pwet_test_ledger_add(src, pwet_test_hook_key, 1, 1000);
}

/* Retry hook: the stalled writer finishes at retry number release_at */
static void
pwet_test_hook_release(PwetLedger *src, int retries)
{
	if (retries == pwet_test_hook_release_at)
		pg_atomic_write_u32(&src->changecount, pwet_test_hook_release_value);
}

/*
 * Read this process's own ledger as the totals view reads every ledger, and
 * return the retries and the calls of key
 */
static Datum
pwet_test_read_result(FunctionCallInfo fcinfo, PwetLedger *l, int64 key)
{
	PwetLedger *head = palloc(sizeof(PwetLedger) +
							  (Size) pwet_nflat * sizeof(PwetTotal));
	PwetLedgerCell *cells = palloc_array(PwetLedgerCell, pwet_max_tranches);
	int			before = pwet_test_ledger_retries;
	int			ncells;
	PwetTotal	pair;
	TupleDesc	tupdesc;
	Datum		values[2];
	bool		nulls[2] = {0};

	ncells = pwet_ledger_read(l, head, cells, true);
	pwet_test_ledger_copy_hook = NULL;
	pwet_test_ledger_retry_hook = NULL;
	PWET_TEST_CHECK(ncells >= 0);
	pair = pwet_test_ledger_get(head, cells, ncells, key);

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");
	values[0] = Int32GetDatum(pwet_test_ledger_retries - before);
	values[1] = Int64GetDatum((int64) pair.calls);
	return HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls));
}

/*
 * pwet_test_ledger_torn_read(key bigint, OUT retries int, OUT calls bigint)
 *
 * Read this process's own ledger while a complete writer bracket lands
 * between the copy of the first part (header and flat pairs) and its closing
 * changecount check: that part is rejected and read again exactly once, and
 * what is kept shows the extra call.
 */
Datum
pwet_test_ledger_torn_read(PG_FUNCTION_ARGS)
{
	int64		key = PG_GETARG_INT64(0);
	PwetLedger *l = pwet_test_my_ledger();

	pwet_test_hook_key = key;
	pwet_test_ledger_copy_hook = pwet_test_hook_torn;
	return pwet_test_read_result(fcinfo, l, key);
}

/*
 * pwet_test_ledger_odd_read(key bigint, release_at int,
 *							 OUT retries int, OUT calls bigint)
 *
 * Make this process's own changecount odd, as if its writer were stalled
 * inside the bracket, and read the ledger: the reader retries until the
 * writer finishes, which the retry hook does at retry number release_at.
 */
Datum
pwet_test_ledger_odd_read(PG_FUNCTION_ARGS)
{
	int64		key = PG_GETARG_INT64(0);
	PwetLedger *l = pwet_test_my_ledger();
	uint32		cc = pg_atomic_read_u32(&l->changecount);
	Datum		result;

	PWET_TEST_CHECK((cc & 1) == 0);
	pg_atomic_write_u32(&l->changecount, cc + 1);

	pwet_test_hook_release_at = PG_GETARG_INT32(1);
	pwet_test_hook_release_value = cc + 2;
	pwet_test_ledger_retry_hook = pwet_test_hook_release;
	result = pwet_test_read_result(fcinfo, l, key);

	PWET_TEST_CHECK((pg_atomic_read_u32(&l->changecount) & 1) == 0);
	return result;
}


PG_FUNCTION_INFO_V1(pwet_test_totals_arm);
PG_FUNCTION_INFO_V1(pwet_test_totals_waiting);
PG_FUNCTION_INFO_V1(pwet_test_totals_release);
PG_FUNCTION_INFO_V1(pwet_test_totals_retries);
PG_FUNCTION_INFO_V1(pwet_test_totals_baselines);

/*
 * pwet_test_totals_arm(): the next totals reader (or reset) suspends after
 * reading the ledgers, before it checks the reset generation, until
 * pwet_test_totals_release(); pwet_test_totals_waiting() tells whether one
 * is suspended.
 */
Datum
pwet_test_totals_arm(PG_FUNCTION_ARGS)
{
	PwetTotalsCtl *ctl = pwet_totals_ctl();

	pg_atomic_write_u32(&ctl->test_release, 0);
	pg_atomic_write_u32(&ctl->test_waiting, 0);
	pg_atomic_write_u32(&ctl->test_arm, 1);
	PG_RETURN_VOID();
}

Datum
pwet_test_totals_waiting(PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(pg_atomic_read_u32(&pwet_totals_ctl()->test_waiting) != 0);
}

Datum
pwet_test_totals_release(PG_FUNCTION_ARGS)
{
	pg_atomic_write_u32(&pwet_totals_ctl()->test_release, 1);
	PG_RETURN_VOID();
}

/* pwet_test_totals_retries(): reads started over because a reset published */
Datum
pwet_test_totals_retries(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT64((int64) pg_atomic_read_u32(&pwet_totals_ctl()->test_retries));
}

/*
 * pwet_test_totals_baselines(): baselines that resets allocated and did not
 * free, the published one included.  A reset that loses a race frees the
 * baseline it built.
 */
Datum
pwet_test_totals_baselines(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT64((int64) pg_atomic_read_u32(&pwet_totals_ctl()->test_baselines));
}

#endif							/* USE_ASSERT_CHECKING */

/*
 * Initialize the shared state of the totals (pwet_totals_ctl()), in the
 * process that creates the segment: a new random incarnation, no reset.
 * Defined last in the file, after the code of the capture and drain paths.
 */
static void
pwet_totals_ctl_init(void *ptr, void *arg)
{
	PwetTotalsCtl *ctl = (PwetTotalsCtl *) ptr;

	memset(ctl, 0, sizeof(PwetTotalsCtl));
	ctl->baseline = InvalidDsaPointer;
	if (!pg_strong_random(&ctl->incarnation, sizeof(ctl->incarnation)))
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("could not generate a random incarnation for wait event totals")));
#ifdef USE_ASSERT_CHECKING
	pg_atomic_init_u32(&ctl->test_arm, 0);
	pg_atomic_init_u32(&ctl->test_waiting, 0);
	pg_atomic_init_u32(&ctl->test_release, 0);
	pg_atomic_init_u32(&ctl->test_retries, 0);
	pg_atomic_init_u32(&ctl->test_baselines, 0);
#endif
}
