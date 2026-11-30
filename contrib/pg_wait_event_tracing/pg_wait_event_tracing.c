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
 * Capture level "trace" is accepted, shown as such in the process view, and
 * behaves like "stats" in this version.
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
#include "access/xact.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_type_d.h"
#include "common/pg_prng.h"
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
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
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/backend_status.h"
#include "utils/builtins.h"
#include "utils/dsa.h"
#include "utils/guc.h"
#include "utils/injection_point.h"
#include "utils/pgstat_internal.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"
#include "utils/wait_classes.h"
#include "utils/wait_event.h"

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
 *   [31:21] MAGIC (0x5E7)   [20:19] LEVEL   [18:0] reserved for the trace level
 *
 * LEVEL: 0 = off (the record is discarded), 1 = stats, 2 = trace, 3 reserved.
 * A record without the magic was tagged by someone else (another consumer in
 * the same process) and is accounted as stats.
 */
#define PWET_TAG_MAGIC			0x5E7
#define PWET_TAG_MAGIC_SHIFT	21
#define PWET_TAG_LEVEL_SHIFT	19
#define PWET_TAG_LEVEL_MASK		0x3
#define PWET_TAG(level) \
	(((uint32) PWET_TAG_MAGIC << PWET_TAG_MAGIC_SHIFT) | \
	 ((uint32) (level) << PWET_TAG_LEVEL_SHIFT))
#define PWET_LEVEL_OFF			0
#define PWET_LEVEL_STATS		1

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
static int	pwet_trace_buffer_records = WAIT_EVENT_BUF_DEFAULT_CAP; /* used by trace */
static bool pwet_drain_at_idle = false;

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

/*
 * Process-local lifecycle state.  The first block is what pwet_reconcile()
 * compares against the wanted level.
 */
static int	pwet_wanted = PWET_CAPTURE_OFF; /* what the setting asks for */
static int	pwet_level = PWET_CAPTURE_OFF;	/* what reconcile realized */
static bool pwet_registered = false;	/* our consumer is in core's registry */
static bool pwet_we_enabled_timing = false; /* we turned core's timing on */
static bool pwet_xact_registered = false;
static bool pwet_enable_attempted = false;	/* enable started, not completed */
static uint32 pwet_hooks_installed = 0; /* bitmask of statement hooks; none
										 * yet */
static PwetStats *pwet_my_stats = NULL; /* payload attached */

static bool pwet_reconcile_pending = false;
static bool pwet_reconcile_failed = false;
static bool pwet_forced_off = false;	/* attach failed: stay off until a SET */
static bool pwet_in_callback = false;
static bool pwet_in_reconcile = false;
static bool pwet_kind_registered = false;	/* custom stats kind registered */
static bool pwet_backend_ready = false; /* init_backend_cb ran in this process */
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
static void pwet_drain_cb(const WaitEventRecord *records, int nrecords,
						  uint64 dropped_count, uint64 dropped_ns, void *arg);
static void pwet_reconcile(void);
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
	if (pwet_xact_registered)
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
 * Account one batch into the attached payload.  No allocation, no lock, no
 * ereport, no catalog access: it can run from any CHECK_FOR_INTERRUPTS(), in
 * any memory context and transaction state.
 */
static void
pwet_account_batch(const WaitEventRecord *records, int nrecords,
				   uint64 dropped_count, uint64 dropped_ns)
{
	PwetStats  *st = pwet_my_stats;
	PwetTimingEntry *flat = pwet_flat_events(st);
	bool		in_bracket = false;
	int			counted = 0;
	int			i;

	pwet_apply_pending_reset();

	for (i = 0; i < nrecords; i++)
	{
		const WaitEventRecord *rec = &records[i];
		uint32		tag = rec->context;
		PwetTimingEntry *e;
		int64		dur;
		int			idx;

		/* a record without our magic is foreign: account it as stats */
		if (likely((tag >> PWET_TAG_MAGIC_SHIFT) == PWET_TAG_MAGIC) &&
			((tag >> PWET_TAG_LEVEL_SHIFT) & PWET_TAG_LEVEL_MASK) ==
			PWET_LEVEL_OFF)
			continue;

		idx = pwet_event_index(rec->wait_event_info);
		if (idx >= 0)
			e = &flat[idx];
		else if (idx == PWET_IDX_LWLOCK)
		{
			e = pwet_lwlock_lookup(st, (uint16) rec->wait_event_info,
								   &in_bracket);
			if (e == NULL)
			{
				st->lwlock_overflow_count++;
				continue;
			}
		}
		else
		{
			st->flat_overflow_count++;
			continue;
		}

		dur = rec->duration_ns;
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
	}

	pwet_n_drains++;
	pwet_n_records += counted;
	pwet_publish_counters();
}

/*
 * The drain callback.  Throw-free: the payload is attached by reconcile, so
 * this only accounts the batch.  With no payload (not attached yet, released,
 * or the process is exiting) the batch is dropped.
 */
static void
pwet_drain_cb(const WaitEventRecord *records, int nrecords,
			  uint64 dropped_count, uint64 dropped_ns, void *arg)
{
	if (unlikely(pwet_my_stats == NULL))
		return;

	pwet_in_callback = true;
	pwet_account_batch(records, nrecords, dropped_count, dropped_ns);
	pwet_in_callback = false;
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

static void
pwet_set_tag(int level)
{
	/* core keeps the tag only while a buffer exists */
	pgstat_set_wait_event_context(PWET_TAG(level));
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
			pgstat_register_wait_event_consumer(pwet_drain_cb, NULL);
			pwet_registered = true;
			pwet_we_enabled_timing = false;
		}

		if (!pwet_we_enabled_timing && wait_event_report_state.buf == NULL)
		{
			pwet_enable_attempted = true;
			pgstat_set_wait_event_timing_enabled(true,
												 WAIT_EVENT_BUF_DEFAULT_CAP);
			pwet_enable_attempted = false;
			pwet_we_enabled_timing = true;
			pgstat_set_wait_event_drain_interval(WAIT_EVENT_DRAIN_INTERVAL_NS);
		}

		/*
		 * The payload: allocation and locks, may throw; an error takes the
		 * process to off through the caller's handler.
		 */
		if (pwet_my_stats == NULL)
			pwet_attach_payload();

		/*
		 * The tag is set once per reconcile.  The trace level is not
		 * implemented yet: its records are tagged, and accounted, as stats.
		 */
		pwet_set_tag(PWET_LEVEL_STATS);

		if (!pwet_xact_registered)
		{
			RegisterXactCallback(pwet_xact_callback, NULL);
			pwet_xact_registered = true;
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
			 * batch by each record's own level; unregistering drains again if
			 * timing stays on for another consumer.  Timing that we did not
			 * enable is left on.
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

		if (pwet_drain_interval_armed)
		{
			pgstat_set_wait_event_drain_interval(WAIT_EVENT_DRAIN_INTERVAL_NS);
			pwet_drain_interval_armed = false;
		}
		if (pwet_xact_registered)
		{
			UnregisterXactCallback(pwet_xact_callback, NULL);
			pwet_xact_registered = false;
		}
		if (pwet_my_stats != NULL)
			pwet_release_payload();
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
		ereport(LOG,
				(errmsg("pg_wait_event_tracing: could not change the capture level, capture is turned off in this process: %s",
						edata->message)));
		FreeErrorData(edata);
		pwet_reconcile_failed = true;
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

	if (pwet_registered)
		pwet_set_tag(newval == PWET_CAPTURE_OFF ?
					 PWET_LEVEL_OFF : PWET_LEVEL_STATS);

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
								  pwet_enable_attempted);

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
					RegisterXactCallback(pwet_xact_callback, NULL);
					pwet_xact_registered = true;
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
 * Transaction callback, registered while capture is on.  It completes a
 * pending reconcile at the last point before commit where interrupts are not
 * yet held, and, with drain_at_idle, asks for an early drain through the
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

	if (pwet_registered && wait_event_report_state.buf != NULL &&
		!pwet_in_callback)
		pgstat_drain_wait_events();

	pwet_apply_pending_reset();
	pwet_reconcile_if_pending();
}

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
					 int64 *histogram_data)
{
	Datum		values[10];
	bool		nulls[10] = {0};
	const char *event_type;
	const char *event_name;
	int			i;

	event_type = pgstat_get_wait_event_type(wait_event_info);
	event_name = pgstat_get_wait_event(wait_event_info);
	if (event_type == NULL || event_name == NULL)
		return;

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
										 entry, histogram, histogram_data);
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
									 entry, histogram, histogram_data);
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

/* pg_wait_event_tracing_hooks_installed(): any statement hook in this process? */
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
 * on a private payload, and the time per record is returned twice:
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
pwet_bench_fill_fixed(WaitEventRecord *recs, int n)
{
	for (int i = 0; i < n; i++)
	{
		int			ev = (i * 7) % 4;

		if (i % 4 == 3)
			recs[i].wait_event_info = PG_WAIT_LWLOCK | (uint32) (1 + (i / 4) % 32);
		else
			recs[i].wait_event_info =
				pwet_bench_classes[i % lengthof(pwet_bench_classes)] | (uint32) ev;
		recs[i].context = PWET_TAG(PWET_LEVEL_STATS);
		recs[i].duration_ns = INT64CONST(1) << (7 + (i * 7) % 18);
		recs[i].end_ns = i;
	}
}

static void
pwet_bench_fill_random(WaitEventRecord *recs, int n, pg_prng_state *prng)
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
		recs[i].context = PWET_TAG(PWET_LEVEL_STATS);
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

Datum
pg_wait_event_tracing_bench_drain(PG_FUNCTION_ARGS)
{
	int			n = PG_GETARG_INT32(0);
	int			k = PG_ARGISNULL(1) ? 200 : PG_GETARG_INT32(1);
	WaitEventRecord *fixed;
	WaitEventRecord *random_recs;
	PwetStats  *priv;
	PwetStats  *saved_stats = pwet_my_stats;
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
	if (pwet_ctl == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pg_wait_event_tracing is not loaded")));

	fixed = palloc(mul_size(n, sizeof(WaitEventRecord)));
	pwet_bench_fill_fixed(fixed, n);

	random_recs = palloc(mul_size(mul_size(n, PWET_BENCH_BATCHES),
								  sizeof(WaitEventRecord)));
	pg_prng_seed(&prng, UINT64CONST(0x5EED5EED));
	for (int b = 0; b < PWET_BENCH_BATCHES; b++)
		pwet_bench_fill_random(random_recs + (size_t) b * n, n, &prng);

	priv = palloc0(pwet_stats_payload_size(pwet_max_tranches));
	pg_atomic_init_u32(&priv->struct_seq, 0);
	pwet_stats_reinit(priv, pwet_max_tranches);

	PG_TRY();
	{
		pwet_my_stats = priv;
		pwet_identity_set = false;	/* do not publish the benchmark's counters */
		pwet_forced_off = false;
		pwet_level = PWET_CAPTURE_STATS;
		pwet_last_reset_generation = pg_atomic_read_u32(&pwet_ctl[MyProcNumber].reset_generation);

		fixed_ns = pwet_bench_time(fixed, 1, n, k);
		random_ns = pwet_bench_time(random_recs, PWET_BENCH_BATCHES, n, k);
	}
	PG_FINALLY();
	{
		pwet_my_stats = saved_stats;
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
	pfree(fixed);
	pfree(random_recs);

	values[0] = Float8GetDatum(fixed_ns);
	values[1] = Float8GetDatum(random_ns);
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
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
							NULL,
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
	 * Declared now, used by the trace level: the capacity of the local wait
	 * event buffer of a tracing process.
	 */
	DefineCustomIntVariable("pg_wait_event_tracing.trace_buffer_records",
							"Records in the local wait event buffer at the trace level.",
							NULL,
							&pwet_trace_buffer_records,
							WAIT_EVENT_BUF_DEFAULT_CAP,
							WAIT_EVENT_BUF_MIN_CAP,
							WAIT_EVENT_BUF_MAX_CAP,
							PGC_SIGHUP,
							GUC_NOT_IN_SAMPLE,
							NULL,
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
PG_FUNCTION_INFO_V1(pwet_test_kind_registered);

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

#endif							/* USE_ASSERT_CHECKING */
