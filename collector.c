/*
 * collector.c
 *		Collector of wait event history and profile.
 *
 * Copyright (c) 2015-2025, Postgres Professional
 *
 * IDENTIFICATION
 *	  contrib/pg_wait_sampling/pg_wait_sampling.c
 */
#include "postgres.h"

#include <signal.h>

#include "compat.h"
#include "miscadmin.h"
#include "pg_wait_sampling.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lock.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/procsignal.h"
#include "storage/shm_mq.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/resowner.h"
#include "utils/timestamp.h"

typedef struct
{
	int			pid;
	uint32	   *events;
	int			nevents;
	int			maxevents;

	/*
	 * Entries updated by the previous sample of this slot. Most backends keep
	 * waiting on the same event, so we can usually avoid the hash lookups.
	 * Must be cleared whenever the entries are removed.
	 */
	InstanceItem *instance_item;
	PidItem    *pid_item;
} ProcSlotTracker;

static volatile sig_atomic_t shutdown_requested = false;

static void handle_sigterm(SIGNAL_ARGS);

/*
 * Register background worker for collecting waits history.
 */
void
pgws_register_wait_collector(void)
{
	BackgroundWorker worker;

	/* Set up background worker parameters */
	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS;
	worker.bgw_start_time = BgWorkerStart_ConsistentState;
	worker.bgw_restart_time = 1;
	worker.bgw_notify_pid = 0;
	snprintf(worker.bgw_library_name, BGW_MAXLEN, "pg_wait_sampling");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, CppAsString(pgws_collector_main));
	snprintf(worker.bgw_name, BGW_MAXLEN, "pg_wait_sampling collector");
	worker.bgw_main_arg = (Datum) 0;
	RegisterBackgroundWorker(&worker);
}

/*
 * Allocate memory for waits history.
 */
static void
alloc_history(History *observations, int count)
{
	observations->items = (HistoryItem *) palloc0(sizeof(HistoryItem) * count);
	observations->index = 0;
	observations->count = count;
	observations->wraparound = false;
}

/*
 * Reallocate memory for changed number of history items.
 */
static void
realloc_history(History *observations, int count)
{
	HistoryItem *newitems;
	int			copyCount,
				i,
				j;

	/* Allocate new array for history */
	newitems = (HistoryItem *) palloc0(sizeof(HistoryItem) * count);

	/* Copy entries from old array to the new */
	if (observations->wraparound)
		copyCount = observations->count;
	else
		copyCount = observations->index;

	copyCount = Min(copyCount, count);

	i = 0;
	if (observations->wraparound)
		j = observations->index + 1;
	else
		j = 0;
	while (i < copyCount)
	{
		if (j >= observations->count)
			j = 0;
		memcpy(&newitems[i], &observations->items[j], sizeof(HistoryItem));
		i++;
		j++;
	}

	/* Switch to new history array */
	pfree(observations->items);
	observations->items = newitems;
	observations->index = copyCount;
	observations->count = count;
	observations->wraparound = false;
}

static void
handle_sigterm(SIGNAL_ARGS)
{
	int			save_errno = errno;

	shutdown_requested = true;
	if (MyProc)
		SetLatch(&MyProc->procLatch);
	errno = save_errno;
}

/*
 * Get next item of history with rotation.
 */
static HistoryItem *
get_next_observation(History *observations)
{
	HistoryItem *result;

	/* Check for wraparound */
	if (observations->index >= observations->count)
	{
		observations->index = 0;
		observations->wraparound = true;
	}
	result = &observations->items[observations->index];
	observations->index++;
	return result;
}

/*
 * Record a newly observed wait_event_info for an active PGPROC slot so all of
 * its pid_hash entries can be removed in O(events) when the backend exits.
 */
static void
record_slot_event(ProcSlotTracker *slot, int pid, uint32 wait_event_info,
				  MemoryContext ctx)
{
	slot->pid = pid;
	if (slot->nevents >= slot->maxevents)
	{
		int			new_max = (slot->maxevents == 0) ? 16 : slot->maxevents * 2;

		if (slot->events == NULL)
			slot->events = (uint32 *) MemoryContextAlloc(ctx,
														 sizeof(uint32) * new_max);
		else
			slot->events = (uint32 *) repalloc(slot->events,
											   sizeof(uint32) * new_max);
		slot->maxevents = new_max;
	}
	slot->events[slot->nevents++] = wait_event_info;
}

/*
 * Remove all pid_hash entries belonging to the PID previously tracked in slot.
 */
static void
evict_slot_pid(HTAB *pid_hash, ProcSlotTracker *slot)
{
	int			k;

	/* The cached entry is about to be removed */
	slot->pid_item = NULL;

	if (slot->pid == 0)
		return;

	for (k = 0; k < slot->nevents; k++)
	{
		PidKey		key;

		key.pid = slot->pid;
		key.wait_event_info = slot->events[k];
		hash_search(pid_hash, &key, HASH_REMOVE, NULL);
	}

	slot->pid = 0;
	slot->nevents = 0;
}

/*
 * Evict any PIDs whose PGPROC slot has disconnected or been reused by another
 * backend. Caller must hold ProcArrayLock (at least LW_SHARED).
 */
static void
prune_disconnected_pids(HTAB *pid_hash, ProcSlotTracker *slots)
{
	int			i;

	/* Nothing to evict, e.g. when collect_pid is disabled */
	if (hash_get_num_entries(pid_hash) == 0)
		return;

	for (i = 0; i < ProcGlobal->allProcCount; i++)
	{
		PGPROC	   *proc = &ProcGlobal->allProcs[i];
		bool		proc_alive = (proc->pid != 0 && proc->procLatch.owner_pid != 0);

		if (slots[i].pid != 0 && (!proc_alive || slots[i].pid != proc->pid))
			evict_slot_pid(pid_hash, &slots[i]);
	}
}

/*
 * Reset all per-slot event trackers when pid_hash is cleared.
 */
static void
reset_slot_trackers(ProcSlotTracker *slots)
{
	int			i;

	for (i = 0; i < ProcGlobal->allProcCount; i++)
	{
		slots[i].pid = 0;
		slots[i].nevents = 0;
		slots[i].pid_item = NULL;
	}
}

/*
 * Forget cached instance_hash entries when instance_hash is cleared.
 */
static void
reset_slot_instance_items(ProcSlotTracker *slots)
{
	int			i;

	for (i = 0; i < ProcGlobal->allProcCount; i++)
		slots[i].instance_item = NULL;
}

/*
 * Read current waits from backends and write them to history array
 * and/or profile, instance, and pid hash tables.
 *
 * sample_period_ms is the time covered by this profile sample. It is more than
 * one profile_period when the collector was late and some samples were skipped.
 */
static void
probe_waits(History *observations, HTAB *profile_hash,
			HTAB *instance_hash, HTAB *pid_hash,
			ProcSlotTracker *slots, MemoryContext collector_context,
			bool write_history, bool write_profile, bool profile_pid,
			uint64 sample_period_ms)
{
	int			i,
				newSize;
	bool		write_instance = write_profile && pgws_collectInstance;
	bool		write_pid = write_profile && pgws_collectPid;
	TimestampTz ts = GetCurrentTimestamp();

	/* Realloc waits history if needed */
	newSize = pgws_historySize;
	if (observations->count != newSize)
		realloc_history(observations, newSize);

	/* Iterate PGPROCs under shared lock */
	LWLockAcquire(ProcArrayLock, LW_SHARED);

	/* Evict exited or replaced PIDs before recording new samples */
	prune_disconnected_pids(pid_hash, slots);

	for (i = 0; i < ProcGlobal->allProcCount; i++)
	{
		HistoryItem item,
				   *observation;
		PGPROC	   *proc = &ProcGlobal->allProcs[i];

		if (!pgws_should_sample_proc(proc, &item.pid, &item.wait_event_info))
			continue;

		if (pgws_profileQueries)
			item.queryId = pgws_proc_queryids[i];
		else
			item.queryId = 0;

		item.ts = ts;

		/* Write to the history if needed */
		if (write_history)
		{
			observation = get_next_observation(observations);
			*observation = item;
		}

		/* Write to the profile if needed */
		if (write_profile)
		{
			ProfileItem *profileItem;
			bool		found;
			HistoryItem profileKey = item;

			if (!profile_pid)
				profileKey.pid = 0;

			profileItem = (ProfileItem *) hash_search(profile_hash, &profileKey,
													  HASH_ENTER, &found);
			if (found)
				profileItem->count++;
			else
				profileItem->count = 1;
		}

		/* Write to aggregated instance-level hash if enabled */
		if (write_instance)
		{
			InstanceItem *instItem = slots[i].instance_item;
			bool		found = true;

			/* Look the entry up only if the wait event has changed */
			if (instItem == NULL ||
				instItem->wait_event_info != item.wait_event_info)
			{
				instItem = (InstanceItem *) hash_search(instance_hash,
														&item.wait_event_info,
														HASH_ENTER, &found);
				slots[i].instance_item = instItem;
			}

			if (found)
			{
				instItem->count++;
				instItem->est_wait_time_ms += sample_period_ms;
			}
			else
			{
				instItem->padding = 0;
				instItem->count = 1;
				instItem->est_wait_time_ms = sample_period_ms;
			}
		}

		/* Write to aggregated pid-level hash if enabled */
		if (write_pid)
		{
			PidItem	   *pidItem = slots[i].pid_item;
			bool		found = true;

			/* Look the entry up only if the pid or wait event has changed */
			if (pidItem == NULL ||
				pidItem->key.pid != item.pid ||
				pidItem->key.wait_event_info != item.wait_event_info)
			{
				PidKey		pidKey;

				pidKey.pid = item.pid;
				pidKey.wait_event_info = item.wait_event_info;

				pidItem = (PidItem *) hash_search(pid_hash, &pidKey,
												  HASH_ENTER, &found);
			}

			if (found)
			{
				pidItem->count++;
				pidItem->est_wait_time_ms += sample_period_ms;
			}
			else
			{
				pidItem->count = 1;
				pidItem->est_wait_time_ms = sample_period_ms;

				/*
				 * The slot could have been reused since the pruning above, as
				 * process startup doesn't take ProcArrayLock. Evict the old
				 * pid now, otherwise we would lose track of its entries.
				 */
				if (slots[i].pid != 0 && slots[i].pid != item.pid)
					evict_slot_pid(pid_hash, &slots[i]);
				record_slot_event(&slots[i], item.pid, item.wait_event_info,
								  collector_context);
			}

			/* Set it last, as evict_slot_pid() above clears it */
			slots[i].pid_item = pidItem;
		}
	}
	LWLockRelease(ProcArrayLock);
}

/*
 * Send waits history to shared memory queue.
 */
static void
send_history(History *observations, shm_mq_handle *mqh)
{
	Size		count,
				i;
	shm_mq_result mq_result;

	if (observations->wraparound)
		count = observations->count;
	else
		count = observations->index;

	/* Send array size first since receive_array expects this */
	mq_result = shm_mq_send_compat(mqh, sizeof(count), &count, false,
								   (count == 0));
	if (mq_result == SHM_MQ_DETACHED)
	{
		ereport(WARNING,
				(errmsg("pg_wait_sampling collector: "
						"receiver of message queue has been detached")));
		return;
	}
	for (i = 0; i < count; i++)
	{
		mq_result = shm_mq_send_compat(mqh,
									   sizeof(HistoryItem),
									   &observations->items[i],
									   false,
									   (i + 1 == count));
		if (mq_result == SHM_MQ_DETACHED)
		{
			ereport(WARNING,
					(errmsg("pg_wait_sampling collector: "
							"receiver of message queue has been detached")));
			return;
		}
	}
}

/*
 * Send all entries of a hash table to shared memory queue.
 */
static void
send_htab(HTAB *htab, Size item_size, shm_mq_handle *mqh)
{
	HASH_SEQ_STATUS scan_status;
	void	   *item;
	Size		count = hash_get_num_entries(htab);
	Size		sent = 0;
	shm_mq_result mq_result;

	/* Send array size first since receive_array expects this */
	mq_result = shm_mq_send_compat(mqh, sizeof(count), &count, false,
								   (count == 0));
	if (mq_result == SHM_MQ_DETACHED)
	{
		ereport(WARNING,
				(errmsg("pg_wait_sampling collector: "
						"receiver of message queue has been detached")));
		return;
	}

	if (count == 0)
		return;

	hash_seq_init(&scan_status, htab);
	while ((item = hash_seq_search(&scan_status)) != NULL)
	{
		sent++;
		mq_result = shm_mq_send_compat(mqh, item_size, item, false,
									   (sent == count));
		if (mq_result == SHM_MQ_DETACHED)
		{
			hash_seq_term(&scan_status);
			ereport(WARNING,
					(errmsg("pg_wait_sampling collector: "
							"receiver of message queue has been detached")));
			return;
		}
	}
}

/*
 * Acknowledge a reset request by sending a zero-element response.
 */
static void
send_empty(shm_mq_handle *mqh)
{
	Size		count = 0;
	shm_mq_result mq_result;

	mq_result = shm_mq_send_compat(mqh, sizeof(count), &count, false, true);
	if (mq_result == SHM_MQ_DETACHED)
	{
		ereport(WARNING,
				(errmsg("pg_wait_sampling collector: "
						"receiver of message queue has been detached")));
	}
}

/*
 * Make hash table for wait profile.
 */
static HTAB *
make_profile_hash(void)
{
	HASHCTL		hash_ctl;

	memset(&hash_ctl, 0, sizeof(hash_ctl));
	if (pgws_profileQueries)
		hash_ctl.keysize = offsetof(ProfileItem, count);
	else
		hash_ctl.keysize = offsetof(ProfileItem, queryId);

	hash_ctl.entrysize = sizeof(ProfileItem);
	return hash_create("Waits profile hash", 1024, &hash_ctl,
					   HASH_ELEM | HASH_BLOBS);
}

/*
 * Make hash table for aggregated instance-level waits.
 */
static HTAB *
make_instance_hash(void)
{
	HASHCTL		hash_ctl;

	memset(&hash_ctl, 0, sizeof(hash_ctl));
	hash_ctl.keysize = sizeof(uint32);
	hash_ctl.entrysize = sizeof(InstanceItem);
	return hash_create("Waits instance hash", 256, &hash_ctl,
					   HASH_ELEM | HASH_BLOBS);
}

/*
 * Make hash table for aggregated per-pid waits.
 */
static HTAB *
make_pid_hash(void)
{
	HASHCTL		hash_ctl;

	memset(&hash_ctl, 0, sizeof(hash_ctl));
	hash_ctl.keysize = sizeof(PidKey);
	hash_ctl.entrysize = sizeof(PidItem);
	return hash_create("Waits pid hash", 1024, &hash_ctl,
					   HASH_ELEM | HASH_BLOBS);
}

/*
 * Delta between two timestamps in milliseconds.
 * Also save microsecs to calculate rounding
 */
static int64
millisecs_diff(TimestampTz tz1, TimestampTz tz2, int *microsecs)
{
	long	secs;

	TimestampDifference(tz1, tz2, &secs, microsecs);

	return secs * 1000 + *microsecs / 1000;
}

/*
 * Calculate time (in milliseconds) between two samples considering leftovers
 */
static void
calculate_elapsed(int64 *elapsed, int64 *leftovers,
				  TimestampTz start, TimestampTz end)
{
	int			microsecs = 0;

	*elapsed += millisecs_diff(start, end, &microsecs);
	*leftovers += microsecs % 1000;

	/* If leftovers are at least 1 microsecond */
	if (*leftovers >= 1000)
	{
		*elapsed += *leftovers / 1000;
		*leftovers %= 1000;
	}
}

/*
 * Main routine of wait history collector.
 */
void
pgws_collector_main(Datum main_arg)
{
	HTAB	   *profile_hash = NULL;
	HTAB	   *instance_hash = NULL;
	HTAB	   *pid_hash = NULL;
	ProcSlotTracker *slots = NULL;
	History		observations;
	MemoryContext old_context,
				collector_context;
	TimestampTz current_ts,
				previous_ts;
	/* in microsecs */
	int64		rounding_leftovers_history = 0,
				rounding_leftovers_profile = 0;
	int64		time_elapsed_history = 0,
				time_elapsed_profile = 0;

	/*
	 * Establish signal handlers.
	 *
	 * We want to respond to the ProcSignal notifications.  This is done in
	 * the upstream provided procsignal_sigusr1_handler, which is
	 * automatically used if a bgworker connects to a database.  But since our
	 * worker doesn't connect to any database even though it calls
	 * InitPostgres, which will still initializze a new backend and thus
	 * partitipate to the ProcSignal infrastructure.
	 */
	pqsignal(SIGTERM, handle_sigterm);
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGUSR1, procsignal_sigusr1_handler);
	BackgroundWorkerUnblockSignals();
	InitPostgresCompat(NULL, InvalidOid, NULL, InvalidOid, 0, NULL);
	SetProcessingMode(NormalProcessing);

	/* Make pg_wait_sampling recognisable in pg_stat_activity */
	pgstat_report_appname("pg_wait_sampling collector");

	profile_hash = make_profile_hash();
	instance_hash = make_instance_hash();
	pid_hash = make_pid_hash();
	pgws_collector_hdr->latch = &MyProc->procLatch;

	CurrentResourceOwner = ResourceOwnerCreate(NULL, "pg_wait_sampling collector");
	collector_context = AllocSetContextCreate(TopMemoryContext,
											  "pg_wait_sampling context", ALLOCSET_DEFAULT_SIZES);
	old_context = MemoryContextSwitchTo(collector_context);
	alloc_history(&observations, pgws_historySize);
	slots = (ProcSlotTracker *) palloc0(sizeof(ProcSlotTracker) * ProcGlobal->allProcCount);
	MemoryContextSwitchTo(old_context);

	ereport(LOG, (errmsg("pg_wait_sampling collector started")));

	/* Start counting time for history and profile samples */
	current_ts = GetCurrentTimestamp();

	while (1)
	{
		int			rc;
		shm_mq_handle *mqh;
		bool		write_history,
					write_profile;
		int			time_to_sleep;

		/* We need an explicit call for at least ProcSignal notifications. */
		CHECK_FOR_INTERRUPTS();

		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);

			/* Don't keep showing stale data once collection is disabled */
			if (!pgws_collectInstance && hash_get_num_entries(instance_hash) > 0)
			{
				hash_destroy(instance_hash);
				instance_hash = make_instance_hash();
				reset_slot_instance_items(slots);
			}
			if (!pgws_collectPid && hash_get_num_entries(pid_hash) > 0)
			{
				hash_destroy(pid_hash);
				pid_hash = make_pid_hash();
				reset_slot_trackers(slots);
			}
		}

		/* Calculate time to next sample for history or profile */
		previous_ts = current_ts;
		current_ts = GetCurrentTimestamp();

		calculate_elapsed(&time_elapsed_history, &rounding_leftovers_history,
						  previous_ts, current_ts);
		calculate_elapsed(&time_elapsed_profile, &rounding_leftovers_profile,
						  previous_ts, current_ts);

		write_history = (time_elapsed_history >= (int64) pgws_historyPeriod);
		write_profile = (time_elapsed_profile >= (int64) pgws_profilePeriod);

		if (write_history || write_profile)
		{
			/* Whole profile periods elapsed since the last profile sample */
			uint64		sample_period_ms = time_elapsed_profile -
				time_elapsed_profile % pgws_profilePeriod;

			probe_waits(&observations, profile_hash,
						instance_hash, pid_hash,
						slots, collector_context,
						write_history, write_profile, pgws_profilePid,
						sample_period_ms);
			if (write_history)
			{
				while (time_elapsed_history >= pgws_historyPeriod)
				{
					/*
					 * Normally, this will happen only once, but if processor
					 * is working overtime, time_elapsed could mount up.
					 * We deliberately skip some samplings (well, we don't force
					 * additional ones) in such case
					 */
					time_elapsed_history -= pgws_historyPeriod;
				}
			}
			if (write_profile)
			{
				while (time_elapsed_profile >= pgws_profilePeriod)
				{
					/*
					 * Normally, this will happen only once, but if processor
					 * is working overtime, time_elapsed could mount up.
					 * We deliberately skip some samplings (well, we don't force
					 * additional ones) in such case
					 */
					time_elapsed_profile -= pgws_profilePeriod;
				}
			}
		}

		/* Calculate how much time we have to sleep until any next sampling */
		time_to_sleep = Min(pgws_historyPeriod - (int) time_elapsed_history,
							pgws_profilePeriod - (int) time_elapsed_profile);

		if (time_to_sleep < 0)
			time_to_sleep = 0;

		/* Shutdown if requested */
		if (shutdown_requested)
			break;

		/*
		 * Wait until next sample time or request to do something through
		 * shared memory.
		 */
		rc = WaitLatch(&MyProc->procLatch, WL_LATCH_SET | WL_TIMEOUT | WL_POSTMASTER_DEATH,
					    time_to_sleep, PG_WAIT_EXTENSION);

		if (rc & WL_POSTMASTER_DEATH)
			proc_exit(1);

		ResetLatch(&MyProc->procLatch);

		/* Handle request if any */
		if (pgws_collector_hdr->request != NO_REQUEST)
		{
			LOCKTAG		tag;
			SHMRequest	request;
			shm_mq_result mq_result;

			pgws_init_lock_tag(&tag, PGWS_COLLECTOR_LOCK);

			LockAcquire(&tag, ExclusiveLock, false, false);
			request = pgws_collector_hdr->request;
			pgws_collector_hdr->request = NO_REQUEST;

			shm_mq_set_sender(pgws_collector_mq, MyProc);
			mqh = shm_mq_attach(pgws_collector_mq, NULL, NULL);
			mq_result = shm_mq_wait_for_attach(mqh);
			switch (mq_result)
			{
				case SHM_MQ_SUCCESS:
					switch (request)
					{
						case HISTORY_REQUEST:
							send_history(&observations, mqh);
							break;
						case PROFILE_REQUEST:
							send_htab(profile_hash, sizeof(ProfileItem), mqh);
							break;
						case INSTANCE_REQUEST:
							send_htab(instance_hash, sizeof(InstanceItem), mqh);
							break;
						case PID_REQUEST:
							LWLockAcquire(ProcArrayLock, LW_SHARED);
							prune_disconnected_pids(pid_hash, slots);
							LWLockRelease(ProcArrayLock);
							send_htab(pid_hash, sizeof(PidItem), mqh);
							break;
						case PROFILE_RESET:
							hash_destroy(profile_hash);
							profile_hash = make_profile_hash();
							send_empty(mqh);
							break;
						case INSTANCE_RESET:
							hash_destroy(instance_hash);
							instance_hash = make_instance_hash();
							reset_slot_instance_items(slots);
							send_empty(mqh);
							break;
						case PID_RESET:
							hash_destroy(pid_hash);
							pid_hash = make_pid_hash();
							reset_slot_trackers(slots);
							send_empty(mqh);
							break;
						default:
							Assert(false);
					}
					break;
				case SHM_MQ_DETACHED:
					ereport(WARNING,
							(errmsg("pg_wait_sampling collector: "
									"receiver of message queue have been "
									"detached")));
					break;
				default:
					Assert(false);
			}
			shm_mq_detach(mqh);
			LockRelease(&tag, ExclusiveLock, false);
		}
	}

	MemoryContextReset(collector_context);

	ereport(LOG, (errmsg("pg_wait_sampling collector shutting down")));
	/*
	 * We want collector to be active until postmaster's shutdown
	 * so to be restarted we have to exit with 1
	 */
	proc_exit(1);
}
