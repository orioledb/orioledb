/*-------------------------------------------------------------------------
 *
 * stopevent.c
 *     Auxiliary infrastructure for automated testing of concurrency issues.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *   contrib/orioledb/src/utils/stopevent.c
 *
 *-------------------------------------------------------------------------
 */
#include "c.h"
#include "postgres.h"

#include "orioledb.h"

#include "utils/stopevent.h"

#include "commands/dbcommands.h"
#include "catalog/indices.h"
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "recovery/recovery.h"
#include "storage/condition_variable.h"
#include "storage/proclist.h"
#include "storage/shmem.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/jsonpath.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/stopevents_data.h"
#include "workers/interrupt.h"
#include "varatt.h"

#define QUERY_BUFFER_SIZE 1024

#define STOP_EVENT_FLAG_RECOVERY_WORKERS_RUNNING (1)

typedef struct
{
	char		condition[QUERY_BUFFER_SIZE];
	bool		enabled;
	int			nWaiters;
	uint32		flags;
	slock_t		lock;
	ConditionVariable cv;
} StopEvent;

static StopEvent *stopevents = NULL;

bool		enable_stopevents = false;
bool		trace_stopevents = false;
MemoryContext stopevents_cxt = NULL;

PG_FUNCTION_INFO_V1(pg_stopevent_set);
PG_FUNCTION_INFO_V1(pg_stopevent_reset);
PG_FUNCTION_INFO_V1(pg_stopevents);

Size
StopEventShmemSize(void)
{
	Size		size;

	size = mul_size(STOPEVENTS_COUNT, sizeof(StopEvent));
	return size;
}

void
StopEventShmemInit(Pointer ptr, bool found)
{
	stopevents = (StopEvent *) ptr;

	if (!found)
	{
		int			i;

		for (i = 0; i < STOPEVENTS_COUNT; i++)
		{
			SpinLockInit(&stopevents[i].lock);
			stopevents[i].enabled = false;
			stopevents[i].nWaiters = 0;
			ConditionVariableInit(&stopevents[i].cv);
		}
	}
}

static StopEvent *
find_stop_event(text *name)
{
	int			i;
	char	   *name_data = VARDATA_ANY(name);
	int			len = VARSIZE_ANY_EXHDR(name);

	for (i = 0; i < STOPEVENTS_COUNT; i++)
	{
		if (strlen(stopeventnames[i]) == len &&
			memcmp(name_data, stopeventnames[i], len) == 0)
			return &stopevents[i];
	}

	elog(ERROR, "unknown stop event: \"%s\"", text_to_cstring(name));
	return NULL;
}

Datum
pg_stopevent_set(PG_FUNCTION_ARGS)
{
	text	   *event_name = PG_GETARG_TEXT_PP(0);
	JsonPath   *condition = PG_GETARG_JSONPATH_P(1);
	StopEvent  *event;
	uint32		flags = 0;

	if (PG_NARGS() >= 3)
	{
		text	   *flagsText = PG_GETARG_TEXT_PP(2);
		char	   *p,
				   *end = VARDATA_ANY(flagsText) + VARSIZE_ANY_EXHDR(flagsText);

		for (p = VARDATA_ANY(flagsText); p < end; p++)
		{
			if (*p == 'r')
				flags |= STOP_EVENT_FLAG_RECOVERY_WORKERS_RUNNING;
			else
				elog(ERROR, "wrong stopevent flag");
		}
	}

	event = find_stop_event(event_name);

	if (VARSIZE_ANY(condition) > QUERY_BUFFER_SIZE)
		elog(ERROR, "jsonpath condition is too long");

	SpinLockAcquire(&event->lock);
	event->enabled = true;
	event->flags = flags;
	memcpy(&event->condition, condition, VARSIZE_ANY(condition));
	SpinLockRelease(&event->lock);

	ConditionVariableBroadcast(&event->cv);

	PG_FREE_IF_COPY(condition, 1);
	PG_RETURN_VOID();
}

Datum
pg_stopevent_reset(PG_FUNCTION_ARGS)
{
	text	   *event_name = PG_GETARG_TEXT_PP(0);
	StopEvent  *event;
	bool		result = false;

	event = find_stop_event(event_name);

	SpinLockAcquire(&event->lock);

	result = (event->nWaiters > 0);
	event->enabled = false;
	SpinLockRelease(&event->lock);

	ConditionVariableBroadcast(&event->cv);

	PG_RETURN_BOOL(result);
}

Datum
pg_stopevents(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	bool		randomAccess;
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	MemoryContext oldcontext;
	AttrNumber	attnum;
	int			i;

	/* The tupdesc and tuplestore must be created in ecxt_per_query_memory */
	oldcontext = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);

	tupdesc = CreateTemplateTupleDesc(3);
	attnum = (AttrNumber) 1;
	TupleDescInitEntry(tupdesc, attnum, "stopevent", TEXTOID, -1, 0);
	attnum++;
	TupleDescInitEntry(tupdesc, attnum, "condition", JSONPATHOID, -1, 0);
	attnum++;
	TupleDescInitEntry(tupdesc, attnum, "waiters", INT4ARRAYOID, -1, 0);

	randomAccess = (rsinfo->allowedModes & SFRM_Materialize_Random) != 0;
	tupstore = tuplestore_begin_heap(randomAccess, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;

	MemoryContextSwitchTo(oldcontext);

	for (i = 0; i < STOPEVENTS_COUNT; i++)
	{
		Datum		values[3];
		bool		nulls[3] = {false, false, false};
		StopEvent  *event = &stopevents[i];
		proclist_mutable_iter iter;
		List	   *waiters = NIL;
		Datum	   *elems;
		ListCell   *lc;
		int			j;
		char		local_condition[QUERY_BUFFER_SIZE];

		SpinLockAcquire(&event->lock);
		if (!event->enabled)
		{
			SpinLockRelease(&event->lock);
			continue;
		}
		ASAN_UNPOISON_MEMORY_REGION(local_condition, QUERY_BUFFER_SIZE);
		memcpy(local_condition, event->condition,
			   VARSIZE_ANY(&event->condition));
		SpinLockRelease(&event->lock);

		values[0] = PointerGetDatum(cstring_to_text(stopeventnames[i]));
		values[1] = PointerGetDatum(local_condition);

		SpinLockAcquire(&event->cv.mutex);
		proclist_foreach_modify(iter, &event->cv.wakeup, cvWaitLink)
		{
			PGPROC	   *waiter = GetPGProcByNumber(iter.cur);

			waiters = lappend_int(waiters, waiter->pid);
		}
		SpinLockRelease(&event->cv.mutex);

		elems = (Datum *) palloc(sizeof(Datum) * list_length(waiters));
		j = 0;
		foreach(lc, waiters)
		{
			elems[j] = Int32GetDatum(lfirst_int(lc));
			j++;
		}
		values[2] = PointerGetDatum(construct_array(elems, list_length(waiters), INT4OID, 4, true, 'i'));

		tuplestore_putvalues(tupstore, tupdesc, values, nulls);
	}
	PG_RETURN_VOID();
}

/* No existing callers */
bool
pid_is_waiting_for_stopevent(int pid)
{
	int			i;

	for (i = 0; i < STOPEVENTS_COUNT; i++)
	{
		StopEvent  *event = &stopevents[i];
		proclist_mutable_iter iter;

		SpinLockAcquire(&event->lock);
		if (!event->enabled)
		{
			SpinLockRelease(&event->lock);
			continue;
		}

		SpinLockAcquire(&event->cv.mutex);
		proclist_foreach_modify(iter, &event->cv.wakeup, cvWaitLink)
		{
			PGPROC	   *waiter = GetPGProcByNumber(iter.cur);

			if (waiter->pid == pid)
			{
				SpinLockRelease(&event->cv.mutex);
				SpinLockRelease(&event->lock);
				return true;
			}
		}
		SpinLockRelease(&event->cv.mutex);
		SpinLockRelease(&event->lock);
	}
	return false;
}

static Jsonb *
make_process_params(void)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;
	const char *beType = NULL;
	BackendType bt;

	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	/*
	 * MyBEEntry is only set up by pgstat, which is skipped by background
	 * workers registered without BGWORKER_BACKEND_DATABASE_CONNECTION (such
	 * as the orioledb recovery workers).  Fall back to the
	 * postmaster-supplied MyBackendType global so stopevent conditions can
	 * still filter on backendType for those workers.
	 */
	bt = MyBEEntry ? MyBEEntry->st_backendType : MyBackendType;

	if (bt == B_BG_WORKER)
		beType = GetBackgroundWorkerTypeByPid(MyProcPid);
	else
		beType = GetBackendTypeDesc(bt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	jsonb_push_int8_key(&state, "pid", MyProcPid);
	if (beType)
		jsonb_push_string_key(&state, "backendType", beType);
	else
		jsonb_push_null_key(&state, "backendType");
	jsonb_push_string_key(&state, "applicationName", application_name);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

static bool
check_stopevent_condition(StopEvent *event, Jsonb *params)
{
	Datum		res;
	char		local_condition[QUERY_BUFFER_SIZE];
	MemoryContext mctx;

	SpinLockAcquire(&event->lock);
	if (!event->enabled)
	{
		SpinLockRelease(&event->lock);
		return false;
	}
	ASAN_UNPOISON_MEMORY_REGION(local_condition, QUERY_BUFFER_SIZE);
	memcpy(local_condition, event->condition, VARSIZE_ANY(&event->condition));
	SpinLockRelease(&event->lock);

	mctx = MemoryContextSwitchTo(stopevents_cxt);
	res = DirectFunctionCall4(jsonb_path_match,
							  PointerGetDatum(params),
							  PointerGetDatum(local_condition),
							  PointerGetDatum(make_process_params()),
							  BoolGetDatum(false));
	MemoryContextSwitchTo(mctx);

	return DatumGetBool(res);
}

static Jsonb *
make_empty_params(void)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;

	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

static uint32
stop_event_wait_info(void)
{
#if PG_VERSION_NUM >= 170000
	static uint32 cached_wait_info = 0;

	if (cached_wait_info == 0)
		cached_wait_info = WaitEventExtensionNew("StopEvent");
	return cached_wait_info;
#else
	return PG_WAIT_EXTENSION_BLOCKED;
#endif
}

void
handle_stopevent(int event_id, Jsonb *params)
{
	StopEvent  *event = &stopevents[event_id];

	Assert(event_id >= 0 && event_id < STOPEVENTS_COUNT);

	if (!params)
		params = make_empty_params();

	if (event->enabled && check_stopevent_condition(event, params))
	{
		SpinLockAcquire(&event->lock);
		event->nWaiters++;
		SpinLockRelease(&event->lock);
		PG_TRY();
		{
			ConditionVariablePrepareToSleep(&event->cv);
			for (;;)
			{
				if (event->flags & STOP_EVENT_FLAG_RECOVERY_WORKERS_RUNNING)
				{
					if (check_recovery_workers_finished())
						break;
				}

				if (!check_stopevent_condition(event, params))
					break;

				/*
				 * A parked process still has to be able to stop.  SIGTERM to
				 * an orioledb worker or to the startup process sets
				 * ShutdownRequestPending, which CHECK_FOR_INTERRUPTS() knows
				 * nothing about -- o_worker_handle_interrupts() is what acts
				 * on it -- so without this a node cannot shut down while
				 * anything waits here, and pg_ctl waits out its whole
				 * timeout.  Backends are left alone: a parked backend has
				 * always ignored cancellation, and tests rely on it.
				 */
				if (AmStartupProcess() || MyBackendType == B_BG_WORKER)
					o_worker_handle_interrupts();

				ConditionVariableTimedSleep(&event->cv, 1000, stop_event_wait_info());
			}
			ConditionVariableCancelSleep();
		}
		PG_FINALLY();
		{
			SpinLockAcquire(&event->lock);
			event->nWaiters--;
			SpinLockRelease(&event->lock);
		}
		PG_END_TRY();
	}

	if (trace_stopevents)
	{
		char	   *params_string;

		params_string = DatumGetCString(DirectFunctionCall1(jsonb_out, PointerGetDatum(params)));
		elog(LOG, "stop event \"%s\", params \"%s\"",
			 stopeventnames[event_id],
			 params_string);
		pfree(params_string);
	}

	MemoryContextReset(stopevents_cxt);
}

bool
check_stopevent(int event_id, Jsonb *params)
{
	StopEvent  *event = &stopevents[event_id];
	bool		result;

	Assert(event_id >= 0 && event_id < STOPEVENTS_COUNT);

	if (!event->enabled)
		return false;

	/* The caller's params may still be needed for a following STOPEVENT() */
	if (params)
		return check_stopevent_condition(event, params);

	params = make_empty_params();
	result = check_stopevent_condition(event, params);

	/*
	 * Explicitly reset stopevents_ctx as it can outlive the tx context, hence
	 * allocated params can leak
	 */
	MemoryContextReset(stopevents_cxt);

	return result;
}

void
wait_for_stopevent_enabled(int event_id)
{
	StopEvent  *event = &stopevents[event_id];

	Assert(event_id >= 0 && event_id < STOPEVENTS_COUNT);

	if (event->enabled)
		return;

	ConditionVariablePrepareToSleep(&event->cv);
	for (;;)
	{
		if (event->enabled)
			break;
		ConditionVariableSleep(&event->cv, stop_event_wait_info());
	}
	ConditionVariableCancelSleep();
}

void
stopevents_make_cxt(void)
{
	if (!stopevents_cxt)
	{
		stopevents_cxt = AllocSetContextCreate(TopMemoryContext,
											   "StopEventsMemoryContext",
											   ALLOCSET_DEFAULT_SIZES);
		/* Stop events are checked inside critical sections too */
		MemoryContextAllowInCriticalSection(stopevents_cxt, true);
	}
}
