/*-------------------------------------------------------------------------
 *
 * pg_compat.h
 *		Compatibility layer for differences between PostgreSQL major versions.
 *
 * Copyright (c) 2026, Oriole DB Inc.
 * Copyright (c) 2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/utils/pg_compat.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __PG_COMPAT_H__
#define __PG_COMPAT_H__

#include "postgres.h"

#include "access/htup_details.h"
#include "access/tupdesc.h"
#include "storage/lwlock.h"
#include "utils/jsonb.h"
#include "utils/pg_lsn.h"
#if PG_VERSION_NUM >= 190000
#include "nodes/miscnodes.h"
#endif

#if PG_VERSION_NUM >= 190000

/*
 * PostgreSQL 19 redefined Pointer as "void *", while we do byte arithmetic on
 * it.
 */
typedef char *OPointer;
#define Pointer OPointer

/* The tranche name is given at the allocation and shared by all processes */
#define OLWLockNewTrancheId(name) LWLockNewTrancheId(name)
#define LWLockRegisterTranche(id, name) ((void) 0)

/* PostgreSQL 19 hides the parse state and the result in JsonbInState */
static inline JsonbValue *
o_push_jsonb_value(JsonbParseState **state, JsonbIteratorToken seq,
				   JsonbValue *value)
{
	JsonbInState in = {.parseState = *state};

	pushJsonbValue(&in, seq, value);
	*state = in.parseState;
	return in.result;
}
#define pushJsonbValue o_push_jsonb_value

static inline XLogRecPtr
pg_lsn_in_internal(const char *str, bool *have_error)
{
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	XLogRecPtr	result = pg_lsn_in_safe(str, (Node *) &escontext);

	*have_error = escontext.error_occurred;
	return result;
}

#define replorigin_session_origin (replorigin_xact_state.origin)
#define replorigin_session_origin_lsn (replorigin_xact_state.origin_lsn)

#define ODomainHasConstraints(type_id) DomainHasConstraints(type_id, NULL)

#define o_pg_plan_query(query, query_string, cursor_options, params) \
	pg_plan_query(query, query_string, cursor_options, params, NULL)

#define WAIT_EVENT_PAGE_LOCK WAIT_EVENT_BUFFER_EXCLUSIVE

typedef uint32 OTableOptions;
typedef const struct VacuumParams OVacuumParams;
typedef const struct IndexAmRoutine OIndexAmRoutineResult;

#else

#define OLWLockNewTrancheId(name) LWLockNewTrancheId()

typedef RepOriginId ReplOriginId;
#define InvalidReplOriginId InvalidRepOriginId

#define CHECKPOINT_FAST CHECKPOINT_IMMEDIATE

#define TupleDescFinalize(desc) ((void) 0)

#define PG_SIG_DFL SIG_DFL
#define PG_SIG_IGN SIG_IGN

#if defined(__GNUC__) && (defined(__clang__) || __GNUC__ >= 7)
#define pg_fallthrough __attribute__((fallthrough))
#else
#define pg_fallthrough
#endif

#define ODomainHasConstraints(type_id) DomainHasConstraints(type_id)
#define o_pg_plan_query pg_plan_query
#define WalRcvRequestApplyReply WalRcvForceReply

#define WAIT_EVENT_PAGE_LOCK (PG_WAIT_LWLOCK | LWTRANCHE_BUFFER_CONTENT)

/* Names of struct members and types renamed or split in PostgreSQL 19 */
#define waitLink links
#define log_vacuum_min_duration log_min_duration
#define NodeInstrumentation Instrumentation

/* Never passed before PostgreSQL 19, which has ON CONFLICT DO SELECT */
#define TABLE_INSERT_CONFLICT_NO_LOCK 0x0100

typedef int OTableOptions;
typedef struct VacuumParams OVacuumParams;
typedef struct IndexAmRoutine OIndexAmRoutineResult;

#endif

/*
 * Composite datums carry the version of the row type they were formed with.
 * It's a security fix that goes to minor releases, so don't tie it to a major
 * version.
 */
#ifdef VersionedDatumOffsetNumber
#define O_HAVE_ATTR_VERSIONS
#endif

/*
 * heap_form_tuple() makes a composite datum.  Our table descriptors don't know
 * the attribute versions, so turn it into a table row, which isn't versioned.
 */
static inline void
o_heap_tuple_clear_datum(HeapTuple tuple)
{
#ifdef O_HAVE_ATTR_VERSIONS
	HeapTupleHeaderClearDatum(tuple->t_data);
	ItemPointerSetInvalid(&tuple->t_data->t_ctid);
#endif
}

#endif							/* __PG_COMPAT_H__ */
