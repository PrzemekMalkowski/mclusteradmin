// Copyright (C) 2026  Przemysław Malkowski
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License version 3 as
// published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

// Sorts allocation stacks of mongod's heap profile into sub-systems. The rules
// come from mhp (https://github.com/PrzemekMalkowski/mhp, internal/classify).

package main

import "regexp"

type stackRule struct {
	re        *regexp.Regexp
	subsystem string
	area      string
	anywhere  bool // matches any frame of the stack; checked first
}

// Frames that only pass memory on: the allocator, WiredTiger's allocation
// wrappers, C++ containers, BSON buffer growth.
var stackSkip = regexp.MustCompile(`^(malloc|calloc|realloc|free|posix_memalign|aligned_alloc|memalign|mmap|munmap|_Znw|_Zna|_Zdl|_Zda|operator new|operator delete|__libc_|\[unknown|\[anon mmap\]|\[fault|` +
	`tcmalloc::|TCMallocInternal|` +
	`__wt_(calloc|malloc|realloc|realloc_noclear|realloc_aligned|memdup|strndup|strdup|buf_grow_worker|buf_init|buf_set|buf_setstr|buf_fmt|buf_catfmt|buf_extend|scr_alloc_func|buf_grow|calloc_def|malloc_def)\b|__realloc_func|__wt_strndup|` +
	`std::|__gnu_cxx::|absl::(lts_[0-9]+::)?(container_internal|InlinedVector|inlined_vector_internal|node_hash|flat_hash|btree)|boost::container|` +
	`mongo::(_?BufBuilder|BasicBufBuilder|_BufBuilder|SharedBuffer|SharedBufferAllocator|UniqueBuffer|ConstSharedBuffer|BSONObjBuilder|BSONArrayBuilder|BSONObjBuilderBase|BSONObjBuilderValueStream|StringBuilder|StringBuilderImpl|mongoMalloc|mongoRealloc|mongoFree|BSONObj::getOwned|BSONObj::copy|BSONElement::wrap|make_intrusive|RefCountable|SharedBufferFragment))`)

var stackRules = []stackRule{
	// context first: what runs inside a background job or an index build belongs to it wherever it allocates
	{re: regexp.MustCompile(`^mongo::(IndexBuildsCoordinator|MultiIndexBlock|IndexBuildInterceptor|IndexBulkBuilder|.*BulkBuilder|SorterFileStats|index_builds)`), subsystem: "IndexBuilds", anywhere: true},
	{re: regexp.MustCompile(`^(js::|JS_|JS::|mongo::mozjs::|mongo::JSThread|mongo::Scope::|mongo::ScriptEngine)`), subsystem: "JavaScript", anywhere: true},
	{re: regexp.MustCompile(`^mongo::(repl::|ReplicationCoordinator|OplogApplier|OplogFetcher|OplogBuffer|OplogWriter|BackgroundSync|InitialSyncer|RollbackImpl|ReplSetConfig|TopologyCoordinator|ReplicationRecovery|oplog_)`), subsystem: "Replication", anywhere: true},
	{re: regexp.MustCompile(`^mongo::(FTDC|ftdc|.*FTDC)`), subsystem: "Diagnostics", anywhere: true},

	// the nearest frame decides
	{re: regexp.MustCompile(`^(__wt|__wti|__rec_|__evict|__curfile|__curstat|__cursor|__session_|__conn_|__tree_walk|__page_|__split|__btree|__checkpoint|__ckpt|__txn|__log_|__hs_|__block|__blkcache|__schema|__create|__sweep|__capacity|__meta|__cell|__col_|__row_|__bm_|__bt_|__posix|__chunkcache|__live_restore|__prefetch|__ovfl|__inmem|__cache_|__statlog|__verify|__las|__drop|__rename|__truncate|__compact|__backup|__wt_|wiredtiger_)`), subsystem: "WiredTiger"},
	{re: regexp.MustCompile(`(?i)(openssl|ssl_|^SSL|CRYPTO_|EVP_|ossl_|^mongo::(crypto::|SSLManager|.*SSL|.*TLS))`), subsystem: "TLS"},
	{re: regexp.MustCompile(`^mongo::(AuthorizationManager|AuthorizationSession|AuthorizationRouter|auth::|User::|UserCache|SaslServer|.*SASL|.*Sasl|.*SCRAM|scram::|AuthzManager|AuthenticationSession|RoleGraph)`), subsystem: "Auth"},
	{re: regexp.MustCompile(`^mongo::(sharding|ShardingState|CatalogCache|ChunkManager|ShardRegistry|Balancer|MigrationSource|MigrationDestination|MigrationChunkCloner|CollectionShardingRuntime|CollectionShardingState|ShardServer|RangeDeleter|resharding|ReshardingCoordinator|ShardVersion|DatabaseShardingState|ShardingCatalog|.*ShardingRuntime|Grid::|ShardFiltering|ScopedCollectionFilter|ConfigServer|ChunkSplitter)`), subsystem: "Sharding"},
	{re: regexp.MustCompile(`^mongo::(SessionCatalog|TransactionParticipant|TransactionRouter|LogicalSession|.*SessionCache|txn_|RetryableWrites|TxnResources|TransactionResources|SessionTxnRecord|MongoDSessionCatalog|ObservableSession|OperationSessionInfo)`), subsystem: "Sessions & transactions"},
	{re: regexp.MustCompile(`^mongo::(sbe::|stage_builder|PlanExecutor|PlanStage|.*Stage::|CollectionScan|IndexScan|FetchStage|.*Executor::|CanonicalQuery|QueryPlanner|QuerySolution|Pipeline|DocumentSource|Expression|ExpressionContext|Matcher|MatchExpression|.*Accumulator|Sorter|sorter::|Projection|projection_|query_|find_|FindCommon|optimizer::|cost_based|PlanCache|SbePlanCache|plan_cache|PlanYield|PlanRanker|MultiPlanner|CachedPlanner|ClassicRuntimePlanner|ce::|key_string::|ExclusionNode|InclusionNode|ProjectionNode|timeseries::|CursorManager|ClientCursor|ClusterCursor|getMore|RouterExec|AggregationRequest|aggregation_|LiteParsed|DepsTracker|BtreeAccessMethod|SortedDataIndexAccessMethod|IndexAccessMethod|KeyGen|BtreeKeyGenerator|Document|MutableDocument|Value::|RecordId|WorkingSet)`), subsystem: "Query"},
	{re: regexp.MustCompile(`^mongo::(write_ops_exec|write_ops|BatchedCommand|collection_internal|UpdateDriver|update_|UpdateStage|DeleteStage|InsertStage|.*Update::|ModifierNode|UpdateNode|UpdateObjectNode|FieldRef|mutablebson::|DocumentDiff|doc_diff|OpObserver|OplogEntry|.*OpObserver)`), subsystem: "Writes"},
	{re: regexp.MustCompile(`^mongo::(CollectionCatalog|CollectionImpl|Collection::|IndexCatalog|IndexCatalogEntry|IndexDescriptor|DurableCatalog|DatabaseImpl|DatabaseHolder|ViewCatalog|catalog::|CollectionMetadata|CollectionOptions|IndexCatalogImpl|.*CatalogEntry|ConsistentCollection|CollectionPtr|CollectionAcquisition|acquireCollection|shard_role|Lock::|LockManager|LockerImpl|ResourceCatalog)`), subsystem: "Catalog & locks"},
	{re: regexp.MustCompile(`^mongo::(WiredTiger|KVEngine|StorageEngine|RecoveryUnit|RecordStore|SortedDataInterface|KVDropPendingIdentReaper|StorageInterface|Checkpointer|JournalFlusher|.*KVEngine|SnapshotManager|SpillWiredTiger)`), subsystem: "Storage (MongoDB side)"},
	{re: regexp.MustCompile(`^(mongo::transport::|mongo::Message|mongo::SessionWorkflow|mongo::ServiceEntryPoint|mongo::ServiceStateMachine|asio::|mongo::rpc::|mongo::OpMsg|mongo::executor::|mongo::NetworkInterface|mongo::ConnectionPool|mongo::DBClient|mongo::AsyncDBClient|mongo::SessionManager|mongo::Session::|mongo::.*Reactor|mongo::grpc|grpc)`), subsystem: "Network"},
	{re: regexp.MustCompile(`^mongo::(CommandHelpers|.*Cmd[A-Z]|Command::|CommandInvocation|.*Invocation::|ServiceEntryPointCommon|ExecCommandDatabase|.*runCommand|CommandRegistry|OperationContext|CurOp|ServiceContext|Client::|ClientMetadata)`), subsystem: "Commands"},
	{re: regexp.MustCompile(`^mongo::(logv2::|log_|LogDomain|.*ServerStatus|.*serverStatus|Top::|.*StatsCollector|.*Metrics|otel::|.*Diagnostic|ProfileFilter|SlowOp|.*Histogram|TimerStats|Counter64|MetricTree|.*Telemetry|query_stats|QueryStats)|^opentelemetry`), subsystem: "Diagnostics"},
}

var stackAreas = []stackRule{
	// WiredTiger: background work by context, then the nearest frame
	{subsystem: "WiredTiger", area: "eviction & reconciliation", re: regexp.MustCompile(`^(__evict|__wt_evict|__wt_reconcile|__wti_rec|__rec_|__wt_rec_)`), anywhere: true},
	{subsystem: "WiredTiger", area: "checkpoint", re: regexp.MustCompile(`^(__checkpoint|__wt_checkpoint|__wt_txn_checkpoint|__ckpt|__wti_checkpoint)`), anywhere: true},
	{subsystem: "WiredTiger", area: "history store", re: regexp.MustCompile(`^(__wt_hs|__hs_|__wti_hs)`), anywhere: true},
	{subsystem: "WiredTiger", area: "cache: updates & inserts", re: regexp.MustCompile(`^(__wt_row_modify|__wt_col_modify|__wt_update_alloc|__wt_upd_alloc|__wt_row_insert_alloc|__wt_insert_serial|__wt_update_serial|__wt_modify|__wt_row_ikey|__wt_txn_modify|__wti_row_modify|__wt_update_obsolete)`)},
	{subsystem: "WiredTiger", area: "cache: pages", re: regexp.MustCompile(`^(__wt_page_in_func|__page_read|__wt_blkcache_read|__wt_bt_read|__wti_page_inmem|__wt_page_inmem|__wt_page_alloc|__split_|__wt_split|__wt_multi_to_ref|__wti_page|__inmem_|__wt_row_leaf|__wt_page_modify_init|__wt_page_modify_alloc|__wt_ovfl|__wti_ovfl)`)},
	{subsystem: "WiredTiger", area: "journal (log)", re: regexp.MustCompile(`^(__wt_log|__log_|__wt_logop|__wt_txn_log|__wti_log|__logmgr)`)},
	{subsystem: "WiredTiger", area: "transactions & snapshots", re: regexp.MustCompile(`^(__wt_txn|__txn_|__wti_txn)`)},
	{subsystem: "WiredTiger", area: "sessions & cursors", re: regexp.MustCompile(`^(__wt_open_session|__session_|__conn_open_session|__wt_curfile|__curfile|__wt_cursor|__cursor|__wt_session|__curstat|__wt_curstat)`)},
	{subsystem: "WiredTiger", area: "schema & data handles", re: regexp.MustCompile(`^(__wt_schema|__schema|__wt_conn_dhandle|__conn_dhandle|__wt_session_get_dhandle|__wt_meta|__meta|__wt_stat_dsrc|__create|__wt_btree|__btree|__wt_conn_btree)`)},
	{subsystem: "WiredTiger", area: "block manager & I/O", re: regexp.MustCompile(`^(__wt_block|__block|__wt_bm|__bm_|__wt_blkcache|__blkcache|__posix|__wt_fs|__wt_chunkcache|__chunkcache)`)},

	{subsystem: "Query", area: "plan cache", re: regexp.MustCompile(`^mongo::(PlanCache|SbePlanCache|plan_cache|sbe::PlanCache|.*PlanCacheEntry|PlanCacheKey)`), anywhere: true},
	{subsystem: "Query", area: "sort & group spill", re: regexp.MustCompile(`^mongo::(Sorter|sorter::|SortStage|SortExecutor|SortKeyGenerator|sbe::SortStage|sbe::HashAggStage|DocumentSourceSort|DocumentSourceGroup|.*Spill)`), anywhere: true},
	{subsystem: "Query", area: "aggregation", re: regexp.MustCompile(`^mongo::(Pipeline|DocumentSource|.*Accumulator|AggregationRequest|aggregation_|LiteParsed)`), anywhere: true},
	{subsystem: "Query", area: "SBE execution", re: regexp.MustCompile(`^mongo::(sbe::|stage_builder)`)},
	{subsystem: "Query", area: "cursors", re: regexp.MustCompile(`^mongo::(CursorManager|ClientCursor|ClusterCursor|getMore)`)},
	{subsystem: "Query", area: "planning", re: regexp.MustCompile(`^mongo::(CanonicalQuery|QueryPlanner|QuerySolution|MultiPlanner|CachedPlanner|PlanRanker|ClassicRuntimePlanner|optimizer::|cost_based|ce::|MatchExpression|Matcher|Expression|Projection|projection_|ExclusionNode|InclusionNode|ProjectionNode)`)},
	{subsystem: "Query", area: "classic execution", re: regexp.MustCompile(`^mongo::`)},
}

// classifyStack names the sub-system, and where it has one the area within it,
// that a stack (leaf first) allocated for: the first context rule matching any
// frame, else the frame nearest the allocation that any other rule matches.
func classifyStack(frames []string) (subsystem, area string) {
	match := func(rules []stackRule) *stackRule {
		for i, r := range rules {
			if r.anywhere {
				for _, f := range frames {
					if r.re.MatchString(f) {
						return &rules[i]
					}
				}
			}
		}
		for _, f := range frames {
			if stackSkip.MatchString(f) {
				continue
			}
			for i, r := range rules {
				if !r.anywhere && r.re.MatchString(f) {
					return &rules[i]
				}
			}
		}
		return nil
	}
	r := match(stackRules)
	if r == nil {
		return "Other", ""
	}
	var areas []stackRule
	for _, a := range stackAreas {
		if a.subsystem == r.subsystem {
			areas = append(areas, a)
		}
	}
	if a := match(areas); a != nil {
		return r.subsystem, a.area
	}
	return r.subsystem, ""
}
