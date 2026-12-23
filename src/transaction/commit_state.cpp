#include "duckdb/transaction/commit_state.hpp"
#include "duckdb/transaction/transaction_data.hpp"

#include "duckdb/catalog/catalog_entry/duck_index_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/trigger_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/dependency/dependency_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/table/chunk_info.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_version_manager.hpp"
#include "duckdb/storage/table/table_index_list.hpp"
#include "duckdb/storage/table/update_segment.hpp"
#include "duckdb/storage/write_ahead_log.hpp"
#include "duckdb/transaction/append_info.hpp"
#include "duckdb/transaction/delete_info.hpp"
#include "duckdb/transaction/update_info.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/attached_database.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// CommitDropState
//===--------------------------------------------------------------------===//
CommitDropState::CommitDropState(optional_ptr<BlockManager> block_manager) : block_manager(block_manager) {
}

void CommitDropState::DropBlock(block_id_t block_id) {
	dropped_block_ids.push_back(block_id);
}

void CommitDropState::AddFinalizer(std::function<void()> finalizer) {
	finalizers.push_back(std::move(finalizer));
}

void CommitDropState::RemoveIndex(TableIndexList &indexes, idx_t index_oid) {
	pending_index_removals.push_back(PendingIndexRemoval {indexes, index_oid});
}

void CommitDropState::DropTable(shared_ptr<DataTable> table) {
	dropped_tables.push_back(std::move(table));
}

void CommitDropState::FreeTables(const vector<shared_ptr<DataTable>> &tables) {
	for (auto &table : tables) {
		table->CommitDropTable(*this);
	}
}

void CommitDropState::FinalizeCommit(DuckTransactionManager &transaction_manager) {
	// a running checkpoint started before the drop and may still write the tables: it frees them after its header
	if (!transaction_manager.DeferDroppedTables(dropped_tables)) {
		FreeTables(dropped_tables);
	}
	dropped_tables.clear();
	FinalizeCommit();
}

void CommitDropState::FinalizeCommit() {
	D_ASSERT(dropped_tables.empty());
	if (block_manager) {
		for (auto block_id : dropped_block_ids) {
			block_manager->MarkBlockAsModified(block_id);
		}
	}
	// assert that !block_manager -> dropped_block_ids.empty()
	D_ASSERT(block_manager || dropped_block_ids.empty());

	for (auto &removal : pending_index_removals) {
		removal.indexes.get().RemoveIndex(removal.index_oid);
	}
	dropped_block_ids.clear();
	pending_index_removals.clear();
	for (auto &finalizer : finalizers) {
		finalizer();
	}
	finalizers.clear();
}

bool CommitDropState::Empty() const {
	return dropped_block_ids.empty() && pending_index_removals.empty() && dropped_tables.empty() && finalizers.empty();
}

//===--------------------------------------------------------------------===//
// IndexDataRemover
//===--------------------------------------------------------------------===//
IndexDataRemover::IndexDataRemover(DuckTransaction &transaction_p, Context &context, IndexRemovalType removal_type,
                                   optional_ptr<IndexSwapState> index_swaps)
    : transaction(transaction_p), context(context), removal_type(removal_type), index_swaps(index_swaps) {
}

bool IndexDataRemover::PushDelete(DeleteInfo &info) {
	auto &version_table = info.table->GetStorage();
	if (!version_table.HasIndexes()) {
		// this table has no indexes: no cleanup to be done
		return false;
	}
	if (index_swaps) {
		const bool removes_rows =
		    removal_type == IndexRemovalType::MAIN_INDEX_ONLY || removal_type == IndexRemovalType::MAIN_INDEX;
		const bool defer = removes_rows && DeferRemoval(version_table);
		if (defer || index_swaps->tables.find(version_table) != index_swaps->tables.end()) {
#ifdef DEBUG
			verify_indexes.insert(make_pair(reference<DataTable>(version_table), version_table.GetDataTableInfo()));
#endif
			if (defer) {
				index_swaps->tables.insert(version_table);
			}
			// deferred, or a revert of rows that were never removed
			return false;
		}
	}

	idx_t count = 0;
	row_t row_numbers[STANDARD_VECTOR_SIZE];
	if (info.is_consecutive) {
		for (idx_t i = 0; i < info.count; i++) {
			row_numbers[count++] = UnsafeNumericCast<int64_t>(info.base_row + i);
		}
	} else {
		auto rows = info.GetRows();
		for (idx_t i = 0; i < info.count; i++) {
			row_numbers[count++] = UnsafeNumericCast<int64_t>(info.base_row + rows[i]);
		}
	}
	Flush(version_table, row_numbers, count);
	return removal_type == IndexRemovalType::MAIN_INDEX;
}

//! Why a row group may have a row that stays live after this commit, or nullptr if it has none.
//! Each version vector visited uses up one unit of budget; running out counts as live.
static const char *FindLiveRow(const RowGroup &row_group, const ScanOptions &options, idx_t &budget) {
	const idx_t count = row_group.count;
	auto vinfo = row_group.GetVersionInfoIfLoaded();
	if (!vinfo) {
		return count > 0 ? "a row stays live" : nullptr;
	}
	for (idx_t start = 0, vector_idx = 0; start < count; start += STANDARD_VECTOR_SIZE, vector_idx++) {
		if (budget == 0) {
			return "the live-row check ran out of budget";
		}
		budget--;
		if (vinfo->GetRowCount(options, vector_idx, MinValue<idx_t>(STANDARD_VECTOR_SIZE, count - start)) > 0) {
			return "a row stays live";
		}
	}
	return nullptr;
}

//! Why the commit cannot replace this index with an empty copy, or nullptr if it can
static const char *FindSwapBlocker(IndexEntry &entry) {
	if (entry.GetBindState() != IndexBindState::BOUND) {
		return "is not bound";
	}
	if (entry.IsBuilding()) {
		return "is being built";
	}
	if (entry.GetIndexType() != ART::TYPE_NAME) {
		return "is not an ART index";
	}
	auto handle = entry.GetReadHandle<BoundIndex>();
	if (handle.FindDelta(IndexDeltaType::REMOVED_DATA) || handle.FindDelta(IndexDeltaType::ADDED_DATA)) {
		return "has pending checkpoint changes";
	}
	return nullptr;
}

//! The live-row check visits at most DEFER_MIN_VECTORS plus one version vector per DEFER_ROWS_PER_VECTOR rows
//! the commit deletes, which keeps it a small share of the per-row removal it can replace
static constexpr idx_t DEFER_MIN_VECTORS = 64;
static constexpr idx_t DEFER_ROWS_PER_VECTOR = 4;

//! Why a row may stay live after this commit, or nullptr if none does. Never loads row groups: unloaded ones count
//! as live.
static const char *FindLiveRowAfterCommit(DataTable &table, transaction_t transaction_id, idx_t budget) {
	ScanOptions options(TransactionData(0, VisibilityBound::Through(transaction_id)));
	options.insert_type = InsertedScanType::ALL_ROWS;
	options.delete_type = DeletedScanType::OMIT_COMMITTED_DELETES;
	auto row_groups = table.GetRowGroupCollection()->GetRowGroups();
	const idx_t total = row_groups->GetRowGroupCountWithoutLoading();
	idx_t loaded;
	{
		auto l = row_groups->Lock();
		loaded = row_groups->GetLoadedSegmentCount(l);
	}
	if (loaded < total) {
		return "a row group is not loaded";
	}
	// alternate between both ends: deleting the oldest or the newest rows leaves a live row at the other end
	idx_t front = 0;
	idx_t back = loaded;
	for (bool from_back = true; front < back; from_back = !from_back) {
		const idx_t index = from_back ? --back : front++;
		auto node = row_groups->GetSegmentByIndex(UnsafeNumericCast<int64_t>(index));
		if (!node) {
			return "a row group is not loaded";
		}
		if (auto live_row = FindLiveRow(node->GetNode(), options, budget)) {
			return live_row;
		}
	}
	return nullptr;
}

string IndexDataRemover::FindDeferBlocker(DataTable &table) {
	if (removal_type != IndexRemovalType::MAIN_INDEX_ONLY) {
		// they may still read the old keys, which removing rows one by one keeps for them
		return "other transactions have used the database";
	}
	// an altered version shares the indexes but not the rows of the current table
	if (!table.IsMainTable()) {
		return "the rows were deleted from a version of the table that ALTER replaced";
	}
	if (transaction.GetTransactionManager().Cast<DuckTransactionManager>().GetActiveCheckpoint().IsValid()) {
		return "a checkpoint is running";
	}
	for (const auto &entry : table.GetDataTableInfo()->GetIndexes().IndexEntries()) {
		if (auto blocker = FindSwapBlocker(*entry)) {
			return StringUtil::Format("index %s %s", SQLIdentifier(entry->GetName()), blocker);
		}
	}
	const idx_t budget = DEFER_MIN_VECTORS + transaction.DeletedRowCount(table) / DEFER_ROWS_PER_VECTOR;
	auto live_row = FindLiveRowAfterCommit(table, transaction.GetTransactionId(), budget);
	return live_row ? live_row : string();
}

bool IndexDataRemover::DeferRemoval(DataTable &table) {
	if (index_swaps->tables.find(table) != index_swaps->tables.end()) {
		return true;
	}
	auto &table_info = *table.GetDataTableInfo();
	if (non_deferred_tables.find(table_info) != non_deferred_tables.end()) {
		return false;
	}
	// the rows of this entry are already committed and a revert would not reach them: nothing may throw from here
	// on except a database-invalidating error. Deferring is only an optimization and the check changes nothing, so
	// any other error falls back to removing rows one by one.
	string blocker;
	try {
		blocker = FindDeferBlocker(table);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (Exception::InvalidatesDatabase(error.Type())) {
			throw;
		}
		blocker = "the check failed: " + error.RawMessage();
	} catch (...) {
		blocker = "the check failed";
	}
	if (blocker.empty()) {
		return true;
	}
	non_deferred_tables.insert(table_info);
	try {
		DUCKDB_LOG_DEBUG(transaction.manager.GetDB().GetDatabase(),
		                 "Commit removes the deleted rows of table %s from its indexes one by one: %s",
		                 SQLIdentifier(table_info.GetTableName()), blocker);
	} catch (...) { // NOLINT: a failed log line must not fail the commit
	}
	return false;
}

void IndexDataRemover::SwapDeferred(CommitDropState &drop_state) {
	if (index_swaps->tables.empty()) {
		return;
	}
	// versions of a table share its indexes: swap each index once
	reference_set_t<DataTableInfo> table_infos;
	vector<shared_ptr<IndexEntry>> entries;
	for (auto &table : index_swaps->tables) {
		auto &table_info = *table.get().GetDataTableInfo();
		if (!table_infos.insert(table_info).second) {
			continue;
		}
		DUCKDB_LOG_DEBUG(transaction.manager.GetDB().GetDatabase(), "Commit emptied the indexes of table %s at once",
		                 SQLIdentifier(table_info.GetTableName()));
		for (auto entry : table_info.GetIndexes().IndexEntries()) {
			// unreachable: no commit entry changes an index after deferral. Fail before detaching any index
			if (FindSwapBlocker(*entry)) {
				throw InternalException("Index changed between deferring its removals and emptying it");
			}
			entries.push_back(std::move(entry));
		}
	}
	// freed at FinalizeCommit; a revert before that swaps the old index back
	auto &swaps = *index_swaps;
	drop_state.AddFinalizer([&swaps]() {
		swaps.swapped.clear();
		swaps.tables.clear();
	});
	// reserve so each swap is recorded for a revert even if a later empty copy fails to allocate
	swaps.swapped.reserve(swaps.swapped.size() + entries.size());
	for (auto &entry : entries) {
		transaction_t removal_commit = transaction.commit_id;
		auto old_index = entry->SwapIndex(nullptr, removal_commit);
		swaps.swapped.push_back(SwappedIndex {entry, std::move(old_index), removal_commit});
	}
}

void IndexDataRemover::RevertSwaps() {
	auto &swapped = index_swaps->swapped;
	for (auto it = swapped.rbegin(); it != swapped.rend(); ++it) {
		it->entry->SwapIndex(std::move(it->old_index), it->old_removal_commit);
	}
	index_swaps->swapped.clear();
}

void IndexDataRemover::Verify() {
#ifdef DEBUG
	// Verify that our index memory is stable.
	for (auto &table : verify_indexes) {
		table.second->VerifyIndexBuffers();
	}
#endif
}

void CommitState::Verify() {
	index_data_remover.Verify();
}

void IndexDataRemover::Flush(DataTable &table, row_t *row_numbers, idx_t count) {
	if (count == 0) {
		return;
	}
#ifdef DEBUG
	verify_indexes.insert(make_pair(reference<DataTable>(table), table.GetDataTableInfo()));
#endif

	// set up the row identifiers vector
	Vector row_identifiers(LogicalType::ROW_TYPE, data_ptr_cast(row_numbers), count);

	auto checkpoint_id = transaction.GetTransactionManager().Cast<DuckTransactionManager>().GetActiveCheckpoint();
	// delete the tuples from all the indexes.
	// If there is any issue with removal, a FatalException must be thrown since there may be a corruption of
	// data, hence the transaction cannot be guaranteed.
	try {
		table.RemoveFromIndexes(context, row_identifiers, count, removal_type, checkpoint_id,
		                        VisibilityBound::Before(transaction.commit_id), transaction.commit_id);
	} catch (std::exception &ex) {
		throw FatalException(ErrorData(ex).Message());
	} catch (...) {
		throw FatalException("unknown failure in CommitState::Flush");
	}

	count = 0;
}

//===--------------------------------------------------------------------===//
// CommitState
//===--------------------------------------------------------------------===//
CommitState::CommitState(DuckTransaction &transaction_p, transaction_t commit_id,
                         ActiveTransactionState transaction_state, CommitMode commit_mode, IndexSwapState &index_swaps)
    : transaction(transaction_p), commit_id(commit_id),
      index_data_remover(transaction, transaction.manager.GetDB().GetContext(),
                         GetIndexRemovalType(transaction_state, commit_mode), index_swaps) {
	D_ASSERT(commit_mode != CommitMode::COMMIT || IsCommitted(commit_id));
}

void CommitState::SwapDeferredIndexes(CommitInfo &info) {
	index_data_remover.SwapDeferred(*info.drop_state);
}

void CommitState::RevertIndexSwaps() {
	index_data_remover.RevertSwaps();
}

IndexRemovalType CommitState::GetIndexRemovalType(ActiveTransactionState transaction_state, CommitMode commit_mode) {
	if (commit_mode == CommitMode::COMMIT) {
		if (transaction_state == ActiveTransactionState::NO_OTHER_TRANSACTIONS) {
			// if there are no other active transactions we don't need to store removed rows in deleted_rows_in_use
			return IndexRemovalType::MAIN_INDEX_ONLY;
		}
		return IndexRemovalType::MAIN_INDEX;
	}
	// revert the appends to the indexes
	if (transaction_state == ActiveTransactionState::NO_OTHER_TRANSACTIONS) {
		return IndexRemovalType::REVERT_MAIN_INDEX_ONLY;
	}
	return IndexRemovalType::REVERT_MAIN_INDEX;
}

void CommitState::CommitEntryDrop(CatalogEntry &entry, data_ptr_t dataptr, CommitInfo &info) {
	auto &drop_state = *info.drop_state;

	// look at the type of the parent entry
	auto &parent = entry.Parent();

	switch (parent.type) {
	case CatalogType::TRIGGER_ENTRY:
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
	case CatalogType::INDEX_ENTRY:
	case CatalogType::SEQUENCE_ENTRY:
	case CatalogType::TYPE_ENTRY:
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		if (entry.type == CatalogType::RENAMED_ENTRY || entry.type == parent.type) {
			// ALTER statement, read the extra data after the entry
			auto extra_data_size = Load<idx_t>(dataptr);
			auto extra_data = data_ptr_cast(dataptr + sizeof(idx_t));

			MemoryStream source(extra_data, extra_data_size);
			BinaryDeserializer deserializer(source);
			deserializer.Begin();
			auto parse_info = deserializer.ReadProperty<unique_ptr<ParseInfo>>(101, "alter_info");
			deserializer.End();

			switch (parent.type) {
			case CatalogType::TABLE_ENTRY: {
				// the column whose storage this alter replaced - "" is a valid column name, so check IsSet()
				auto column_name = parse_info->Cast<AlterInfo>().GetColumnName();
				if (column_name.IsSet()) {
					D_ASSERT(entry.type != CatalogType::RENAMED_ENTRY);
					auto &table_entry = entry.Cast<DuckTableEntry>();
					D_ASSERT(table_entry.IsDuckTable());
					// write the alter table in the log
					table_entry.CommitAlter(column_name, drop_state);
				}
				break;
			}
			case CatalogType::VIEW_ENTRY:
			case CatalogType::INDEX_ENTRY:
			case CatalogType::SEQUENCE_ENTRY:
			case CatalogType::TYPE_ENTRY:
			case CatalogType::MACRO_ENTRY:
			case CatalogType::TABLE_MACRO_ENTRY:
			case CatalogType::TRIGGER_ENTRY:
				break;
			default:
				throw InternalException("Don't know how to alter this type!");
			}
		} else {
			switch (parent.type) {
			case CatalogType::TABLE_ENTRY:
			case CatalogType::VIEW_ENTRY:
			case CatalogType::INDEX_ENTRY:
			case CatalogType::SEQUENCE_ENTRY:
			case CatalogType::TYPE_ENTRY:
			case CatalogType::MACRO_ENTRY:
			case CatalogType::TABLE_MACRO_ENTRY:
			case CatalogType::TRIGGER_ENTRY:
				break;
			default:
				throw InternalException("Don't know how to create this type!");
			}
		}
		break;
	case CatalogType::SCHEMA_ENTRY:
		break;
	case CatalogType::RENAMED_ENTRY:
		// This is a rename, nothing needs to be done for this
		break;
	case CatalogType::DELETED_ENTRY:
		switch (entry.type) {
		case CatalogType::TABLE_ENTRY: {
			auto &table_entry = entry.Cast<DuckTableEntry>();
			D_ASSERT(table_entry.IsDuckTable());

			// If the table was renamed, we do not need to drop the DataTable.
			table_entry.CommitDrop(drop_state);
			break;
		}
		case CatalogType::INDEX_ENTRY: {
			auto &index_entry = entry.Cast<DuckIndexEntry>();
			index_entry.CommitDrop(drop_state);
			break;
		}
		default:
			// no action required
			break;
		}
		break;
	case CatalogType::DATABASE_ENTRY:
	case CatalogType::PREPARED_STATEMENT:
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::WINDOW_FUNCTION_ENTRY:
	case CatalogType::TABLE_FUNCTION_ENTRY:
	case CatalogType::COPY_FUNCTION_ENTRY:
	case CatalogType::PRAGMA_FUNCTION_ENTRY:
	case CatalogType::COLLATION_ENTRY:
	case CatalogType::COORDINATE_SYSTEM_ENTRY:
	case CatalogType::DEPENDENCY_ENTRY:
	case CatalogType::SECRET_ENTRY:
	case CatalogType::SECRET_TYPE_ENTRY:
	case CatalogType::SECRET_FUNCTION_ENTRY:
		// do nothing, these entries are not persisted to disk
		break;
	default:
		throw InternalException("UndoBuffer - don't know how to write this entry to the WAL");
	}
}

static void VerifyTableNotModified(DuckTableEntry &table, transaction_t transaction_id) {
	if (!table.HasParent()) {
		return;
	}
	// CatalogSet::Undo runs outside transaction_lock and can unlink and destroy the parent under catalog_lock.
	D_ASSERT(table.set);
	lock_guard<mutex> read_lock(table.set->GetCatalogLock());
	if (table.HasParent() && table.Parent().timestamp != transaction_id) {
		auto &storage = table.GetStorage();
		auto table_name = storage.GetTableName();
		auto table_modification = storage.TableModification();
		throw TransactionException("Attempting to modify table %s but another transaction has %s this table",
		                           table_name, table_modification);
	}
}

void CommitState::CommitEntry(UndoFlags type, data_ptr_t data, CommitInfo &commit_info) {
	switch (type) {
	case UndoFlags::CATALOG_ENTRY: {
		auto &old_entry = *Load<CatalogEntry *>(data);
		D_ASSERT(old_entry.HasParent());

		auto &catalog = old_entry.ParentCatalog();
		D_ASSERT(catalog.IsDuckCatalog());

		auto &new_entry = old_entry.Parent();
		if (old_entry.type == CatalogType::TABLE_ENTRY && new_entry.type == CatalogType::TABLE_ENTRY) {
			auto &old_storage = old_entry.Cast<DuckTableEntry>().GetStorage();
			auto &new_storage = new_entry.Cast<DuckTableEntry>().GetStorage();
			if (!RefersToSameObject(old_storage, new_storage) && old_storage.IsMainTable()) {
				throw TransactionException("Failed to alter table %s because the underlying table state was "
				                           "reverted by a concurrent transaction",
				                           old_entry.name);
			}
		}
		if (new_entry.type == CatalogType::DEPENDENCY_ENTRY) {
			auto &dep = new_entry.Cast<DependencyEntry>();
			if (dep.Side() == DependencyEntryType::SUBJECT) {
				new_entry.set->VerifyExistenceOfDependency(commit_id, transaction.view.visibility_bound, new_entry);
			}
		} else if (new_entry.type == CatalogType::DELETED_ENTRY && old_entry.set) {
			old_entry.set->CommitDrop(commit_id, transaction.view.visibility_bound, old_entry);
		} else if (old_entry.set && new_entry.InvalidatesDependents(old_entry)) {
			// an alter that breaks what dependents rely on must not race a dependency created meanwhile, like a drop
			old_entry.set->VerifyCommitDrop(commit_id, transaction.view.visibility_bound, old_entry);
		}
		// Grab a write lock on the catalog
		auto &duck_catalog = catalog.Cast<DuckCatalog>();
		lock_guard<mutex> write_lock(duck_catalog.GetWriteLock());
		lock_guard<mutex> read_lock(old_entry.set->GetCatalogLock());

		// For a genuine CREATE TRIGGER (not an ALTER propagation), verify that the table version
		// the trigger was bound against is still current at commit time.  Checking column
		// existence is insufficient: a concurrent transaction can rename the column and re-add
		// a new column with the same name, making ColumnExists pass while the trigger is stale.
		// Instead we compare table entry pointers: any structural change to the table produces a
		// new CatalogEntry object.  Two orderings need to be handled:
		//   (A) rename commits before this trigger commits  → bound and current entries differ
		//   (B) this trigger commits before rename commits  → head entry has a write-write conflict
		// old_entry.type is TRIGGER_ENTRY only for column-rename propagations (ALTER), which we skip.
		if (new_entry.type == CatalogType::TRIGGER_ENTRY && old_entry.type != CatalogType::TRIGGER_ENTRY) {
			auto &trig = new_entry.Cast<TriggerCatalogEntry>();
			if (!trig.columns.empty()) {
				auto &table_set = trig.schema.Cast<DuckSchemaEntry>().GetCatalogSet(CatalogType::TABLE_ENTRY);
				// Transaction view at bind time (what the trigger saw when it was created).
				// Use commit_id as the transaction_id so that earlier catalog changes in this
				// same transaction (already stamped with commit_id) are visible here.
				CatalogTransaction bind_txn(duck_catalog.GetDatabase(), commit_id, transaction.view.visibility_bound);
				// Transaction view at commit time (all changes committed before this commit)
				CatalogTransaction commit_txn(duck_catalog.GetDatabase(), MAX_TRANSACTION_ID,
				                              VisibilityBound::Through(commit_id));

				auto bound_table = trig.schema.GetEntry(bind_txn, CatalogType::TABLE_ENTRY, trig.base_table->Table());
				auto current_table =
				    trig.schema.GetEntry(commit_txn, CatalogType::TABLE_ENTRY, trig.base_table->Table());

				// Case (A): a concurrent alter was committed while this trigger was binding
				if (bound_table && current_table && !RefersToSameObject(*bound_table, *current_table)) {
					throw TransactionException("Catalog write-write conflict on create with %s: "
					                           "table %s was altered by a concurrent transaction",
					                           trig.name, trig.base_table->Table());
				}

				// Case (B): an uncommitted alter is in flight; this trigger would commit first,
				// leaving the catalog in an inconsistent state once the alter commits.
				auto head_entry = table_set.GetHeadEntry(trig.base_table->Table());
				if (head_entry && table_set.HasConflict(commit_txn, head_entry->timestamp) &&
				    head_entry->type == CatalogType::TABLE_ENTRY && !head_entry->deleted) {
					throw TransactionException("Catalog write-write conflict on create with %s: "
					                           "table %s is being altered by a concurrent transaction",
					                           trig.name, trig.base_table->Table());
				}
			}
		}

		// Set the timestamp of the catalog entry to the given commit_id, marking it as committed
		CatalogSet::UpdateTimestamp(old_entry.Parent(), commit_id);

		// drop any blocks associated with the catalog entry if possible (e.g. in case of a DROP or ALTER)
		CommitEntryDrop(old_entry, data + sizeof(CatalogEntry *), commit_info);
		break;
	}
	case UndoFlags::INSERT_TUPLE: {
		// append:
		auto info = reinterpret_cast<AppendInfo *>(data);
		VerifyTableNotModified(*info->table, transaction.GetTransactionId());
		// mark the tuples as committed
		info->table->GetStorage().CommitAppend(commit_id, info->start_row, info->count);
		break;
	}
	case UndoFlags::DELETE_TUPLE: {
		// deletion:
		auto info = reinterpret_cast<DeleteInfo *>(data);
		VerifyTableNotModified(*info->table, transaction.GetTransactionId());
		if (CommitDelete(*info, transaction.GetTransactionId())) {
			commit_info.has_index_deletes = true;
		}
		break;
	}
	case UndoFlags::UPDATE_TUPLE: {
		// update:
		auto info = reinterpret_cast<UpdateInfo *>(data);
		VerifyTableNotModified(*info->table, transaction.GetTransactionId());
		info->version_number = commit_id;
		break;
	}
	case UndoFlags::UPDATE_ROWS: {
		auto info = reinterpret_cast<DeleteInfo *>(data);
		info->version_info->CommitWrite(transaction.GetTransactionId(), commit_id, *info, false);
		break;
	}
	case UndoFlags::ATTACHED_DATABASE:
	case UndoFlags::SEQUENCE_VALUE: {
		break;
	}
	default:
		throw InternalException("UndoBuffer - don't know how to commit this type!");
	}
}

bool CommitState::CommitDelete(DeleteInfo &info, transaction_t old_id) {
	// mark the tuples as committed
	info.version_info->CommitWrite(old_id, commit_id, info, true);
	// delete from indexes
	return index_data_remover.PushDelete(info);
}

void CommitState::RevertCommit(UndoFlags type, data_ptr_t data) {
	transaction_t transaction_id = commit_id;
	switch (type) {
	case UndoFlags::CATALOG_ENTRY: {
		// set the commit timestamp of the catalog entry to the given id
		auto catalog_entry = Load<CatalogEntry *>(data);
		D_ASSERT(catalog_entry->HasParent());
		CatalogSet::UpdateTimestamp(catalog_entry->Parent(), transaction_id);
		if (catalog_entry->name != catalog_entry->Parent().name) {
			CatalogSet::UpdateTimestamp(*catalog_entry, transaction_id);
		}
		break;
	}
	case UndoFlags::INSERT_TUPLE: {
		auto info = reinterpret_cast<AppendInfo *>(data);
		// revert this append
		info->table->GetStorage().RevertAppend(info->start_row, info->count);
		break;
	}
	case UndoFlags::DELETE_TUPLE: {
		// deletion:
		auto info = reinterpret_cast<DeleteInfo *>(data);
		// revert the commit by writing the (uncommitted) transaction_id back into the version info
		CommitDelete(*info, transaction.commit_id);
		break;
	}
	case UndoFlags::UPDATE_TUPLE: {
		// update:
		auto info = reinterpret_cast<UpdateInfo *>(data);
		info->version_number = transaction_id;
		break;
	}
	case UndoFlags::UPDATE_ROWS: {
		auto info = reinterpret_cast<DeleteInfo *>(data);
		// revert the commit by writing the (uncommitted) transaction_id back into the version info
		info->version_info->CommitWrite(transaction.commit_id, transaction_id, *info, false);
		break;
	}
	case UndoFlags::ATTACHED_DATABASE:
	case UndoFlags::SEQUENCE_VALUE: {
		break;
	}
	default:
		throw InternalException("UndoBuffer - don't know how to revert commit of this type!");
	}
}

} // namespace duckdb
