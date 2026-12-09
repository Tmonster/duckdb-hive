#include "hive/planning/hive_partition_pruner.hpp"

#include "hive/planning/hive_query_cache.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

HivePartitionPruner::HivePartitionPruner(HivePartitionFilterMode mode) : mode(mode) {
}

idx_t HivePartitionPruner::KeyColumn(idx_t key_index, const LogicalType &type) {
	for (idx_t i = 0; i < key_columns.size(); i++) {
		if (key_columns[i].key_index == key_index && key_columns[i].type == type) {
			return i;
		}
	}
	key_columns.push_back({key_index, type});
	return key_columns.size() - 1;
}

void HivePartitionPruner::AddFilter(unique_ptr<Expression> filter, bool evaluate) {
	Filter entry;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(*filter, [&](const BoundReferenceExpression &column) {
		if (std::find(entry.columns.begin(), entry.columns.end(), column.Index()) == entry.columns.end()) {
			entry.columns.push_back(column.Index());
		}
	});
	if (evaluate) {
		entry.expr = std::move(filter);
	}
	filters.push_back(std::move(entry));
}

HivePartitionPruneResult HivePartitionPruner::Prune(ClientContext &context, HivePartitionKeyValues &values,
                                                    const vector<idx_t> &candidates) const {
	HivePartitionPruneResult result;
	result.pruning.assign(filters.size(), false);
	vector<reference<const HivePartitionKeyColumn>> columns;
	vector<LogicalType> types;
	for (auto &key_column : key_columns) {
		columns.push_back(values.Column(context, key_column.key_index, key_column.type));
		types.push_back(key_column.type);
	}
	vector<unique_ptr<ExpressionExecutor>> executors;
	for (auto &filter : filters) {
		executors.push_back(filter.expr ? make_uniq<ExpressionExecutor>(context, *filter.expr) : nullptr);
	}
	DataChunk chunk;
	chunk.InitializeEmpty(types);
	// whether the filter is true of each of 'count' partitions
	vector<bool> passes;
	auto evaluate = [&](ExpressionExecutor &executor, const SelectionVector &partitions, idx_t count) {
		for (idx_t c = 0; c < columns.size(); c++) {
			chunk.data[c].Slice(columns[c].get().values, partitions, count);
		}
		chunk.SetCardinalityUnsafe(count);
		passes.assign(count, false);
		if (mode == HivePartitionFilterMode::FOLD) {
			Vector out(LogicalType::BOOLEAN, count);
			executor.ExecuteExpression(chunk, out);
			auto values = out.Values<bool>();
			for (idx_t i = 0; i < count; i++) {
				passes[i] = values[i].IsValid() && values[i].GetValue();
			}
		} else {
			SelectionVector selected(count);
			auto selected_count = executor.SelectExpression(chunk, selected);
			for (idx_t i = 0; i < selected_count; i++) {
				passes[selected.get_index(i)] = true;
			}
		}
	};
	vector<bool> undecided_in_kept(filters.size(), false);
	for (idx_t offset = 0; offset < candidates.size(); offset += STANDARD_VECTOR_SIZE) {
		auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, candidates.size() - offset);
		// positions in this vector of the candidates no filter has ruled out
		vector<idx_t> alive(count);
		for (idx_t i = 0; i < count; i++) {
			alive[i] = i;
		}
		optional_idx error_position;
		ErrorData error;
		auto fail = [&](idx_t position, ErrorData position_error) {
			if (!error_position.IsValid() || position < error_position.GetIndex()) {
				error_position = position;
				error = std::move(position_error);
			}
		};
		// (filter, position): the filter did not decide the candidate
		vector<pair<idx_t, idx_t>> undecided;
		for (idx_t filter_index = 0; filter_index < filters.size() && !alive.empty(); filter_index++) {
			auto &filter = filters[filter_index];
			vector<idx_t> next;
			for (auto position : alive) {
				auto partition_index = candidates[offset + position];
				optional_ptr<const HivePartitionKeyColumn> failed;
				for (auto column : filter.columns) {
					if (columns[column].get().failed[partition_index]) {
						failed = &columns[column].get();
						break;
					}
				}
				if (failed) {
					fail(position, ErrorData(values.CastError(partition_index, *failed)));
				} else {
					next.push_back(position);
				}
			}
			alive = std::move(next);
			if (!filter.expr) {
				for (auto position : alive) {
					undecided.emplace_back(filter_index, position);
				}
				continue;
			}
			auto &executor = *executors[filter_index];
			SelectionVector partitions(alive.size());
			for (idx_t i = 0; i < alive.size(); i++) {
				partitions.set_index(i, candidates[offset + alive[i]]);
			}
			next.clear();
			try {
				evaluate(executor, partitions, alive.size());
				for (idx_t i = 0; i < alive.size(); i++) {
					if (passes[i]) {
						next.push_back(alive[i]);
					} else {
						result.pruning[filter_index] = true;
					}
				}
			} catch (std::exception &ex) {
				ErrorData vector_error(ex);
				if (vector_error.Type() == ExceptionType::INTERNAL) {
					throw;
				}
				// some partition throws: evaluate them one by one
				for (idx_t i = 0; i < alive.size(); i++) {
					SelectionVector partition(1);
					partition.set_index(0, partitions.get_index(i));
					try {
						evaluate(executor, partition, 1);
					} catch (std::exception &partition_ex) {
						ErrorData partition_error(partition_ex);
						if (partition_error.Type() == ExceptionType::INTERNAL) {
							throw;
						}
						if (mode == HivePartitionFilterMode::TABLE_FILTER) {
							fail(alive[i], std::move(partition_error));
						} else {
							undecided.emplace_back(filter_index, alive[i]);
							next.push_back(alive[i]);
						}
						continue;
					}
					if (passes[0]) {
						next.push_back(alive[i]);
					} else {
						result.pruning[filter_index] = true;
					}
				}
			}
			alive = std::move(next);
		}
		if (error_position.IsValid()) {
			error.Throw();
		}
		vector<bool> kept(count, false);
		for (auto position : alive) {
			kept[position] = true;
			result.kept.push_back(candidates[offset + position]);
		}
		for (auto &entry : undecided) {
			if (kept[entry.second]) {
				undecided_in_kept[entry.first] = true;
			}
		}
	}
	result.decided.assign(filters.size(), false);
	for (idx_t filter_index = 0; filter_index < filters.size(); filter_index++) {
		result.decided[filter_index] =
		    filters[filter_index].expr && !result.kept.empty() && !undecided_in_kept[filter_index];
	}
	return result;
}

} // namespace duckdb
