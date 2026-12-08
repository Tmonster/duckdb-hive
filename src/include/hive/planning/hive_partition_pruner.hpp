#pragma once

#include "duckdb/common/types.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/planner/expression.hpp"

namespace duckdb {
class ClientContext;
class HivePartitionKeyValues;

enum class HivePartitionFilterMode : uint8_t {
	//! As a constant fold of the filter with the partition's values: an error leaves the partition undecided
	FOLD,
	//! As ExpressionFilter::EvaluateWithConstant evaluates a table filter: an error is thrown
	TABLE_FILTER
};

struct HivePartitionPruneResult {
	//! The candidates no filter rules out, in candidate order
	vector<idx_t> kept;
	//! Per filter: whether it ruled out a candidate
	vector<bool> pruning;
	//! Per filter: whether it is true of every partition kept (never when none is kept)
	vector<bool> decided;
};

//! Filters on partition keys evaluated over the typed partition key columns (HivePartitionKeyValues), a vector of
//! partitions at a time. Every filter is evaluated on the partitions the filters before it kept. A filter reading a
//! value its key's type can't hold throws HiveTypes::PartitionValue's error, for the first such candidate.
class HivePartitionPruner {
public:
	explicit HivePartitionPruner(HivePartitionFilterMode mode);

	//! The column of the chunk the filters are evaluated over that reads partition key 'key_index' as 'type'
	idx_t KeyColumn(idx_t key_index, const LogicalType &type);
	//! A filter over the key columns, whose BoundReferenceExpression i reads KeyColumn i. Without 'evaluate' the
	//! filter decides nothing, but the values it reads must still convert
	void AddFilter(unique_ptr<Expression> filter, bool evaluate = true);
	idx_t FilterCount() const {
		return filters.size();
	}

	//! The partitions among 'candidates' (indexes into the partitions of 'values') that the filters keep
	HivePartitionPruneResult Prune(ClientContext &context, HivePartitionKeyValues &values,
	                               const vector<idx_t> &candidates) const;

private:
	struct KeyColumnType {
		idx_t key_index;
		LogicalType type;
	};
	struct Filter {
		//! Null when the filter decides nothing
		unique_ptr<Expression> expr;
		//! The key columns the filter reads, in the order the expression reads them first
		vector<idx_t> columns;
	};

private:
	HivePartitionFilterMode mode;
	vector<KeyColumnType> key_columns;
	vector<Filter> filters;
};

} // namespace duckdb
