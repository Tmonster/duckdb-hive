#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

//! What the parameters of a table or partition say about its statistics: Hive's basic statistics (numRows) and
//! whether a writer vouches for them, with COLUMN_STATS_ACCURATE (Hive) or STATS_GENERATED_VIA_STATS_TASK (Trino)
struct HiveBasicStatistics {
	//! numRows, when vouched for
	optional_idx row_count;
	//! The parameters claim statistics, which a write that does not update them withdraws
	bool claimed = false;
	vector<string> accurate_columns;

public:
	static HiveBasicStatistics FromParameters(const unordered_map<string, string> &parameters);
	//! The names of 'columns' whose statistics the parameters vouch for
	static vector<string> AccurateColumns(const unordered_map<string, string> &parameters,
	                                      const vector<string> &columns);
	vector<string> AccurateColumns(const vector<string> &columns) const;
	//! The parameters a write withdraws: the claims and the numbers they vouch for
	static vector<string> Parameters();
	static void Withdraw(unordered_map<string, string> &parameters);
};

} // namespace duckdb
