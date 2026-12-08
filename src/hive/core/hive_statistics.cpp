#include "hive/core/hive_statistics.hpp"

#include "duckdb/common/string_util.hpp"

namespace duckdb {

static constexpr const char *COLUMN_STATS_ACCURATE = "COLUMN_STATS_ACCURATE";
//! Trino's marker, written with numRows instead of COLUMN_STATS_ACCURATE
static constexpr const char *STATS_GENERATED = "STATS_GENERATED_VIA_STATS_TASK";
static constexpr const char *STATISTICS_PARAMETERS[] = {COLUMN_STATS_ACCURATE, STATS_GENERATED, "numRows",
                                                        "rawDataSize",         "numFiles",      "totalSize"};

static optional_idx CountParameter(const unordered_map<string, string> &parameters, const string &key) {
	auto entry = parameters.find(key);
	if (entry == parameters.end()) {
		return optional_idx();
	}
	std::size_t parsed = 0;
	int64_t value;
	try {
		value = std::stoll(entry->second, &parsed);
	} catch (std::exception &) {
		return optional_idx();
	}
	if (parsed != entry->second.size() || value < 0) {
		return optional_idx();
	}
	return static_cast<idx_t>(value);
}

//! The columns COLUMN_STATS_ACCURATE marks accurate; Hive before 2.1 wrote a plain "true", which covers none
static vector<string> AccurateColumnNames(const string &accurate) {
	vector<string> result;
	auto claims = StringUtil::ParseJSONMap(accurate, true);
	auto columns = claims.find("COLUMN_STATS");
	if (columns == claims.end()) {
		return result;
	}
	for (auto &column : StringUtil::ParseJSONMap(columns->second, true)) {
		if (StringUtil::CIEquals(column.second, "true")) {
			result.push_back(column.first);
		}
	}
	return result;
}

HiveBasicStatistics HiveBasicStatistics::FromParameters(const unordered_map<string, string> &parameters) {
	HiveBasicStatistics result;
	bool vouched = false;
	auto accurate = parameters.find(COLUMN_STATS_ACCURATE);
	if (accurate != parameters.end()) {
		result.claimed = true;
		if (StringUtil::CIEquals(accurate->second, "true")) {
			vouched = true;
		} else {
			auto claims = StringUtil::ParseJSONMap(accurate->second, true);
			vouched = StringUtil::CIEquals(claims["BASIC_STATS"], "true");
			result.column_statistics = !AccurateColumnNames(accurate->second).empty();
		}
	} else if (parameters.count(STATS_GENERATED)) {
		result.claimed = true;
		vouched = true;
		result.column_statistics = true;
	}
	if (parameters.count("numRows")) {
		result.claimed = true;
	}
	if (!vouched) {
		return result;
	}
	auto rows = CountParameter(parameters, "numRows");
	auto size = CountParameter(parameters, "totalSize");
	// no rows in files of some size: the count predates them
	if (rows.IsValid() && (rows.GetIndex() > 0 || !size.IsValid() || size.GetIndex() == 0)) {
		result.row_count = rows;
	}
	return result;
}

vector<string> HiveBasicStatistics::AccurateColumns(const unordered_map<string, string> &parameters,
                                                    const vector<string> &columns) {
	vector<string> result;
	auto accurate = parameters.find(COLUMN_STATS_ACCURATE);
	if (accurate == parameters.end()) {
		if (parameters.count(STATS_GENERATED)) {
			result = columns;
		}
		return result;
	}
	auto names = AccurateColumnNames(accurate->second);
	for (auto &column : columns) {
		for (auto &name : names) {
			if (StringUtil::CIEquals(column, name)) {
				result.push_back(column);
				break;
			}
		}
	}
	return result;
}

vector<string> HiveBasicStatistics::Parameters() {
	vector<string> result;
	for (auto key : STATISTICS_PARAMETERS) {
		result.emplace_back(key);
	}
	return result;
}

void HiveBasicStatistics::Withdraw(unordered_map<string, string> &parameters) {
	for (auto key : STATISTICS_PARAMETERS) {
		parameters.erase(key);
	}
}

} // namespace duckdb
