#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/client_context_state.hpp"

#include "hive/core/hive_info.hpp"
#include "hive/planning/hive_partition_cache.hpp"

namespace duckdb {
class BaseUnionData;
struct HiveScanInfo;
struct HiveTableSample;

//! The values of one partition key of a partition list, read as one type (HiveTypes::PartitionValues)
struct HivePartitionKeyColumn {
	HivePartitionKeyColumn(idx_t key_index, const LogicalType &type, idx_t count)
	    : key_index(key_index), values(type, count) {
	}

	idx_t key_index;
	//! One row per partition of the list
	Vector values;
	//! The partitions whose value the type can't hold
	vector<bool> failed;
};

//! The partition key values of a partition list as typed columns, each converted once for every scan, filter and
//! statistic of the running query
class HivePartitionKeyValues {
public:
	HivePartitionKeyValues(shared_ptr<const vector<HivePartitionInfo>> partitions, vector<string> partition_keys);

	const HivePartitionKeyColumn &Column(ClientContext &context, idx_t key_index, const LogicalType &type);
	//! HiveTypes::PartitionValue of the partition's value of the key
	Value GetValue(ClientContext &context, idx_t partition_index, idx_t key_index, const LogicalType &type);
	//! The error HiveTypes::PartitionValue throws for the partition's value of the key
	InvalidInputException CastError(idx_t partition_index, const HivePartitionKeyColumn &column) const;

private:
	shared_ptr<const vector<HivePartitionInfo>> partitions;
	vector<string> partition_keys;
	annotated_mutex lock;
	vector<unique_ptr<HivePartitionKeyColumn>> columns DUCKDB_GUARDED_BY(lock);
};

//! What the metastore said about a table the running query scans
struct HiveTableEntry {
	annotated_mutex lock;
	//! Null until a scan of a partitioned table first needs them (HivePartitionCache)
	shared_ptr<const vector<HivePartitionInfo>> partitions DUCKDB_GUARDED_BY(lock);
	//! Null until a scan first prunes the table's partitions before a cache holds them all
	shared_ptr<HivePartitionsByName> by_name DUCKDB_GUARDED_BY(lock);
};

//! The sample of a table, measured once per query for every scan of the table
struct HiveTableSampleEntry {
	annotated_mutex lock;
	//! Null until the first scan of the table measures it. Shared and immutable once set: every scan of the table in
	//! the query (self joins, subqueries, a CTE inlined twice) reads the one sample, after the lock is released
	shared_ptr<const HiveTableSample> sample DUCKDB_GUARDED_BY(lock);
};

//! The footers of a small unpartitioned parquet table's files, read once per query for every scan of the table
struct HiveFooterEntry {
	annotated_mutex lock;
	//! Set by the first scan to ask; the footers stay empty when the table has none to give
	bool read DUCKDB_GUARDED_BY(lock) = false;
	vector<shared_ptr<BaseUnionData>> footers DUCKDB_GUARDED_BY(lock);
};

//! The distinct counts the metastore records for a table's columns, fetched once per query for the scans of the table
//! that read the same partitions
struct HiveDistinctCountEntry {
	annotated_mutex lock;
	vector<pair<vector<vector<string>>, shared_ptr<const case_insensitive_map_t<idx_t>>>>
	    fetched DUCKDB_GUARDED_BY(lock);
};

//! A directory's recursive listing, fetched a page at a time as it is read
struct HiveDirectoryListingEntry {
	annotated_mutex lock;
	//! Null until some scan first asks for this directory
	shared_ptr<MultiFileList> listing DUCKDB_GUARDED_BY(lock);
};

//! Recursive directory listings by directory, each fetched once, page by page as it is read
class HiveDirectoryListings {
public:
	shared_ptr<MultiFileList> Get(ClientContext &context, const string &directory);
	void Clear();

private:
	annotated_mutex lock;
	unordered_map<string, shared_ptr<HiveDirectoryListingEntry>> listings DUCKDB_GUARDED_BY(lock);
};

//! What the running query learned about the tables it scans, dropped when the query ends: the partitions of a table
//! (asked for once however often the query scans it), the recursive listings of directories (shared by the estimate and
//! every scan listing the same directory), the table samples and the footers read for statistics
class HiveQueryCache : public ClientContextState {
public:
	HiveQueryCache() : partitions(*this) {
	}

	static shared_ptr<HiveQueryCache> Get(ClientContext &context);
	//! The key of a Hive table in the query's caches
	static string TableKey(const string &catalog, const string &database, const string &table);

	void QueryEnd(ClientContext &context) override;

	HivePartitionCache &Partitions() {
		return partitions;
	}
	//! 'key' identifies the table (TableKey)
	shared_ptr<HiveTableEntry> GetHiveTable(const string &key);
	//! The entry GetHiveTable made for 'key' in this query, null if no scan asked for the table
	shared_ptr<HiveTableEntry> FindHiveTable(const string &key);
	//! 'table' identifies the table: its catalog and name, or the location of a hive_scan
	shared_ptr<HiveTableSampleEntry> GetSample(const string &table);
	//! 'key' identifies the table and how its footers are read
	shared_ptr<HiveFooterEntry> GetFooters(const string &key);
	//! 'table' identifies the table (HiveScanInfo::CacheKey)
	shared_ptr<HiveDistinctCountEntry> GetDistinctCounts(const string &table);
	//! The recursive listing of 'directory', fetched page by page as it is read. With 'cache_in_connection' the
	//! listing is kept beyond the query (hive_cache_listings)
	shared_ptr<MultiFileList> GetDirectoryListing(ClientContext &context, const string &directory,
	                                              bool cache_in_connection = false);
	//! The id of the next scan bound in this query, starting at 1
	idx_t NextScanId();
	//! The partition key values of 'partitions', shared by every scan of the list in this query
	shared_ptr<HivePartitionKeyValues>
	GetPartitionKeyValues(const shared_ptr<const vector<HivePartitionInfo>> &partitions,
	                      const vector<string> &partition_keys);

private:
	HivePartitionCache partitions;
	HiveDirectoryListings directory_listings;
	annotated_mutex lock;
	unordered_map<string, shared_ptr<HiveTableEntry>> hive_tables DUCKDB_GUARDED_BY(lock);
	unordered_map<string, shared_ptr<HiveTableSampleEntry>> samples DUCKDB_GUARDED_BY(lock);
	unordered_map<string, shared_ptr<HiveFooterEntry>> footers DUCKDB_GUARDED_BY(lock);
	unordered_map<string, shared_ptr<HiveDistinctCountEntry>> distinct_counts DUCKDB_GUARDED_BY(lock);
	unordered_map<const vector<HivePartitionInfo> *, shared_ptr<HivePartitionKeyValues>>
	    partition_key_values DUCKDB_GUARDED_BY(lock);
	idx_t scan_count DUCKDB_GUARDED_BY(lock) = 0;
};

//! The partitions of the table of 'info' if a scan fetched them in this query (HivePartitionCache), else null:
//! The metastore is not asked
shared_ptr<const vector<HivePartitionInfo>> FindTablePartitions(ClientContext &context, const HiveScanInfo &info);
//! Drop the connection's cached directory listings
void ClearHiveListingCache(ClientContext &context);

} // namespace duckdb
