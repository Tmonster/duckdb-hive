#pragma once

#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"

#include "hive/core/hive_info.hpp"

#include <functional>

namespace duckdb {
class ClientContext;
class HiveCatalog;
class HiveQueryCache;
struct HiveScanInfo;

//! The partitions of a table as scans that read only some of them fetch them: the name and values of every partition,
//! and the partitions fetched by name so far. Kept with the transaction's metadata and shared by the scans of the table
class HivePartitionsByName {
public:
	using Lister = std::function<vector<HivePartitionName>()>;
	using Fetcher = std::function<unordered_map<string, HivePartitionInfo>(const vector<HivePartitionName> &)>;

	//! Every partition with only its values, listed by 'list' unless known. Those whose names do not tell their values
	//! apart are fetched by 'fetch'
	shared_ptr<const vector<HivePartitionInfo>> Listed(const Lister &list, const Fetcher &fetch);
	//! The partitions at 'indexes' of Listed() that exist; 'fetch' gets those not fetched yet, 'fetched' their count
	vector<HivePartitionInfo> Fetch(const vector<idx_t> &indexes, const Fetcher &fetch, idx_t &fetched);
	//! The partition with 'values' if it was fetched
	bool Find(const vector<string> &values, HivePartitionInfo &result);

private:
	//! Fetches those of 'indexes' neither fetched nor missing yet, returns their count
	idx_t FetchMissing(const vector<idx_t> &indexes, const Fetcher &fetch) DUCKDB_REQUIRES(lock);

private:
	annotated_mutex lock;
	vector<HivePartitionName> names DUCKDB_GUARDED_BY(lock);
	shared_ptr<const vector<HivePartitionInfo>> listed DUCKDB_GUARDED_BY(lock);
	unordered_map<idx_t, HivePartitionInfo> partitions DUCKDB_GUARDED_BY(lock);
	map<vector<string>, idx_t> indexes_by_values DUCKDB_GUARDED_BY(lock);
	//! Listed, but gone when fetched
	unordered_set<idx_t> missing DUCKDB_GUARDED_BY(lock);
};

//! Loads the partitions of the Hive tables the running query scans into its HiveTableEntries (HiveQueryCache) and the
//! transaction's metadata cache, once per table however often the query scans it
class HivePartitionCache {
public:
	explicit HivePartitionCache(HiveQueryCache &query_cache) : query_cache(query_cache) {
	}

	//! The partitions of the table 'scan' reads, loaded from the metastore unless a cache holds them. The first call
	//! prefetches the tables of the registered scans first
	shared_ptr<const vector<HivePartitionInfo>> Get(ClientContext &context, const HiveScanInfo &scan);
	//! What to prune the partitions of the table 'scan' reads on before it holds any: all of them when a cache holds
	//! them ('complete'), otherwise every partition with only its values, as listed by name
	shared_ptr<const vector<HivePartitionInfo>> Candidates(ClientContext &context, const HiveScanInfo &scan,
	                                                       bool &complete);
	//! The partitions at 'indexes' of the incomplete Candidates() that exist, fetched by name unless a cache holds them
	vector<HivePartitionInfo> FetchByName(ClientContext &context, const HiveScanInfo &scan,
	                                      const vector<idx_t> &indexes);
	//! The partitions of the table 'scan' reads that a scan fetched by name in this query, for 'values' and
	//! 'locations'; null unless each of them was
	shared_ptr<const vector<HivePartitionInfo>>
	FindFetched(const HiveScanInfo &scan, const vector<vector<string>> &values, const vector<string> &locations);
	//! Prefetch the table of 'scan' when a scan first needs partitions. Held weakly: a scan the optimizer removes
	//! before then is destroyed with its bind data, and its table is not prefetched
	void RegisterScan(const shared_ptr<const HiveScanInfo> &scan);
	void Clear();

private:
	using Loader = std::function<shared_ptr<const vector<HivePartitionInfo>>()>;

	//! The table's partitions from the query's cache, then the transaction's, then 'load'; null when 'load' returns
	//! null
	shared_ptr<const vector<HivePartitionInfo>> Resolve(ClientContext &context, HiveCatalog &catalog,
	                                                    const HiveScanInfo &scan, const Loader &load);
	shared_ptr<HivePartitionsByName> ByName(ClientContext &context, HiveCatalog &catalog, const HiveScanInfo &scan);
	//! Load the partitions of the registered scans' tables that no cache holds and no scan but 'loading' was given,
	//! hive_partition_load_parallelism tables at a time. A table whose load fails is left to Get; only an interrupt is
	//! thrown
	void Prefetch(ClientContext &context, const HiveScanInfo &loading,
	              const vector<shared_ptr<const HiveScanInfo>> &scans);
	//! Loads one batch of tables of 'catalog', whose HiveMetastore::Identity is 'identity'; false when it failed and
	//! the catalog's later batches are not to be sent
	bool PrefetchBatch(ClientContext &context, HiveCatalog &catalog, const string &identity,
	                   const vector<reference<const HiveScanInfo>> &tables);

private:
	HiveQueryCache &query_cache;
	//! Held from taking the registered scans until their prefetch is done, so that no scan loads a table meanwhile
	annotated_mutex prefetch_lock;
	vector<weak_ptr<const HiveScanInfo>> registered_scans DUCKDB_GUARDED_BY(prefetch_lock);
};

} // namespace duckdb
