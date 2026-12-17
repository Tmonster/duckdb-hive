#include "hive/planning/hive_partition_cache.hpp"

#include "hive/metastore/hive_metastore.hpp"
#include "hive/catalog/hive_catalog.hpp"
#include "hive/catalog/hive_transaction.hpp"
#include "hive/core/hive_log_types.hpp"
#include "hive/planning/hive_multi_file_reader.hpp"
#include "hive/planning/hive_query_cache.hpp"

#include "duckdb/common/map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"

#include <chrono>

namespace duckdb {

static idx_t GetIdxSetting(ClientContext &context, const char *name) {
	Value setting;
	if (!context.TryGetCurrentSetting(name, setting) || setting.IsNull()) {
		// SET ... = NULL: the database's value, which is the registered default unless SET GLOBAL
		DBConfig::GetConfig(context).TryGetCurrentSetting(name, setting);
	}
	if (setting.IsNull()) {
		throw InvalidInputException("%s can not be NULL", name);
	}
	return setting.GetValue<idx_t>();
}

namespace {

//! When the metastore last throttled a prefetch, by HiveMetastore::Identity. Process wide: every connection and
//! database shares the metastore's request rate
class MetastoreThrottledCatalogs {
public:
	static MetastoreThrottledCatalogs &Get() {
		static MetastoreThrottledCatalogs instance;
		return instance;
	}
	void Throttled(const string &catalog) {
		lock_guard<mutex> guard(lock);
		since[catalog] = std::chrono::steady_clock::now();
	}
	//! Whether the metastore throttled a prefetch against 'catalog' less than 'cooldown_seconds' ago
	bool CoolingDown(const string &catalog, idx_t cooldown_seconds) {
		lock_guard<mutex> guard(lock);
		auto entry = since.find(catalog);
		if (entry == since.end()) {
			return false;
		}
		// kept past this caller's cooldown: another connection may wait longer
		return std::chrono::steady_clock::now() - entry->second <
		       std::chrono::seconds(static_cast<int64_t>(cooldown_seconds));
	}

private:
	mutex lock;
	unordered_map<string, std::chrono::steady_clock::time_point> since;
};

} // namespace

//! The partitions one request fetches by name: Hive's own client batches by hive.metastore.batch.retrieve.max (300)
static constexpr idx_t PARTITIONS_PER_REQUEST = 300;

shared_ptr<const vector<HivePartitionInfo>> HivePartitionsByName::Listed(const Lister &list, const Fetcher &fetch) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	if (listed) {
		return listed;
	}
	names = list();
	vector<idx_t> inexact;
	for (idx_t i = 0; i < names.size(); i++) {
		if (!names[i].values_exact) {
			inexact.push_back(i);
		}
	}
	FetchMissing(inexact, fetch);
	vector<HivePartitionInfo> values;
	for (idx_t i = 0; i < names.size(); i++) {
		HivePartitionInfo partition;
		auto fetched = partitions.find(i);
		partition.values = fetched == partitions.end() ? names[i].values : fetched->second.values;
		values.push_back(std::move(partition));
	}
	listed = make_shared_ptr<const vector<HivePartitionInfo>>(std::move(values));
	return listed;
}

idx_t HivePartitionsByName::FetchMissing(const vector<idx_t> &indexes, const Fetcher &fetch) {
	vector<idx_t> to_fetch;
	vector<HivePartitionName> to_fetch_names;
	for (auto index : indexes) {
		D_ASSERT(index < names.size());
		if (!partitions.count(index) && !missing.count(index)) {
			to_fetch.push_back(index);
			to_fetch_names.push_back(names[index]);
		}
	}
	if (to_fetch.empty()) {
		return 0;
	}
	auto result = fetch(to_fetch_names);
	for (auto index : to_fetch) {
		auto partition = result.find(names[index].name);
		if (partition == result.end()) {
			missing.insert(index);
			continue;
		}
		indexes_by_values.emplace(partition->second.values, index);
		partitions.emplace(index, std::move(partition->second));
	}
	return to_fetch.size();
}

vector<HivePartitionInfo> HivePartitionsByName::Fetch(const vector<idx_t> &indexes, const Fetcher &fetch,
                                                      idx_t &fetched) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	fetched = FetchMissing(indexes, fetch);
	vector<HivePartitionInfo> result;
	for (auto index : indexes) {
		auto partition = partitions.find(index);
		if (partition != partitions.end()) {
			result.push_back(partition->second);
		}
	}
	return result;
}

bool HivePartitionsByName::Find(const vector<string> &values, HivePartitionInfo &result) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto index = indexes_by_values.find(values);
	if (index == indexes_by_values.end()) {
		return false;
	}
	result = partitions.at(index->second);
	return true;
}

static HiveCatalog &GetHiveCatalog(ClientContext &context, const HiveScanInfo &scan) {
	return Catalog::GetCatalog(context, Identifier(scan.catalog_name)).Cast<HiveCatalog>();
}

shared_ptr<const vector<HivePartitionInfo>> HivePartitionCache::Resolve(ClientContext &context, HiveCatalog &catalog,
                                                                        const HiveScanInfo &scan, const Loader &load) {
	auto entry =
	    query_cache.GetHiveTable(HiveQueryCache::TableKey(scan.catalog_name, scan.database_name, scan.table_name));
	// per table, so the metastore calls for different tables do not wait on each other
	annotated_lock_guard<annotated_mutex> guard(entry->lock);
	if (!entry->partitions) {
		auto transaction_cache = HiveTransactionCache::Of(context, catalog);
		entry->partitions =
		    transaction_cache ? transaction_cache->GetPartitions(scan.database_name, scan.table_name, load) : load();
	}
	return entry->partitions;
}

shared_ptr<const vector<HivePartitionInfo>> HivePartitionCache::Get(ClientContext &context, const HiveScanInfo &scan) {
	{
		annotated_lock_guard<annotated_mutex> guard(prefetch_lock);
		if (!registered_scans.empty()) {
			vector<shared_ptr<const HiveScanInfo>> scans;
			for (auto &registered : registered_scans) {
				auto alive = registered.lock();
				if (alive) {
					scans.push_back(std::move(alive));
				}
			}
			registered_scans.clear();
			Prefetch(context, scan, scans);
		}
	}
	auto &catalog = GetHiveCatalog(context, scan);
	return Resolve(context, catalog, scan, [&]() {
		return make_shared_ptr<const vector<HivePartitionInfo>>(
		    catalog.Metastore().GetPartitions(context, scan.database_name, scan.table_name));
	});
}

shared_ptr<HivePartitionsByName> HivePartitionCache::ByName(ClientContext &context, HiveCatalog &catalog,
                                                            const HiveScanInfo &scan) {
	auto entry =
	    query_cache.GetHiveTable(HiveQueryCache::TableKey(scan.catalog_name, scan.database_name, scan.table_name));
	annotated_lock_guard<annotated_mutex> guard(entry->lock);
	if (!entry->by_name) {
		auto transaction_cache = HiveTransactionCache::Of(context, catalog);
		entry->by_name = transaction_cache ? transaction_cache->GetPartitionsByName(scan.database_name, scan.table_name)
		                                   : make_shared_ptr<HivePartitionsByName>();
	}
	return entry->by_name;
}

//! GetPartitionsByNames in requests of PARTITIONS_PER_REQUEST, hive_partition_load_parallelism at a time
static unordered_map<string, HivePartitionInfo> FetchPartitionsByNames(ClientContext &context, HiveMetastore &metastore,
                                                                       const HiveScanInfo &scan,
                                                                       const vector<HivePartitionName> &names,
                                                                       idx_t &requests) {
	requests = (names.size() + PARTITIONS_PER_REQUEST - 1) / PARTITIONS_PER_REQUEST;
	vector<unordered_map<string, HivePartitionInfo>> batches(requests);
	vector<std::function<void()>> calls;
	for (idx_t i = 0; i < requests; i++) {
		calls.push_back([&, i]() {
			auto begin = names.begin() + static_cast<int64_t>(i * PARTITIONS_PER_REQUEST);
			auto end =
			    names.begin() + static_cast<int64_t>(MinValue<idx_t>((i + 1) * PARTITIONS_PER_REQUEST, names.size()));
			batches[i] = metastore.GetPartitionsByNames(context, scan.database_name, scan.table_name,
			                                            vector<HivePartitionName>(begin, end));
		});
	}
	auto parallelism = metastore.ConcurrentCalls() ? GetIdxSetting(context, "hive_partition_load_parallelism") : 1;
	for (auto &error : HiveMetastore::RunConcurrently(context, parallelism, calls)) {
		if (error.HasError()) {
			error.Throw();
		}
	}
	unordered_map<string, HivePartitionInfo> result;
	for (auto &batch : batches) {
		for (auto &entry : batch) {
			result.emplace(entry.first, std::move(entry.second));
		}
	}
	return result;
}

shared_ptr<const vector<HivePartitionInfo>> HivePartitionCache::Candidates(ClientContext &context,
                                                                           const HiveScanInfo &scan, bool &complete) {
	auto &catalog = GetHiveCatalog(context, scan);
	auto all = Resolve(context, catalog, scan, []() { return nullptr; });
	complete = all != nullptr;
	if (complete) {
		return all;
	}
	auto &metastore = catalog.Metastore();
	return ByName(context, catalog, scan)
	    ->Listed([&]() { return metastore.GetPartitionNames(context, scan.database_name, scan.table_name); },
	             [&](const vector<HivePartitionName> &names) {
		             idx_t requests;
		             return FetchPartitionsByNames(context, metastore, scan, names, requests);
	             });
}

vector<HivePartitionInfo> HivePartitionCache::FetchByName(ClientContext &context, const HiveScanInfo &scan,
                                                          const vector<idx_t> &indexes) {
	auto &catalog = GetHiveCatalog(context, scan);
	HiveScanEvent event(scan.Describe(), scan.scan_id, "partitions");
	idx_t fetched = 0;
	idx_t requests = 0;
	auto result = ByName(context, catalog, scan)
	                  ->Fetch(
	                      indexes,
	                      [&](const vector<HivePartitionName> &names) {
		                      return FetchPartitionsByNames(context, catalog.Metastore(), scan, names, requests);
	                      },
	                      fetched);
	event.partitions = indexes.size();
	event.partitions_read = result.size();
	event.Finish();
	event.detail = StringUtil::Format("by name: fetched %llu in %llu requests", fetched, requests);
	DUCKDB_LOG(context, HiveScanLogType, event);
	return result;
}

shared_ptr<const vector<HivePartitionInfo>> HivePartitionCache::FindFetched(const HiveScanInfo &scan,
                                                                            const vector<vector<string>> &values,
                                                                            const vector<string> &locations) {
	auto entry =
	    query_cache.FindHiveTable(HiveQueryCache::TableKey(scan.catalog_name, scan.database_name, scan.table_name));
	if (!entry) {
		return nullptr;
	}
	shared_ptr<HivePartitionsByName> by_name;
	{
		annotated_lock_guard<annotated_mutex> guard(entry->lock);
		by_name = entry->by_name;
	}
	if (!by_name) {
		return nullptr;
	}
	vector<HivePartitionInfo> result;
	for (idx_t i = 0; i < values.size(); i++) {
		HivePartitionInfo partition;
		if (!by_name->Find(values[i], partition) || partition.location != locations[i]) {
			return nullptr;
		}
		result.push_back(std::move(partition));
	}
	return make_shared_ptr<const vector<HivePartitionInfo>>(std::move(result));
}

void HivePartitionCache::RegisterScan(const shared_ptr<const HiveScanInfo> &scan) {
	annotated_lock_guard<annotated_mutex> guard(prefetch_lock);
	registered_scans.push_back(scan);
}

void HivePartitionCache::Clear() {
	annotated_lock_guard<annotated_mutex> guard(prefetch_lock);
	registered_scans.clear();
}

bool HivePartitionCache::PrefetchBatch(ClientContext &context, HiveCatalog &catalog, const string &identity,
                                       const vector<reference<const HiveScanInfo>> &batch) {
	vector<HivePartitionLoad> loads;
	vector<string> names;
	for (auto &scan : batch) {
		HivePartitionLoad load;
		load.database_name = scan.get().database_name;
		load.table_name = scan.get().table_name;
		loads.push_back(std::move(load));
		names.push_back(scan.get().Describe());
	}
	HiveScanEvent event(StringUtil::Join(names, ", "), 0, "prefetch");
	ErrorData failure;
	try {
		catalog.Metastore().GetPartitionsOfTables(context, loads);
	} catch (std::exception &ex) {
		failure = ErrorData(ex);
		if (failure.Type() == ExceptionType::INTERRUPT) {
			throw;
		}
	}
	idx_t loaded = 0;
	idx_t partitions = 0;
	bool throttled = false;
	for (idx_t i = 0; i < loads.size(); i++) {
		auto &load = loads[i];
		throttled = throttled || load.throttled;
		if (!failure.HasError() && load.error.HasError()) {
			failure = load.error;
		}
		if (!load.partitions) {
			continue;
		}
		loaded++;
		partitions += load.partitions->size();
		Resolve(context, catalog, batch[i], [&]() { return load.partitions; });
	}
	event.partitions = partitions;
	event.Finish();
	event.detail = StringUtil::Format("loaded %llu of %llu tables", loaded, loads.size());
	if (loaded < loads.size()) {
		event.detail += "; the others load when their scans need them";
		if (failure.HasError()) {
			event.detail += ": " + failure.RawMessage();
		}
	}
	if (throttled) {
		auto cooldown = GetIdxSetting(context, "hive_partition_load_cooldown");
		event.detail += StringUtil::Format("; %s throttled the requests: no prefetch against this catalog for %llu s",
		                                   catalog.Metastore().ServiceName(), cooldown);
		MetastoreThrottledCatalogs::Get().Throttled(identity);
	}
	DUCKDB_LOG(context, HiveScanLogType, event);
	return loaded == loads.size();
}

void HivePartitionCache::Prefetch(ClientContext &context, const HiveScanInfo &loading,
                                  const vector<shared_ptr<const HiveScanInfo>> &scans) {
	auto parallelism = GetIdxSetting(context, "hive_partition_load_parallelism");
	if (parallelism <= 1) {
		return;
	}
	// per catalog, one scan of each table no cache holds
	map<string, vector<reference<const HiveScanInfo>>> by_catalog;
	unordered_set<string> seen;
	for (auto &scan : scans) {
		auto &info = *scan;
		// a scan that pruned before its partitions were fetched holds them
		if (&info != &loading && info.PartitionsLoaded()) {
			continue;
		}
		if (!seen.insert(HiveQueryCache::TableKey(info.catalog_name, info.database_name, info.table_name)).second) {
			continue;
		}
		auto &catalog = GetHiveCatalog(context, info);
		if (Resolve(context, catalog, info, []() { return nullptr; })) {
			continue;
		}
		by_catalog[info.catalog_name].push_back(info);
	}
	auto cooldown = GetIdxSetting(context, "hive_partition_load_cooldown");
	for (auto &entry : by_catalog) {
		auto &tables = entry.second;
		if (tables.size() < 2) {
			// nothing to gain: the table loads when its scan first needs it
			continue;
		}
		auto &catalog = GetHiveCatalog(context, tables[0].get());
		string identity;
		try {
			identity = catalog.Metastore().Identity(context);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			if (error.Type() == ExceptionType::INTERRUPT) {
				throw;
			}
			HiveScanEvent event(entry.first, 0, "prefetch");
			event.Finish();
			event.detail = StringUtil::Format("skipped %llu tables: the %s catalog id is unknown: %s", tables.size(),
			                                  catalog.Metastore().ServiceName(), error.RawMessage());
			DUCKDB_LOG(context, HiveScanLogType, event);
			continue;
		}
		if (MetastoreThrottledCatalogs::Get().CoolingDown(identity, cooldown)) {
			HiveScanEvent event(entry.first, 0, "prefetch");
			event.Finish();
			event.detail = StringUtil::Format("skipped %llu tables: %s throttled a prefetch against this catalog "
			                                  "less than %llu s ago",
			                                  tables.size(), catalog.Metastore().ServiceName(), cooldown);
			DUCKDB_LOG(context, HiveScanLogType, event);
			continue;
		}
		for (idx_t start = 0; start < tables.size(); start += parallelism) {
			auto end = MinValue<idx_t>(start + parallelism, tables.size());
			vector<reference<const HiveScanInfo>> batch(tables.begin() + static_cast<int64_t>(start),
			                                            tables.begin() + static_cast<int64_t>(end));
			if (!PrefetchBatch(context, catalog, identity, batch)) {
				break;
			}
		}
	}
}

} // namespace duckdb
