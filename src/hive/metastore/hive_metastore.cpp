#include "hive/metastore/hive_metastore.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_executor.hpp"

namespace duckdb {

bool HiveMetastore::GetPartition(ClientContext &context, const string &database_name, const string &table_name,
                                 const vector<string> &values, HivePartitionInfo &result) {
	HivePartitionDetails details;
	if (!GetPartition(context, database_name, table_name, values, details)) {
		return false;
	}
	result = std::move(static_cast<HivePartitionInfo &>(details));
	return true;
}

set<vector<string>> HiveMetastore::ExistingPartitions(ClientContext &context, const string &database_name,
                                                      const string &table_name,
                                                      const vector<vector<string>> &partitions) {
	set<vector<string>> result;
	for (auto &entry : PartitionLocations(context, database_name, table_name, partitions)) {
		result.insert(entry.first);
	}
	return result;
}

namespace {

struct MetastoreCalls {
	explicit MetastoreCalls(const vector<std::function<void()>> &calls) : calls(calls), errors(calls.size()) {
	}

	//! Runs the next call until none is left or one failed
	void Run() {
		while (!failed) {
			auto index = next++;
			if (index >= calls.size()) {
				return;
			}
			try {
				calls[index]();
			} catch (std::exception &ex) {
				errors[index] = ErrorData(ex);
				failed = true;
			}
		}
	}

	const vector<std::function<void()>> &calls;
	vector<ErrorData> errors;
	atomic<idx_t> next {0};
	atomic<bool> failed {false};
};

class MetastoreCallsTask : public BaseExecutorTask {
public:
	MetastoreCallsTask(TaskExecutor &executor, MetastoreCalls &calls) : BaseExecutorTask(executor), calls(calls) {
	}

	void ExecuteTask() override {
		calls.Run();
	}
	string TaskType() const override {
		return "MetastoreCallsTask";
	}

private:
	MetastoreCalls &calls;
};

} // namespace

vector<ErrorData> HiveMetastore::RunConcurrently(ClientContext &context, idx_t parallelism,
                                                 const vector<std::function<void()>> &calls) {
	MetastoreCalls state(calls);
	auto tasks = MinValue<idx_t>(parallelism, calls.size());
	if (tasks <= 1) {
		state.Run();
	} else {
		// blocking network calls: on the async pool, not the threads that run queries
		TaskExecutor executor(context, TaskSchedulerType::ASYNC);
		for (idx_t i = 0; i < tasks; i++) {
			executor.ScheduleTask(make_uniq<MetastoreCallsTask>(executor, state));
		}
		executor.WorkOnTasks();
	}
	for (auto &error : state.errors) {
		if (error.HasError() && error.Type() == ExceptionType::INTERRUPT) {
			error.Throw();
		}
	}
	return std::move(state.errors);
}

void HiveMetastore::GetPartitionsOfTables(ClientContext &context, vector<HivePartitionLoad> &tables) {
	vector<std::function<void()>> calls;
	for (auto &table : tables) {
		calls.push_back([&]() {
			try {
				table.partitions = make_shared_ptr<const vector<HivePartitionInfo>>(
				    GetPartitions(context, table.database_name, table.table_name));
			} catch (MetastoreException &ex) {
				table.throttled = ex.throttled;
				throw;
			}
		});
	}
	auto errors = RunConcurrently(context, ConcurrentCalls() ? tables.size() : 1, calls);
	for (idx_t i = 0; i < tables.size(); i++) {
		tables[i].error = std::move(errors[i]);
	}
}

} // namespace duckdb
