/*
 *     Copyright 2026-Present Couchbase, Inc.
 *
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

/**
 * @file
 *
 * forestdb_indexer_bench benchmarks ForestDB through its public C API with
 * the workload of the Couchbase secondary indexer (GSI) with its ForestDB
 * storage (indexing/secondary/indexer/forestdb_*.go, mirrored by the Go
 * program in tests/indexer_workload).
 *
 * The program only uses the C API which is common to the old (pre
 * modernization) and the current library, and it links against the
 * shared library, so the very same binary can be run against both
 * libraries (with LD_LIBRARY_PATH / DYLD_LIBRARY_PATH) to compare them.
 * See README.md.
 *
 * Every index partition is a ForestDB file opened the way fdbSlice does
 * it, with a handle for the writes, one for the compaction and a read only
 * one for the statistics, and the KV stores "main" (the index entries),
 * "back" (docid -> index entry, not for primary indexes) and "default"
 * (the list of persisted snapshots). The benchmark runs in two phases:
 *
 * - load: the initial index build. A single writer thread per partition
 *   inserts all documents (in random order), creating in-memory snapshots
 *   and committing persisted snapshots at the indexer's intervals.
 * - mutate: the incremental phase. The writers apply a stream of
 *   document mutations (upserts with a new key, unchanged upserts,
 *   upserts of a "missing" key, and deletes), while reader threads clone
 *   the latest snapshot and scan it with iterators (equality, range and
 *   full scans) and a compactor thread per partition compacts the file
 *   with fdb_compact_upto() when it is fragmented enough.
 *
 * Afterwards everything is committed and closed, and the files are
 * reopened (timed) and the number of index entries verified.
 */

#include <libforestdb/forestdb.h>

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <charconv>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <dlfcn.h>
#include <sys/resource.h>
#endif

namespace {

using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;
using std::chrono::nanoseconds;
using std::chrono::seconds;

/** The key in the "default" KV store with the persisted snapshots. */
constexpr std::string_view snapshotListKey = "snapshots-list";

/**
 * Size of the key buffer of the documents used by the iterators (the
 * indexer pre-allocates a buffer of its maximum index entry size).
 */
constexpr size_t iteratorKeyBufferSize = 8192;

/** The number of errors which are logged before the rest are counted. */
constexpr uint64_t maxLoggedErrors = 20;

/** Return the current time in nanoseconds on the steady clock. */
uint64_t nowNs() {
    return static_cast<uint64_t>(std::chrono::duration_cast<nanoseconds>(
                                         Clock::now().time_since_epoch())
                                         .count());
}

/**
 * A small, fast pseudo random number generator (splitmix64), so the
 * benchmark's own overhead stays low and a run is repeatable from its
 * seed.
 */
class Random {
public:
    /**
     * Create a generator for one stream of a run.
     *
     * @param seed The seed of the run
     * @param stream Identifies the stream (partition and thread)
     */
    Random(uint64_t seed, uint64_t stream)
        : state(seed ^ (stream * 0xd1b54a32d192ed03ULL)) {
        // Mix the state a bit, as neighbouring streams differ little
        next();
        next();
    }

    /** Return the next 64 bit random number. */
    uint64_t next() {
        uint64_t value = (state += 0x9e3779b97f4a7c15ULL);
        value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
        value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
        return value ^ (value >> 31);
    }

    /** Return a random number in [0, bound) (0 if bound is 0). */
    uint64_t below(uint64_t bound) {
        return bound == 0 ? 0 : next() % bound;
    }

    /** Return a random percentage in [0, 100). */
    unsigned int percent() {
        return static_cast<unsigned int>(below(100));
    }

private:
    uint64_t state;
};

/**
 * A latency histogram with log-linear buckets (16 per power of two, so
 * the error of a percentile is at most ~6%), recording nanoseconds.
 */
class Histogram {
public:
    /** Record a value. */
    void record(uint64_t value) {
        ++counts[index(value)];
        ++count;
        sum += value;
        max = std::max(max, value);
        min = std::min(min, value);
    }

    /** Add all values recorded in another histogram. */
    void merge(const Histogram& other) {
        for (size_t idx = 0; idx < counts.size(); ++idx) {
            counts[idx] += other.counts[idx];
        }
        count += other.count;
        sum += other.sum;
        max = std::max(max, other.max);
        min = std::min(min, other.min);
    }

    /** Return the number of recorded values. */
    uint64_t samples() const {
        return count;
    }

    /** Return the mean of the recorded values (0 if there are none). */
    double mean() const {
        return count == 0
                       ? 0.0
                       : static_cast<double>(sum) / static_cast<double>(count);
    }

    /** Return the largest recorded value (0 if there are none). */
    uint64_t maximum() const {
        return max;
    }

    /** Return the sum of the recorded values. */
    uint64_t total() const {
        return sum;
    }

    /**
     * Return the value at the given percentile (an upper bound of the
     * bucket it is in).
     *
     * @param percentile The percentile, in [0, 100]
     */
    uint64_t percentile(double percentile) const {
        if (count == 0) {
            return 0;
        }
        auto target = static_cast<uint64_t>(
                std::ceil(percentile / 100.0 * static_cast<double>(count)));
        target = std::clamp<uint64_t>(target, 1, count);
        uint64_t seen = 0;
        for (size_t idx = 0; idx < counts.size(); ++idx) {
            seen += counts[idx];
            if (seen >= target) {
                return std::clamp(lowerBound(idx + 1) - 1, min, max);
            }
        }
        return max;
    }

private:
    static constexpr int subBucketBits = 4;
    static constexpr uint64_t subBuckets = 1 << subBucketBits;

    static size_t index(uint64_t value) {
        if (value < subBuckets) {
            return static_cast<size_t>(value);
        }
        const int msb = 63 - std::countl_zero(value);
        const uint64_t sub =
                (value >> (msb - subBucketBits)) & (subBuckets - 1);
        return static_cast<size_t>(((msb - subBucketBits + 1) * subBuckets) +
                                   sub);
    }

    static uint64_t lowerBound(size_t idx) {
        if (idx < subBuckets) {
            return idx;
        }
        const int msb = static_cast<int>(idx / subBuckets) + subBucketBits - 1;
        if (msb >= 64) {
            return UINT64_MAX;
        }
        const uint64_t sub = idx % subBuckets;
        return (subBuckets + sub) << (msb - subBucketBits);
    }

    std::array<uint64_t, 64 * subBuckets> counts{};
    uint64_t count = 0;
    uint64_t sum = 0;
    uint64_t max = 0;
    uint64_t min = UINT64_MAX;
};

/** Format a duration in nanoseconds with a suitable unit. */
std::string formatNs(double ns) {
    if (ns < 1e3) {
        return fmt::format("{:.0f}ns", ns);
    }
    if (ns < 1e6) {
        return fmt::format("{:.1f}us", ns / 1e3);
    }
    if (ns < 1e9) {
        return fmt::format("{:.2f}ms", ns / 1e6);
    }
    return fmt::format("{:.2f}s", ns / 1e9);
}

/** Format a size in bytes with a suitable unit. */
std::string formatBytes(uint64_t bytes) {
    const auto value = static_cast<double>(bytes);
    if (bytes < 1024) {
        return fmt::format("{}B", bytes);
    }
    if (bytes < 1024 * 1024) {
        return fmt::format("{:.1f}KiB", value / 1024);
    }
    if (bytes < 1024ULL * 1024 * 1024) {
        return fmt::format("{:.1f}MiB", value / (1024 * 1024));
    }
    return fmt::format("{:.2f}GiB", value / (1024 * 1024 * 1024));
}

/** Return a one line summary of a latency histogram. */
std::string summarize(const Histogram& histogram) {
    if (histogram.samples() == 0) {
        return "n=0";
    }
    return fmt::format(
            "n={} mean {} p50 {} p90 {} p99 {} p99.9 {} max {}",
            histogram.samples(),
            formatNs(histogram.mean()),
            formatNs(static_cast<double>(histogram.percentile(50))),
            formatNs(static_cast<double>(histogram.percentile(90))),
            formatNs(static_cast<double>(histogram.percentile(99))),
            formatNs(static_cast<double>(histogram.percentile(99.9))),
            formatNs(static_cast<double>(histogram.maximum())));
}

/**
 * A minimal JSON object writer for the machine readable results (values
 * are numbers, strings without special characters, or nested objects).
 */
class JsonObject {
public:
    /** Add a numeric member. */
    JsonObject& add(std::string_view key, double value) {
        members.emplace_back(fmt::format("\"{}\": {}", key, value));
        return *this;
    }

    /** Add an integer member. */
    JsonObject& add(std::string_view key, uint64_t value) {
        members.emplace_back(fmt::format("\"{}\": {}", key, value));
        return *this;
    }

    /** Add a string member. */
    JsonObject& add(std::string_view key, std::string_view value) {
        std::string escaped;
        for (const char ch : value) {
            if (ch == '"' || ch == '\\') {
                escaped.push_back('\\');
            }
            escaped.push_back(ch);
        }
        members.emplace_back(fmt::format(R"("{}": "{}")", key, escaped));
        return *this;
    }

    /** Add a nested object. */
    JsonObject& add(std::string_view key, const JsonObject& value) {
        members.emplace_back(fmt::format("\"{}\": {}", key, value.str()));
        return *this;
    }

    /** Add the summary of a latency histogram (in nanoseconds). */
    JsonObject& add(std::string_view key, const Histogram& histogram) {
        JsonObject object;
        object.add("count", histogram.samples())
                .add("mean_ns", histogram.mean())
                .add("p50_ns", histogram.percentile(50))
                .add("p90_ns", histogram.percentile(90))
                .add("p99_ns", histogram.percentile(99))
                .add("p99_9_ns", histogram.percentile(99.9))
                .add("max_ns", histogram.maximum());
        return add(key, object);
    }

    /** Return the object as a JSON string. */
    std::string str() const {
        std::string result = "{";
        for (size_t idx = 0; idx < members.size(); ++idx) {
            if (idx > 0) {
                result += ", ";
            }
            result += members[idx];
        }
        return result + "}";
    }

private:
    std::vector<std::string> members;
};

/** The scan kinds a reader performs. */
enum class ScanKind : size_t { Equality, Range, Full };

constexpr size_t numScanKinds = 3;

constexpr std::array<std::string_view, numScanKinds> scanKindNames = {
        "equality", "range", "full"};

/** The benchmark options (see usage()). */
struct Options {
    std::string dir = "indexer_bench.data";
    seconds duration{60};
    int partitions = 4;
    int primary = 0;
    uint64_t docs = 250000;
    uint64_t keyspace = 25000;
    int maxPad = 32;
    int readers = 2;
    uint64_t rate = 0;
    milliseconds inmem{200};
    milliseconds persist{5000};
    milliseconds compactCheck{5000};
    int minFrag = 30;
    uint64_t compactMinSize = 0;
    bool compaction = true;
    uint64_t bufferCache = 256ULL * 1024 * 1024;
    uint64_t walSize = 4096;
    int maxWriterLockProb = 20;
    int maxRollbacks = 5;
    int keepHeaders = 0;
    bool fullCompaction = false;
    unsigned int fullScanPct = 0;
    unsigned int rangeScanPct = 40;
    uint64_t rangeWidth = 0;
    uint64_t seed = 42;
    bool keep = false;
    seconds statsInterval{10};
    std::string json;
};

void usage(const char* name) {
    const Options defaults;
    fmt::print(stderr,
               "Usage: {} [options]\n"
               "\n"
               "Benchmark ForestDB with the workload of the Couchbase "
               "secondary indexer.\n"
               "\n"
               "Workload:\n"
               "  --partitions N      index partitions (files) [{}]\n"
               "  --primary N         how many of them are primary indexes "
               "[{}]\n"
               "  --docs N            documents per partition [{}]\n"
               "  --keyspace N        distinct secondary key values [{}]\n"
               "  --maxpad N          max padding of a secondary key [{}]\n"
               "  --duration T        length of the mutation phase [{}s]\n"
               "  --rate N            mutations/s per partition in the "
               "mutation phase (0: as fast as possible) [{}]\n"
               "  --readers N         scanning threads per partition [{}]\n"
               "  --full-scan-pct N   percentage of full scans [{}]\n"
               "  --range-scan-pct N  percentage of range scans (the rest "
               "are equality scans) [{}]\n"
               "  --range-width N     max secondary values in a range scan "
               "(0: keyspace/100) [{}]\n"
               "\n"
               "Indexer settings:\n"
               "  --inmem T           in-memory snapshot interval [{}ms]\n"
               "  --persist T         persisted snapshot interval [{}ms]\n"
               "  --buffercache SIZE  buffer cache size [{}]\n"
               "  --wal N             WAL threshold [{}]\n"
               "  --writer-lock-prob N  max_writer_lock_prob [{}]\n"
               "  --maxrollbacks N    persisted snapshots kept [{}]\n"
               "  --keepheaders N     DB headers kept (0: maxrollbacks+1, "
               "the indexer's setting) [{}]\n"
               "  --no-compaction     don't compact\n"
               "  --compact-check T   fragmentation check interval [{}ms]\n"
               "  --min-frag N        fragmentation (%) which triggers a "
               "compaction [{}]\n"
               "  --compact-min-size SIZE  minimum file size to compact "
               "[{}]\n"
               "  --fullcompaction    the indexer's \"full\" compaction mode "
               "(no block reuse)\n"
               "\n"
               "Other:\n"
               "  --dir PATH          directory for the database files "
               "(removed at start) [{}]\n"
               "  --seed N            random seed [{}]\n"
               "  --stats T           progress report interval (0: none) "
               "[{}s]\n"
               "  --json FILE         write the results as JSON to FILE\n"
               "  --keep              keep the database files\n"
               "\n"
               "T is a duration with a unit (ms, s, m, h; seconds without "
               "one), SIZE a size\nwith an optional suffix (K, M, G).\n",
               name,
               defaults.partitions,
               defaults.primary,
               defaults.docs,
               defaults.keyspace,
               defaults.maxPad,
               defaults.duration.count(),
               defaults.rate,
               defaults.readers,
               defaults.fullScanPct,
               defaults.rangeScanPct,
               defaults.rangeWidth,
               defaults.inmem.count(),
               defaults.persist.count(),
               formatBytes(defaults.bufferCache),
               defaults.walSize,
               defaults.maxWriterLockProb,
               defaults.maxRollbacks,
               defaults.keepHeaders,
               defaults.compactCheck.count(),
               defaults.minFrag,
               defaults.compactMinSize,
               defaults.dir,
               defaults.seed,
               defaults.statsInterval.count());
}

[[noreturn]] void badOption(const char* name, std::string_view message) {
    fmt::print(stderr, "{}\n\n", message);
    usage(name);
    std::exit(2);
}

std::optional<uint64_t> parseNumber(std::string_view text) {
    uint64_t value = 0;
    const auto* end = text.data() + text.size();
    auto [ptr, ec] = std::from_chars(text.data(), end, value);
    if (ec != std::errc() || ptr != end) {
        return std::nullopt;
    }
    return value;
}

std::optional<milliseconds> parseDuration(std::string_view text) {
    size_t digits = 0;
    while (digits < text.size() && text[digits] >= '0' && text[digits] <= '9') {
        ++digits;
    }
    const auto value = parseNumber(text.substr(0, digits));
    if (!value) {
        return std::nullopt;
    }
    const auto unit = text.substr(digits);
    if (unit == "ms") {
        return milliseconds(*value);
    }
    if (unit.empty() || unit == "s") {
        return seconds(*value);
    }
    if (unit == "m") {
        return std::chrono::minutes(*value);
    }
    if (unit == "h") {
        return std::chrono::hours(*value);
    }
    return std::nullopt;
}

std::optional<uint64_t> parseSize(std::string_view text) {
    uint64_t multiplier = 1;
    if (!text.empty()) {
        switch (text.back()) {
        case 'k':
        case 'K':
            multiplier = 1024;
            break;
        case 'm':
        case 'M':
            multiplier = 1024 * 1024;
            break;
        case 'g':
        case 'G':
            multiplier = 1024 * 1024 * 1024;
            break;
        default:
            break;
        }
        if (multiplier != 1) {
            text.remove_suffix(1);
        }
    }
    const auto value = parseNumber(text);
    if (!value) {
        return std::nullopt;
    }
    return *value * multiplier;
}

Options parseOptions(int argc, char** argv) {
    Options opts;
    const char* name = argv[0];
    for (int idx = 1; idx < argc; ++idx) {
        std::string_view arg = argv[idx];
        std::string_view value;
        bool hasValue = false;
        if (const auto eq = arg.find('='); eq != std::string_view::npos) {
            value = arg.substr(eq + 1);
            arg = arg.substr(0, eq);
            hasValue = true;
        }
        auto nextValue = [&]() -> std::string_view {
            if (hasValue) {
                return value;
            }
            if (idx + 1 >= argc) {
                badOption(name, fmt::format("{} needs a value", arg));
            }
            return argv[++idx];
        };
        auto number = [&]() -> uint64_t {
            const auto text = nextValue();
            const auto parsed = parseNumber(text);
            if (!parsed) {
                badOption(name,
                          fmt::format("invalid number for {}: {}", arg, text));
            }
            return *parsed;
        };
        auto integer = [&]() -> int {
            const auto parsed = number();
            if (parsed > static_cast<uint64_t>(INT32_MAX)) {
                badOption(name, fmt::format("{} is too large", arg));
            }
            return static_cast<int>(parsed);
        };
        auto duration = [&]() -> milliseconds {
            const auto text = nextValue();
            const auto parsed = parseDuration(text);
            if (!parsed) {
                badOption(
                        name,
                        fmt::format("invalid duration for {}: {}", arg, text));
            }
            return *parsed;
        };
        auto size = [&]() -> uint64_t {
            const auto text = nextValue();
            const auto parsed = parseSize(text);
            if (!parsed) {
                badOption(name,
                          fmt::format("invalid size for {}: {}", arg, text));
            }
            return *parsed;
        };

        if (arg == "--help" || arg == "-h") {
            usage(name);
            std::exit(0);
        }
        if (arg == "--dir") {
            opts.dir = std::string(nextValue());
        } else if (arg == "--duration") {
            opts.duration = std::chrono::duration_cast<seconds>(duration());
        } else if (arg == "--partitions") {
            opts.partitions = integer();
        } else if (arg == "--primary") {
            opts.primary = integer();
        } else if (arg == "--docs") {
            opts.docs = number();
        } else if (arg == "--keyspace") {
            opts.keyspace = number();
        } else if (arg == "--maxpad") {
            opts.maxPad = integer();
        } else if (arg == "--readers") {
            opts.readers = integer();
        } else if (arg == "--rate") {
            opts.rate = number();
        } else if (arg == "--full-scan-pct") {
            opts.fullScanPct = static_cast<unsigned int>(integer());
        } else if (arg == "--range-scan-pct") {
            opts.rangeScanPct = static_cast<unsigned int>(integer());
        } else if (arg == "--range-width") {
            opts.rangeWidth = number();
        } else if (arg == "--inmem") {
            opts.inmem = duration();
        } else if (arg == "--persist") {
            opts.persist = duration();
        } else if (arg == "--buffercache") {
            opts.bufferCache = size();
        } else if (arg == "--wal") {
            opts.walSize = number();
        } else if (arg == "--writer-lock-prob") {
            opts.maxWriterLockProb = integer();
        } else if (arg == "--maxrollbacks") {
            opts.maxRollbacks = integer();
        } else if (arg == "--keepheaders") {
            opts.keepHeaders = integer();
        } else if (arg == "--no-compaction") {
            opts.compaction = false;
        } else if (arg == "--compact-check") {
            opts.compactCheck = duration();
        } else if (arg == "--min-frag") {
            opts.minFrag = integer();
        } else if (arg == "--compact-min-size") {
            opts.compactMinSize = size();
        } else if (arg == "--fullcompaction") {
            opts.fullCompaction = true;
        } else if (arg == "--seed") {
            opts.seed = number();
        } else if (arg == "--stats") {
            opts.statsInterval =
                    std::chrono::duration_cast<seconds>(duration());
        } else if (arg == "--json") {
            opts.json = std::string(nextValue());
        } else if (arg == "--keep") {
            opts.keep = true;
        } else {
            badOption(name, fmt::format("unknown option: {}", arg));
        }
    }

    if (opts.partitions < 1 || opts.primary < 0 ||
        opts.primary > opts.partitions || opts.docs < 1 || opts.keyspace < 1 ||
        opts.readers < 0 || opts.maxRollbacks < 1 ||
        opts.maxWriterLockProb > 100 || opts.minFrag > 100 ||
        opts.fullScanPct + opts.rangeScanPct > 100 || opts.inmem.count() <= 0 ||
        opts.persist.count() <= 0 || opts.compactCheck.count() <= 0 ||
        opts.docs > UINT32_MAX) {
        badOption(name, "invalid combination of options");
    }
    if (opts.keepHeaders == 0) {
        opts.keepHeaders = opts.maxRollbacks + 1;
    }
    if (opts.keepHeaders > 255) {
        badOption(name, "--keepheaders must be at most 255");
    }
    if (opts.rangeWidth == 0) {
        opts.rangeWidth = std::max<uint64_t>(1, opts.keyspace / 100);
    }
    return opts;
}

/**
 * Collects the errors returned by ForestDB. The first ones are logged,
 * and any error fails the run (as the numbers aren't comparable then).
 */
class ErrorLog {
public:
    /** Report an error. */
    void report(std::string_view message) {
        const auto num = count.fetch_add(1) + 1;
        if (num <= maxLoggedErrors) {
            fmt::print(stderr, "ERROR: {}\n", message);
        } else if (num == maxLoggedErrors + 1) {
            fmt::print(stderr, "ERROR: too many errors, not logging more\n");
        }
    }

    /**
     * Check the status of a ForestDB call, reporting it if it failed.
     *
     * @return true if the call succeeded
     */
    bool check(fdb_status status, std::string_view what) {
        if (status == FDB_RESULT_SUCCESS) {
            return true;
        }
        report(fmt::format("{}: {} ({})",
                           what,
                           fdb_error_msg(status),
                           static_cast<int>(status)));
        return false;
    }

    /** Return the number of errors. */
    uint64_t errors() const {
        return count.load();
    }

private:
    std::atomic<uint64_t> count{0};
};

/**
 * A flag which tells threads to stop, with an interruptible sleep.
 */
class StopFlag {
public:
    /** Request the threads to stop, and wake up the sleeping ones. */
    void stop() {
        {
            std::scoped_lock guard(mutex);
            stopped = true;
        }
        condition.notify_all();
    }

    /** Return true if a stop was requested. */
    bool isStopped() const {
        return stopped.load(std::memory_order_relaxed);
    }

    /**
     * Sleep for the given time or until a stop is requested.
     *
     * @return true if a stop was requested
     */
    template <typename Rep, typename Period>
    bool waitFor(std::chrono::duration<Rep, Period> timeout) {
        std::unique_lock<std::mutex> lock(mutex);
        return condition.wait_for(
                lock, timeout, [this] { return stopped.load(); });
    }

private:
    std::mutex mutex;
    std::condition_variable condition;
    std::atomic<bool> stopped{false};
};

/**
 * Closes the snapshot handles in the background (as the indexer does
 * when the last reader of a snapshot releases it), so neither the writer
 * nor the readers wait for it.
 */
class SnapshotCloser {
public:
    explicit SnapshotCloser(ErrorLog& errorLog)
        : errorLog(errorLog), thread([this] { run(); }) {
    }

    SnapshotCloser(const SnapshotCloser&) = delete;
    SnapshotCloser& operator=(const SnapshotCloser&) = delete;

    ~SnapshotCloser() {
        {
            std::scoped_lock guard(mutex);
            shutdown = true;
        }
        condition.notify_all();
        thread.join();
    }

    /** Queue a snapshot handle to be closed. */
    void close(fdb_kvs_handle* handle) {
        {
            std::scoped_lock guard(mutex);
            queue.push_back(handle);
        }
        condition.notify_all();
    }

    /** Wait until all queued handles are closed. */
    void drain() {
        std::unique_lock<std::mutex> lock(mutex);
        condition.wait(lock, [this] { return queue.empty() && !busy; });
    }

private:
    void run() {
        std::unique_lock<std::mutex> lock(mutex);
        while (true) {
            condition.wait(lock, [this] { return shutdown || !queue.empty(); });
            if (queue.empty()) {
                return;
            }
            auto* handle = queue.front();
            queue.pop_front();
            busy = true;
            lock.unlock();
            errorLog.check(fdb_kvs_close(handle), "close snapshot");
            lock.lock();
            busy = false;
            condition.notify_all();
        }
    }

    ErrorLog& errorLog;
    std::mutex mutex;
    std::condition_variable condition;
    std::deque<fdb_kvs_handle*> queue;
    bool busy = false;
    bool shutdown = false;
    std::thread thread;
};

/** A snapshot of the main index, which the readers scan. */
struct Snapshot {
    fdb_kvs_handle* handle = nullptr;
    /** FDB_SNAPSHOT_INMEM, or the seqnum of a persisted snapshot. */
    fdb_seqnum_t seqnum = 0;
    /**
     * Serializes the clones of the snapshot (the indexer's Go bindings
     * serialize all calls on a KV store handle).
     */
    std::mutex cloneLock;
};

/** What the indexer stores for every persisted snapshot. */
struct SnapshotInfo {
    uint64_t id = 0;
    fdb_seqnum_t mainSeq = 0;
    fdb_seqnum_t backSeq = 0;
    fdb_seqnum_t metaSeq = 0;
};

/**
 * The counters of a thread which the progress reports read while the
 * thread runs.
 */
struct alignas(64) Progress {
    std::atomic<uint64_t> mutations{0};
    std::atomic<uint64_t> scans{0};
};

/** The statistics of a writer thread. */
struct alignas(64) WriterStats {
    std::array<uint64_t, 4> operations{};
    uint64_t skipped = 0;
    Histogram mutation;
    Histogram inmemSnapshot;
    Histogram persistedSnapshot;
    Histogram commit;

    void merge(const WriterStats& other) {
        for (size_t idx = 0; idx < operations.size(); ++idx) {
            operations[idx] += other.operations[idx];
        }
        skipped += other.skipped;
        mutation.merge(other.mutation);
        inmemSnapshot.merge(other.inmemSnapshot);
        persistedSnapshot.merge(other.persistedSnapshot);
        commit.merge(other.commit);
    }
};

/** The statistics of a reader thread. */
struct alignas(64) ReaderStats {
    std::array<Histogram, numScanKinds> scan;
    std::array<uint64_t, numScanKinds> keys{};
    /** Cloning the snapshot and initializing the iterator. */
    Histogram open;

    void merge(const ReaderStats& other) {
        for (size_t idx = 0; idx < numScanKinds; ++idx) {
            scan[idx].merge(other.scan[idx]);
            keys[idx] += other.keys[idx];
        }
        open.merge(other.open);
    }
};

/** The statistics of a compactor thread. */
struct CompactorStats {
    uint64_t checks = 0;
    uint64_t belowThreshold = 0;
    uint64_t noSnapshot = 0;
    uint64_t noMarker = 0;
    uint64_t compactions = 0;
    uint64_t aborted = 0;
    uint64_t bytesBefore = 0;
    uint64_t bytesAfter = 0;
    Histogram duration;

    void merge(const CompactorStats& other) {
        checks += other.checks;
        belowThreshold += other.belowThreshold;
        noSnapshot += other.noSnapshot;
        noMarker += other.noMarker;
        compactions += other.compactions;
        aborted += other.aborted;
        bytesBefore += other.bytesBefore;
        bytesAfter += other.bytesAfter;
        duration.merge(other.duration);
    }
};

/** The kinds of document mutations (as sent by the projector). */
enum class Operation : size_t {
    /** Set a new secondary key for the document. */
    Upsert,
    /** An upsert with the current secondary key (skipped). */
    Unchanged,
    /** An upsert where the indexed field is missing (a delete). */
    Missing,
    /** Delete the document. */
    Delete
};

constexpr std::array<std::string_view, 4> operationNames = {
        "upsert", "unchanged", "missing", "delete"};

/** A document mutation. */
struct Mutation {
    Operation operation = Operation::Upsert;
    uint64_t doc = 0;
    uint64_t value = 0;
    int pad = 0;
};

/** Store the document id of document number doc in out. */
void docId(std::string& out, uint64_t doc) {
    out.clear();
    fmt::format_to(std::back_inserter(out), "doc-{:010}", doc);
}

/**
 * Store the main index key of a secondary index entry in out, the way
 * the indexer builds it: the encoded secondary key followed by the docid
 * (so the entries with the same secondary key are unique). The secondary
 * key is a zero padded number (so a range of numbers is a range of keys)
 * followed by padding of a variable length, to vary the key size.
 */
void secondaryKey(std::string& out,
                  uint64_t value,
                  int pad,
                  std::string_view docid) {
    out.clear();
    fmt::format_to(std::back_inserter(out), "{:010}", value);
    for (int idx = 0; idx < pad; ++idx) {
        out.push_back(static_cast<char>('a' + ((value + idx) % 26)));
    }
    out.push_back('\0');
    out.append(docid);
}

/** Return the start key of a scan of the secondary values >= low. */
std::string rangeStart(uint64_t low) {
    return fmt::format("{:010}", low);
}

/** Return the (inclusive) end key of a scan of the values <= high. */
std::string rangeEnd(uint64_t high) {
    auto key = fmt::format("{:010}", high);
    key.push_back('\xff');
    return key;
}

/** Compare two keys like ForestDB's default (memcmp) ordering. */
int compareKeys(const void* key, size_t keylen, std::string_view other) {
    const int result =
            std::memcmp(key, other.data(), std::min(keylen, other.size()));
    if (result != 0) {
        return result;
    }
    if (keylen == other.size()) {
        return 0;
    }
    return keylen < other.size() ? -1 : 1;
}

/**
 * An index partition, which mimics the indexer's fdbSlice: one ForestDB
 * file with the main index, the back index and the snapshot list.
 */
class Partition {
public:
    Partition(int id,
              bool primary,
              const Options& opts,
              ErrorLog& errorLog,
              SnapshotCloser& closer)
        : id(id),
          primary(primary),
          opts(opts),
          errorLog(errorLog),
          closer(closer),
          dir(std::filesystem::path(opts.dir) /
              fmt::format("partition-{}", id)),
          present(opts.docs, 0) {
        std::filesystem::create_directories(dir);
        currentFile = filename(0);
    }

    Partition(const Partition&) = delete;
    Partition& operator=(const Partition&) = delete;

    /** Return true if this is a primary index. */
    bool isPrimary() const {
        return primary;
    }

    /** Return the number of documents which are expected to be indexed. */
    uint64_t liveDocuments() const {
        return live;
    }

    /**
     * Open the file handles and KV stores (as NewForestDBSlice does).
     *
     * @return true on success
     */
    bool open() {
        auto config = fileConfig();
        auto status = fdb_open(&dbfile, currentFile.c_str(), &config);
        if (status == FDB_RESULT_NO_DB_HEADERS) {
            // Nothing was ever committed: the indexer starts over
            std::filesystem::remove(currentFile);
            status = fdb_open(&dbfile, currentFile.c_str(), &config);
        }
        if (!check(status, "open " + currentFile)) {
            return false;
        }
        if (!check(fdb_open(&compactFd, currentFile.c_str(), &config),
                   "open for compaction")) {
            return false;
        }
        auto statConfig = fileConfig();
        statConfig.flags = FDB_OPEN_FLAG_RDONLY;
        if (!check(fdb_open(&statFd, currentFile.c_str(), &statConfig),
                   "open read only")) {
            return false;
        }
        auto kvsConfig = fdb_get_default_kvs_config();
        if (!check(fdb_kvs_open(dbfile, &main, "main", &kvsConfig),
                   "open main")) {
            return false;
        }
        if (!primary && !check(fdb_kvs_open(dbfile, &back, "back", &kvsConfig),
                               "open back")) {
            return false;
        }
        return check(fdb_kvs_open(dbfile, &meta, "default", &kvsConfig),
                     "open default");
    }

    /**
     * Close all KV stores and files (as tryCloseFdbSlice does). The
     * snapshots must have been released and closed.
     */
    void close() {
        auto closeKvs = [this](fdb_kvs_handle*& handle, std::string_view what) {
            if (handle != nullptr) {
                check(fdb_kvs_close(handle), fmt::format("close {}", what));
                handle = nullptr;
            }
        };
        auto closeFile = [this](fdb_file_handle*& handle,
                                std::string_view what) {
            if (handle != nullptr) {
                check(fdb_close(handle), fmt::format("close {}", what));
                handle = nullptr;
            }
        };
        closeKvs(main, "main");
        closeKvs(back, "back");
        closeKvs(meta, "default");
        closeFile(statFd, "stat file");
        closeFile(compactFd, "compaction file");
        closeFile(dbfile, "file");
    }

    /** Return the size of the current file (0 if it can't be read). */
    uint64_t fileSize() {
        std::scoped_lock guard(statLock);
        fdb_file_info info{};
        if (statFd == nullptr ||
            !check(fdb_get_file_info(statFd, &info), "file info")) {
            return 0;
        }
        return info.file_size;
    }

    /**
     * Create a snapshot for the readers (NewSnapshot followed by the
     * snapshot open of the indexer's storage manager), committing it
     * first for a persisted snapshot. Must be called by the writer.
     */
    void createSnapshot(bool commit, WriterStats& stats) {
        const auto start = nowNs();
        SnapshotInfo info{.id = nextSnapshotId++,
                          .mainSeq = lastSeqnum(main, "main")};
        if (!primary) {
            info.backSeq = lastSeqnum(back, "back");
        }

        fdb_seqnum_t seqnum = FDB_SNAPSHOT_INMEM;
        if (commit) {
            {
                std::scoped_lock guard(metaLock);
                // The seqnum of the update of the snapshot list below
                info.metaSeq = lastSeqnum(meta, "default") + 1;
            }
            infos.push_back(info);
            if (infos.size() > static_cast<size_t>(opts.maxRollbacks)) {
                infos.erase(infos.begin());
            }
            writeSnapshotList();
            const auto commitStart = nowNs();
            check(fdb_commit(dbfile, FDB_COMMIT_MANUAL_WAL_FLUSH), "commit");
            stats.commit.record(nowNs() - commitStart);
            if (info.mainSeq != 0) {
                seqnum = info.mainSeq;
            }
        }

        fdb_kvs_handle* handle = nullptr;
        if (!check(fdb_snapshot_open(main, &handle, seqnum), "open snapshot")) {
            return;
        }
        std::shared_ptr<Snapshot> snapshot(
                new Snapshot{.handle = handle, .seqnum = seqnum},
                [this](Snapshot* snap) {
                    closer.close(snap->handle);
                    delete snap;
                });
        {
            std::scoped_lock guard(snapshotLock);
            std::swap(latest, snapshot);
        }
        // The previous snapshot (now in snapshot) is released here
        snapshot.reset();
        (commit ? stats.persistedSnapshot : stats.inmemSnapshot)
                .record(nowNs() - start);
    }

    /** Release the latest snapshot (so it can be closed). */
    void releaseSnapshot() {
        std::shared_ptr<Snapshot> snapshot;
        std::scoped_lock guard(snapshotLock);
        std::swap(latest, snapshot);
    }

    /**
     * The initial index build: insert all documents in random order,
     * with snapshots at the configured intervals, and persist a snapshot
     * at the end.
     */
    void runLoad(WriterStats& stats, Progress& progress, const StopFlag& stop) {
        Random random(opts.seed, (static_cast<uint64_t>(id) << 8) | 1);
        std::vector<uint32_t> order(opts.docs);
        for (uint32_t idx = 0; idx < order.size(); ++idx) {
            order[idx] = idx;
        }
        for (size_t idx = order.size() - 1; idx > 0; --idx) {
            std::swap(order[idx], order[random.below(idx + 1)]);
        }
        size_t next = 0;
        runWriter(stats, progress, stop, 0, [&]() -> std::optional<Mutation> {
            if (next == order.size()) {
                return std::nullopt;
            }
            return Mutation{.operation = Operation::Upsert,
                            .doc = order[next++],
                            .value = random.below(opts.keyspace),
                            .pad = static_cast<int>(random.below(
                                    static_cast<uint64_t>(opts.maxPad) + 1))};
        });
        // The end of the initial build is persisted
        createSnapshot(true, stats);
    }

    /**
     * The incremental phase: apply a stream of mutations of random
     * documents until stopped.
     */
    void runMutations(WriterStats& stats,
                      Progress& progress,
                      const StopFlag& stop) {
        Random random(opts.seed, (static_cast<uint64_t>(id) << 8) | 2);
        createSnapshot(false, stats);
        runWriter(stats,
                  progress,
                  stop,
                  opts.rate,
                  [&]() -> std::optional<Mutation> {
                      Mutation mutation{.doc = random.below(opts.docs)};
                      const auto roll = random.percent();
                      if (roll < 75) {
                          mutation.operation = Operation::Upsert;
                          mutation.value = random.below(opts.keyspace);
                          mutation.pad = static_cast<int>(random.below(
                                  static_cast<uint64_t>(opts.maxPad) + 1));
                      } else if (roll < 85) {
                          mutation.operation = Operation::Unchanged;
                      } else if (roll < 90) {
                          mutation.operation = Operation::Missing;
                      } else {
                          mutation.operation = Operation::Delete;
                      }
                      return mutation;
                  });
    }

    /**
     * A reader (a query scanning the index) until stopped: it clones the
     * latest snapshot and scans it with an iterator, the way the
     * indexer's ForestDBIterator and fdbSnapshot.Iterate() do.
     */
    void runReader(ReaderStats& stats,
                   Progress& progress,
                   int reader,
                   const StopFlag& stop) {
        Random random(opts.seed,
                      (static_cast<uint64_t>(id) << 8) |
                              (16 + static_cast<uint64_t>(reader)));
        std::vector<char> keyBuffer(iteratorKeyBufferSize);
        while (!stop.isStopped()) {
            std::shared_ptr<Snapshot> snapshot;
            {
                std::scoped_lock guard(snapshotLock);
                snapshot = latest;
            }
            if (!snapshot) {
                std::this_thread::sleep_for(milliseconds(1));
                continue;
            }
            scan(stats, progress, random, *snapshot, keyBuffer);
        }
    }

    /**
     * The compactor: check the fragmentation every check interval and
     * compact when it is above the threshold (as the indexer's
     * compaction manager does), until stopped.
     */
    void runCompactor(CompactorStats& stats, StopFlag& stop) {
        while (!stop.waitFor(opts.compactCheck)) {
            ++stats.checks;
            uint64_t size = 0;
            uint64_t used = 0;
            {
                std::scoped_lock guard(statLock);
                fdb_file_info info{};
                if (!check(fdb_get_file_info(statFd, &info), "file info")) {
                    continue;
                }
                size = info.file_size;
                used = fdb_estimate_space_used(statFd);
            }
            const uint64_t frag =
                    size == 0 ? 0 : (size - std::min(used, size)) * 100 / size;
            if (std::cmp_less(frag, opts.minFrag) ||
                size < opts.compactMinSize) {
                ++stats.belowThreshold;
                continue;
            }
            compact(stats, size);
        }
    }

    /**
     * Count the entries of the main index (and the back index), and
     * compare them with the number of indexed documents.
     *
     * @return The number of entries in the main index
     */
    uint64_t verify() {
        fdb_iterator* iterator = nullptr;
        uint64_t found = 0;
        const auto status = fdb_iterator_init(
                main, &iterator, nullptr, 0, nullptr, 0, FDB_ITR_NO_DELETES);
        if (status == FDB_RESULT_SUCCESS) {
            fdb_doc* doc = nullptr;
            while (fdb_iterator_get(iterator, &doc) == FDB_RESULT_SUCCESS) {
                fdb_doc_free(doc);
                doc = nullptr;
                ++found;
                if (fdb_iterator_next(iterator) != FDB_RESULT_SUCCESS) {
                    break;
                }
            }
            check(fdb_iterator_close(iterator), "close iterator");
        } else if (status != FDB_RESULT_ITERATOR_FAIL) {
            check(status, "iterator init for verification");
        }
        if (found != live) {
            errorLog.report(fmt::format(
                    "partition {}: the main index has {} entries, expected {}",
                    id,
                    found,
                    live));
        }
        if (!primary) {
            fdb_kvs_info info{};
            if (check(fdb_get_kvs_info(back, &info), "back index info") &&
                info.doc_count != live) {
                errorLog.report(fmt::format(
                        "partition {}: the back index has {} documents, "
                        "expected {}",
                        id,
                        info.doc_count,
                        live));
            }
        }
        return found;
    }

private:
    bool check(fdb_status status, std::string_view what) {
        if (status == FDB_RESULT_SUCCESS) {
            return true;
        }
        return errorLog.check(status,
                              fmt::format("partition {}: {}", id, what));
    }

    std::string filename(int number) const {
        return (dir / fmt::format("data.fdb.{}", number)).string();
    }

    /** Return the configuration the indexer opens its files with. */
    fdb_config fileConfig() const {
        auto config = fdb_get_default_config();
        config.durability_opt = FDB_DRB_ASYNC;
        config.buffercache_size = opts.bufferCache;
        config.max_writer_lock_prob =
                static_cast<size_t>(opts.maxWriterLockProb);
        config.wal_threshold = opts.walSize;
        config.num_keeping_headers = static_cast<size_t>(opts.keepHeaders);
        if (opts.fullCompaction) {
            config.block_reusing_threshold = 0;
        }
        return config;
    }

    fdb_seqnum_t lastSeqnum(fdb_kvs_handle* handle, std::string_view what) {
        fdb_kvs_info info{};
        if (!check(fdb_get_kvs_info(handle, &info),
                   fmt::format("{} info", what))) {
            return 0;
        }
        return info.last_seqnum;
    }

    /** Store the persisted snapshots (updateSnapshotsMeta). */
    void writeSnapshotList() {
        std::scoped_lock guard(metaLock);
        check(fdb_set_kv(meta,
                         snapshotListKey.data(),
                         snapshotListKey.size(),
                         infos.data(),
                         infos.size() * sizeof(SnapshotInfo)),
              "store snapshot list");
    }

    /** Read the persisted snapshots (getSnapshotsMeta). */
    std::vector<SnapshotInfo> readSnapshotList() {
        void* value = nullptr;
        size_t length = 0;
        fdb_status status;
        {
            std::scoped_lock guard(metaLock);
            status = fdb_get_kv(meta,
                                snapshotListKey.data(),
                                snapshotListKey.size(),
                                &value,
                                &length);
        }
        std::vector<SnapshotInfo> result;
        if (status == FDB_RESULT_KEY_NOT_FOUND) {
            return result;
        }
        if (!check(status, "read snapshot list")) {
            return result;
        }
        result.resize(length / sizeof(SnapshotInfo));
        if (!result.empty()) {
            std::memcpy(
                    result.data(), value, result.size() * sizeof(SnapshotInfo));
        }
        fdb_free_block(value);
        return result;
    }

    /**
     * Apply mutations until stopped or the mutation source is exhausted,
     * creating the snapshots at the configured intervals.
     *
     * @param rate Mutations per second (0 for as fast as possible)
     * @param source Returns the next mutation, or nullopt at the end
     */
    void runWriter(WriterStats& stats,
                   Progress& progress,
                   const StopFlag& stop,
                   uint64_t rate,
                   const std::function<std::optional<Mutation>()>& source) {
        const auto inmem =
                static_cast<uint64_t>(nanoseconds(opts.inmem).count());
        const auto persist =
                static_cast<uint64_t>(nanoseconds(opts.persist).count());
        const auto start = nowNs();
        uint64_t nextInmem = start + inmem;
        uint64_t nextPersist = start + persist;
        uint64_t applied = 0;
        while (!stop.isStopped()) {
            const auto mutation = source();
            if (!mutation) {
                break;
            }
            const auto before = nowNs();
            apply(*mutation, stats);
            auto now = nowNs();
            stats.mutation.record(now - before);
            ++stats.operations[static_cast<size_t>(mutation->operation)];
            ++applied;
            progress.mutations.store(applied, std::memory_order_relaxed);

            if (now >= nextInmem) {
                const bool commit = now >= nextPersist;
                createSnapshot(commit, stats);
                now = nowNs();
                nextInmem = now + inmem;
                if (commit) {
                    nextPersist = now + persist;
                }
            }
            if (rate != 0) {
                // Wait until it's time for the next mutation (when more
                // than a millisecond ahead, to keep the overhead low)
                const auto due = start + (applied * 1000000000ULL / rate);
                if (due > now + 1000000) {
                    std::this_thread::sleep_for(nanoseconds(due - now));
                }
            }
        }
    }

    void apply(const Mutation& mutation, WriterStats& stats) {
        docId(docid, mutation.doc);
        if (primary) {
            applyPrimary(mutation);
        } else {
            applySecondary(mutation, stats);
        }
    }

    /**
     * Apply a mutation to a secondary index the way the indexer's
     * insertSecIndex() and delete() do.
     */
    void applySecondary(const Mutation& mutation, WriterStats& stats) {
        void* value = nullptr;
        size_t length = 0;
        const auto status =
                fdb_get_kv(back, docid.data(), docid.size(), &value, &length);
        bool exists = false;
        if (status == FDB_RESULT_SUCCESS) {
            exists = true;
            oldKey.assign(static_cast<const char*>(value), length);
            fdb_free_block(value);
        } else if (status != FDB_RESULT_KEY_NOT_FOUND) {
            check(status, "get from back index");
            return;
        }

        bool hasKey = true;
        switch (mutation.operation) {
        case Operation::Upsert:
            secondaryKey(newKey, mutation.value, mutation.pad, docid);
            break;
        case Operation::Unchanged:
            hasKey = exists;
            newKey = oldKey;
            break;
        case Operation::Missing:
        case Operation::Delete:
            hasKey = false;
            break;
        }

        if (exists) {
            if (hasKey && oldKey == newKey) {
                ++stats.skipped;
                return;
            }
            check(fdb_del_kv(main, oldKey.data(), oldKey.size()),
                  "delete from main index");
            if (!hasKey) {
                check(fdb_del_kv(back, docid.data(), docid.size()),
                      "delete from back index");
                --live;
            }
        }
        if (!hasKey) {
            return;
        }
        check(fdb_set_kv(back,
                         docid.data(),
                         docid.size(),
                         newKey.data(),
                         newKey.size()),
              "set in back index");
        check(fdb_set_kv(main, newKey.data(), newKey.size(), nullptr, 0),
              "set in main index");
        if (!exists) {
            ++live;
        }
    }

    /**
     * Apply a mutation to a primary index (the docid is the key) the way
     * the indexer's insertPrimaryIndex() and delete() do.
     */
    void applyPrimary(const Mutation& mutation) {
        auto& isPresent = present[mutation.doc];
        if (mutation.operation == Operation::Delete ||
            mutation.operation == Operation::Missing) {
            check(fdb_del_kv(main, docid.data(), docid.size()),
                  "delete from main index");
            if (isPresent) {
                isPresent = 0;
                --live;
            }
            return;
        }
        void* value = nullptr;
        size_t length = 0;
        const auto status =
                fdb_get_kv(main, docid.data(), docid.size(), &value, &length);
        if (status == FDB_RESULT_SUCCESS) {
            fdb_free_block(value);
            return;
        }
        if (status != FDB_RESULT_KEY_NOT_FOUND) {
            check(status, "get from main index");
            return;
        }
        check(fdb_set_kv(main, docid.data(), docid.size(), nullptr, 0),
              "set in main index");
        if (!isPresent) {
            isPresent = 1;
            ++live;
        }
    }

    /** Scan a snapshot once. */
    void scan(ReaderStats& stats,
              Progress& progress,
              Random& random,
              Snapshot& snapshot,
              std::vector<char>& keyBuffer) {
        ScanKind kind = ScanKind::Equality;
        const auto roll = random.percent();
        if (roll < opts.fullScanPct) {
            kind = ScanKind::Full;
        } else if (roll < opts.fullScanPct + opts.rangeScanPct) {
            kind = ScanKind::Range;
        }

        std::string low;
        std::string high;
        if (kind != ScanKind::Full) {
            if (primary) {
                const auto first = random.below(opts.docs);
                const auto width =
                        kind == ScanKind::Equality
                                ? 0
                                : random.below((opts.docs / 100) + 1);
                docId(low, first);
                docId(high, std::min(first + width, opts.docs - 1));
            } else {
                const auto first = random.below(opts.keyspace);
                const auto width = kind == ScanKind::Equality
                                           ? 0
                                           : random.below(opts.rangeWidth);
                low = rangeStart(first);
                high = rangeEnd(std::min(first + width, opts.keyspace - 1));
            }
        }

        const auto start = nowNs();
        fdb_kvs_handle* clone = nullptr;
        fdb_status status;
        {
            std::scoped_lock guard(snapshot.cloneLock);
            status =
                    fdb_snapshot_open(snapshot.handle, &clone, snapshot.seqnum);
        }
        if (!check(status, "clone snapshot")) {
            return;
        }
        // The indexer seeks by starting the iterator at the low key, and
        // stops when it's past the high key.
        fdb_iterator* iterator = nullptr;
        status = fdb_iterator_init(clone,
                                   &iterator,
                                   low.empty() ? nullptr : low.data(),
                                   low.size(),
                                   nullptr,
                                   0,
                                   FDB_ITR_NO_DELETES);
        uint64_t found = 0;
        if (status == FDB_RESULT_SUCCESS) {
            stats.open.record(nowNs() - start);
            // The indexer reuses a pre-allocated document (and key buffer)
            fdb_doc* doc = nullptr;
            check(fdb_doc_create(&doc,
                                 keyBuffer.data(),
                                 keyBuffer.size(),
                                 nullptr,
                                 0,
                                 nullptr,
                                 0),
                  "create document");
            while (doc != nullptr) {
                status = fdb_iterator_get(iterator, &doc);
                if (status != FDB_RESULT_SUCCESS) {
                    if (status != FDB_RESULT_ITERATOR_FAIL) {
                        check(status, "iterator get");
                    }
                    break;
                }
                if (!high.empty() &&
                    compareKeys(doc->key, doc->keylen, high) > 0) {
                    break;
                }
                ++found;
                status = fdb_iterator_next(iterator);
                if (status != FDB_RESULT_SUCCESS) {
                    if (status != FDB_RESULT_ITERATOR_FAIL) {
                        check(status, "iterator next");
                    }
                    break;
                }
            }
            const auto elapsed = nowNs() - start;
            if (doc != nullptr) {
                fdb_doc_free(doc);
            }
            check(fdb_iterator_close(iterator), "close iterator");
            stats.scan[static_cast<size_t>(kind)].record(elapsed);
        } else if (status == FDB_RESULT_ITERATOR_FAIL) {
            // Nothing to scan
            stats.scan[static_cast<size_t>(kind)].record(nowNs() - start);
        } else {
            check(status, "iterator init");
        }
        check(fdb_kvs_close(clone), "close cloned snapshot");
        stats.keys[static_cast<size_t>(kind)] += found;
        progress.scans.fetch_add(1, std::memory_order_relaxed);
    }

    /**
     * Compact the file up to the newest snapshot marker which is older
     * than the oldest persisted snapshot (fdbSlice.Compact), with the
     * compaction handle, while the writer and the readers continue.
     */
    void compact(CompactorStats& stats, uint64_t sizeBefore) {
        const auto snapshots = readSnapshotList();
        if (snapshots.empty()) {
            ++stats.noSnapshot;
            return;
        }
        const auto metaSeq = snapshots.front().metaSeq;

        fdb_snapshot_info_t* markers = nullptr;
        uint64_t numMarkers = 0;
        if (!check(fdb_get_all_snap_markers(compactFd, &markers, &numMarkers),
                   "get snapshot markers")) {
            return;
        }
        std::optional<fdb_snapshot_marker_t> marker;
        for (uint64_t idx = 0; idx < numMarkers && !marker; ++idx) {
            const auto& snapshot = markers[idx];
            for (int64_t kvs = 0; kvs < snapshot.num_kvs_markers; ++kvs) {
                const auto& commitMarker = snapshot.kvs_markers[kvs];
                // The default KV store has no name
                if (commitMarker.kv_store_name == nullptr &&
                    commitMarker.seqnum < metaSeq) {
                    marker = snapshot.marker;
                    break;
                }
            }
        }
        check(fdb_free_snap_markers(markers, numMarkers),
              "free snapshot markers");
        if (!marker) {
            ++stats.noMarker;
            return;
        }

        const auto newFile = filename(fileNumber + 1);
        std::error_code ec;
        std::filesystem::remove(newFile, ec);
        const auto start = nowNs();
        const auto status =
                fdb_compact_upto(compactFd, newFile.c_str(), *marker);
        const auto elapsed = nowNs() - start;
        if (status == FDB_RESULT_COMPACTION_CANCELLATION ||
            status == FDB_RESULT_FAIL_BY_ROLLBACK) {
            ++stats.aborted;
            return;
        }
        if (!check(status, "compact to " + newFile)) {
            return;
        }
        ++fileNumber;
        currentFile = newFile;
        ++stats.compactions;
        stats.duration.record(elapsed);

        // The other handles follow the compacted file, but the indexer
        // reopens the read only handle used for the statistics
        auto statConfig = fileConfig();
        statConfig.flags = FDB_OPEN_FLAG_RDONLY;
        std::scoped_lock guard(statLock);
        check(fdb_close(statFd), "close stat file");
        statFd = nullptr;
        if (!check(fdb_open(&statFd, currentFile.c_str(), &statConfig),
                   "reopen stat file")) {
            statFd = nullptr;
            return;
        }
        fdb_file_info info{};
        if (check(fdb_get_file_info(statFd, &info), "file info")) {
            stats.bytesBefore += sizeBefore;
            stats.bytesAfter += info.file_size;
        }
    }

    const int id;
    const bool primary;
    const Options& opts;
    ErrorLog& errorLog;
    SnapshotCloser& closer;
    const std::filesystem::path dir;

    /** Owned by the compactor (and the main thread between phases). */
    int fileNumber = 0;
    std::string currentFile;

    /**
     * dbfile is used for the writes and commits, compactFd for the
     * compaction (so the writes continue concurrently) and statFd (read
     * only) for the statistics.
     */
    fdb_file_handle* dbfile = nullptr;
    fdb_file_handle* compactFd = nullptr;
    fdb_file_handle* statFd = nullptr;
    std::mutex statLock;

    fdb_kvs_handle* main = nullptr;
    fdb_kvs_handle* back = nullptr;
    fdb_kvs_handle* meta = nullptr;
    /** The meta KV store is used by the writer and the compactor. */
    std::mutex metaLock;

    std::mutex snapshotLock;
    std::shared_ptr<Snapshot> latest;

    // Owned by the writer
    std::vector<SnapshotInfo> infos;
    uint64_t nextSnapshotId = 0;
    uint64_t live = 0;
    /** For primary indexes: is the document indexed? */
    std::vector<uint8_t> present;
    std::string docid;
    std::string oldKey;
    std::string newKey;
};

/** CPU time and peak memory use of the process. */
struct ResourceUsage {
    double userSeconds = 0;
    double systemSeconds = 0;
    /** Peak resident set size in bytes (0 if unknown). */
    uint64_t maxRss = 0;

    static ResourceUsage now() {
        ResourceUsage usage;
#ifndef _WIN32
        rusage ru{};
        if (getrusage(RUSAGE_SELF, &ru) == 0) {
            usage.userSeconds =
                    static_cast<double>(ru.ru_utime.tv_sec) +
                    (static_cast<double>(ru.ru_utime.tv_usec) / 1e6);
            usage.systemSeconds =
                    static_cast<double>(ru.ru_stime.tv_sec) +
                    (static_cast<double>(ru.ru_stime.tv_usec) / 1e6);
#ifdef __APPLE__
            usage.maxRss = static_cast<uint64_t>(ru.ru_maxrss);
#else
            usage.maxRss = static_cast<uint64_t>(ru.ru_maxrss) * 1024;
#endif
        }
#endif
        return usage;
    }
};

/** Return the path of the loaded ForestDB library (if it can be found). */
std::string libraryPath() {
#ifndef _WIN32
    Dl_info info{};
    if (dladdr(reinterpret_cast<void*>(&fdb_open), &info) != 0 &&
        info.dli_fname != nullptr) {
        std::error_code ec;
        auto path = std::filesystem::canonical(info.dli_fname, ec);
        return ec ? std::string(info.dli_fname) : path.string();
    }
#endif
    return "unknown";
}

/** The results of a phase with writers (and maybe readers). */
struct PhaseResult {
    std::string name;
    double seconds = 0;
    ResourceUsage before;
    ResourceUsage after;
    WriterStats writers;
    ReaderStats readers;
    CompactorStats compactors;
};

void printPhase(const PhaseResult& result, bool withReaders) {
    const double secs = std::max(result.seconds, 1e-9);
    const auto mutations = result.writers.mutation.samples();
    fmt::print("\n== {} phase: {:.1f}s\n", result.name, result.seconds);
    fmt::print("  mutations:   {} ({:.0f}/s)",
               mutations,
               static_cast<double>(mutations) / secs);
    for (size_t idx = 0; idx < operationNames.size(); ++idx) {
        if (result.writers.operations[idx] != 0) {
            fmt::print(", {} {}",
                       operationNames[idx],
                       result.writers.operations[idx]);
        }
    }
    fmt::print(" (skipped {})\n", result.writers.skipped);
    fmt::print("    latency    {}\n", summarize(result.writers.mutation));
    fmt::print("  in-memory snapshots: {}\n",
               summarize(result.writers.inmemSnapshot));
    fmt::print("  persisted snapshots: {}\n",
               summarize(result.writers.persistedSnapshot));
    fmt::print("    commit     {}\n", summarize(result.writers.commit));
    if (withReaders) {
        uint64_t scans = 0;
        uint64_t keys = 0;
        for (size_t idx = 0; idx < numScanKinds; ++idx) {
            scans += result.readers.scan[idx].samples();
            keys += result.readers.keys[idx];
        }
        fmt::print("  scans:       {} ({:.0f}/s), {} keys ({:.0f}/s)\n",
                   scans,
                   static_cast<double>(scans) / secs,
                   keys,
                   static_cast<double>(keys) / secs);
        fmt::print("    open       {}\n", summarize(result.readers.open));
        for (size_t idx = 0; idx < numScanKinds; ++idx) {
            const auto& histogram = result.readers.scan[idx];
            if (histogram.samples() == 0) {
                continue;
            }
            fmt::print("    {:<10} {} ({:.1f} keys/scan)\n",
                       scanKindNames[idx],
                       summarize(histogram),
                       static_cast<double>(result.readers.keys[idx]) /
                               static_cast<double>(histogram.samples()));
        }
    }
    const auto& compactors = result.compactors;
    fmt::print(
            "  compaction:  {} done, {} aborted; checks {} (below "
            "threshold {}, no snapshot {}, no marker {})\n",
            compactors.compactions,
            compactors.aborted,
            compactors.checks,
            compactors.belowThreshold,
            compactors.noSnapshot,
            compactors.noMarker);
    if (compactors.compactions != 0) {
        fmt::print("    duration   {}; {} -> {}\n",
                   summarize(compactors.duration),
                   formatBytes(compactors.bytesBefore),
                   formatBytes(compactors.bytesAfter));
    }
    fmt::print(
            "  cpu:         user {:.1f}s, system {:.1f}s ({:.0f}% of a "
            "core)\n",
            result.after.userSeconds - result.before.userSeconds,
            result.after.systemSeconds - result.before.systemSeconds,
            100.0 *
                    (result.after.userSeconds - result.before.userSeconds +
                     result.after.systemSeconds - result.before.systemSeconds) /
                    secs);
}

JsonObject phaseJson(const PhaseResult& result) {
    const double secs = std::max(result.seconds, 1e-9);
    JsonObject operations;
    for (size_t idx = 0; idx < operationNames.size(); ++idx) {
        operations.add(operationNames[idx], result.writers.operations[idx]);
    }
    operations.add("skipped", result.writers.skipped);
    JsonObject scans;
    uint64_t totalScans = 0;
    uint64_t totalKeys = 0;
    for (size_t idx = 0; idx < numScanKinds; ++idx) {
        JsonObject kind;
        kind.add("latency", result.readers.scan[idx])
                .add("keys", result.readers.keys[idx]);
        scans.add(scanKindNames[idx], kind);
        totalScans += result.readers.scan[idx].samples();
        totalKeys += result.readers.keys[idx];
    }
    scans.add("open", result.readers.open)
            .add("scans", totalScans)
            .add("scans_per_sec", static_cast<double>(totalScans) / secs)
            .add("keys", totalKeys)
            .add("keys_per_sec", static_cast<double>(totalKeys) / secs);
    JsonObject compaction;
    compaction.add("compactions", result.compactors.compactions)
            .add("aborted", result.compactors.aborted)
            .add("checks", result.compactors.checks)
            .add("below_threshold", result.compactors.belowThreshold)
            .add("no_snapshot", result.compactors.noSnapshot)
            .add("no_marker", result.compactors.noMarker)
            .add("bytes_before", result.compactors.bytesBefore)
            .add("bytes_after", result.compactors.bytesAfter)
            .add("duration", result.compactors.duration);
    JsonObject json;
    json.add("seconds", result.seconds)
            .add("mutations", result.writers.mutation.samples())
            .add("mutations_per_sec",
                 static_cast<double>(result.writers.mutation.samples()) / secs)
            .add("operations", operations)
            .add("mutation_latency", result.writers.mutation)
            .add("inmem_snapshot", result.writers.inmemSnapshot)
            .add("persisted_snapshot", result.writers.persistedSnapshot)
            .add("commit", result.writers.commit)
            .add("scans", scans)
            .add("compaction", compaction)
            .add("cpu_user_sec",
                 result.after.userSeconds - result.before.userSeconds)
            .add("cpu_system_sec",
                 result.after.systemSeconds - result.before.systemSeconds);
    return json;
}

/** Run a phase and collect its statistics. */
class PhaseRunner {
public:
    PhaseRunner(std::string name,
                std::vector<std::unique_ptr<Partition>>& partitions,
                const Options& opts)
        : partitions(partitions),
          opts(opts),
          writerStats(partitions.size()),
          writerProgress(partitions.size()),
          readerStats(partitions.size() * static_cast<size_t>(opts.readers)),
          readerProgress(partitions.size() * static_cast<size_t>(opts.readers)),
          compactorStats(partitions.size()) {
        result.name = std::move(name);
    }

    /**
     * Run the phase.
     *
     * @param writer The writer of a partition
     * @param readers Whether to run readers
     * @param duration How long to run, or nullopt to run until the
     *                 writers are done
     */
    PhaseResult
    run(const std::function<void(
                Partition&, WriterStats&, Progress&, const StopFlag&)>& writer,
        bool readers,
        std::optional<seconds> duration) {
        result.before = ResourceUsage::now();
        const auto start = Clock::now();
        std::vector<std::thread> writerThreads;
        std::vector<std::thread> otherThreads;
        for (size_t part = 0; part < partitions.size(); ++part) {
            auto& partition = *partitions[part];
            writerThreads.emplace_back([this, &partition, &writer, part] {
                writer(partition,
                       writerStats[part],
                       writerProgress[part],
                       stopWriters);
            });
            if (opts.compaction) {
                otherThreads.emplace_back([this, &partition, part] {
                    partition.runCompactor(compactorStats[part], stopOthers);
                });
            }
            if (readers) {
                for (int reader = 0; reader < opts.readers; ++reader) {
                    const auto idx =
                            (part * static_cast<size_t>(opts.readers)) +
                            static_cast<size_t>(reader);
                    otherThreads.emplace_back([this, &partition, idx, reader] {
                        partition.runReader(readerStats[idx],
                                            readerProgress[idx],
                                            reader,
                                            stopOthers);
                    });
                }
            }
        }

        std::thread progress(
                [this, start, readers] { reportProgress(start, readers); });
        if (duration) {
            stopWriters.waitFor(*duration);
            stopWriters.stop();
        }
        for (auto& thread : writerThreads) {
            thread.join();
        }
        const auto end = Clock::now();
        stopOthers.stop();
        stopProgress.stop();
        for (auto& thread : otherThreads) {
            thread.join();
        }
        progress.join();
        result.after = ResourceUsage::now();
        result.seconds = std::chrono::duration<double>(end - start).count();
        for (const auto& stats : writerStats) {
            result.writers.merge(stats);
        }
        for (const auto& stats : readerStats) {
            result.readers.merge(stats);
        }
        for (const auto& stats : compactorStats) {
            result.compactors.merge(stats);
        }
        return std::move(result);
    }

private:
    void reportProgress(Clock::time_point start, bool readers) {
        if (opts.statsInterval.count() == 0) {
            return;
        }
        uint64_t lastMutations = 0;
        uint64_t lastScans = 0;
        auto last = start;
        while (!stopProgress.waitFor(opts.statsInterval)) {
            uint64_t mutations = 0;
            uint64_t scans = 0;
            for (const auto& counters : writerProgress) {
                mutations += counters.mutations.load(std::memory_order_relaxed);
            }
            for (const auto& counters : readerProgress) {
                scans += counters.scans.load(std::memory_order_relaxed);
            }
            const auto now = Clock::now();
            const double secs =
                    std::chrono::duration<double>(now - last).count();
            fmt::print("  [{} {:.0f}s] {:.0f} mutations/s",
                       result.name,
                       std::chrono::duration<double>(now - start).count(),
                       static_cast<double>(mutations - lastMutations) / secs);
            if (readers) {
                fmt::print(", {:.0f} scans/s",
                           static_cast<double>(scans - lastScans) / secs);
            }
            uint64_t size = 0;
            for (auto& partition : partitions) {
                size += partition->fileSize();
            }
            fmt::print(", files {}\n", formatBytes(size));
            std::fflush(stdout);
            lastMutations = mutations;
            lastScans = scans;
            last = now;
        }
    }

    std::vector<std::unique_ptr<Partition>>& partitions;
    const Options& opts;
    StopFlag stopWriters;
    StopFlag stopOthers;
    StopFlag stopProgress;
    std::vector<WriterStats> writerStats;
    std::vector<Progress> writerProgress;
    std::vector<ReaderStats> readerStats;
    std::vector<Progress> readerProgress;
    std::vector<CompactorStats> compactorStats;
    PhaseResult result;
};

uint64_t totalFileSize(std::vector<std::unique_ptr<Partition>>& partitions) {
    uint64_t size = 0;
    for (auto& partition : partitions) {
        size += partition->fileSize();
    }
    return size;
}

int run(const Options& opts) {
    ErrorLog errorLog;
    const auto library = libraryPath();
    fmt::print("ForestDB indexer benchmark\n");
    fmt::print(
            "  library:     {} (version {})\n", library, fdb_get_lib_version());
    fmt::print(
            "  workload:    {} partitions ({} primary) x {} docs, keyspace "
            "{}, maxpad {}, seed {}\n",
            opts.partitions,
            opts.primary,
            opts.docs,
            opts.keyspace,
            opts.maxPad,
            opts.seed);
    fmt::print(
            "  mutations:   {}s at {}, {} readers per partition (scans: "
            "{}% full, {}% range of up to {} values, rest equality)\n",
            opts.duration.count(),
            opts.rate == 0 ? std::string("max rate")
                           : fmt::format("{}/s per partition", opts.rate),
            opts.readers,
            opts.fullScanPct,
            opts.rangeScanPct,
            opts.rangeWidth);
    fmt::print(
            "  settings:    snapshots {}ms/{}ms, buffer cache {}, WAL {}, "
            "writer lock prob {}, headers {}, compaction {}\n",
            opts.inmem.count(),
            opts.persist.count(),
            formatBytes(opts.bufferCache),
            opts.walSize,
            opts.maxWriterLockProb,
            opts.keepHeaders,
            opts.compaction ? fmt::format("at {}% fragmentation{}",
                                          opts.minFrag,
                                          opts.fullCompaction ? " (full)" : "")
                            : std::string("off"));
    std::fflush(stdout);

    std::error_code ec;
    std::filesystem::remove_all(opts.dir, ec);
    if (ec) {
        fmt::print(stderr, "Failed to remove {}: {}\n", opts.dir, ec.message());
        return 1;
    }

    std::vector<std::unique_ptr<Partition>> partitions;
    std::optional<PhaseResult> load;
    std::optional<PhaseResult> mutate;
    double reopenSeconds = 0;
    uint64_t sizeAfterLoad = 0;
    uint64_t sizeAfterMutate = 0;
    uint64_t sizeFinal = 0;
    uint64_t indexed = 0;
    size_t cacheUsed = 0;
    {
        SnapshotCloser closer(errorLog);
        for (int part = 0; part < opts.partitions; ++part) {
            partitions.emplace_back(std::make_unique<Partition>(
                    part, part < opts.primary, opts, errorLog, closer));
            if (!partitions.back()->open()) {
                return 1;
            }
        }

        load = PhaseRunner("load", partitions, opts)
                       .run(
                               [](Partition& partition,
                                  WriterStats& stats,
                                  Progress& progress,
                                  const StopFlag& stop) {
                                   partition.runLoad(stats, progress, stop);
                               },
                               false,
                               std::nullopt);
        sizeAfterLoad = totalFileSize(partitions);
        printPhase(*load, false);
        fmt::print("  files:       {}\n", formatBytes(sizeAfterLoad));
        std::fflush(stdout);

        if (opts.duration.count() > 0) {
            mutate = PhaseRunner("mutate", partitions, opts)
                             .run(
                                     [](Partition& partition,
                                        WriterStats& stats,
                                        Progress& progress,
                                        const StopFlag& stop) {
                                         partition.runMutations(
                                                 stats, progress, stop);
                                     },
                                     opts.readers > 0,
                                     opts.duration);
            sizeAfterMutate = totalFileSize(partitions);
            printPhase(*mutate, opts.readers > 0);
            fmt::print("  files:       {}\n", formatBytes(sizeAfterMutate));
        }

        // Persist a final snapshot and close everything
        WriterStats finalStats;
        for (auto& partition : partitions) {
            partition->createSnapshot(true, finalStats);
            partition->releaseSnapshot();
        }
        closer.drain();
        cacheUsed = fdb_get_buffer_cache_used();
        for (auto& partition : partitions) {
            partition->close();
        }
    }

    // Reopen the files (as after an indexer restart) and verify them
    const auto reopenStart = Clock::now();
    bool reopened = true;
    for (auto& partition : partitions) {
        reopened = partition->open() && reopened;
    }
    reopenSeconds =
            std::chrono::duration<double>(Clock::now() - reopenStart).count();
    if (reopened) {
        for (auto& partition : partitions) {
            indexed += partition->verify();
        }
    }
    sizeFinal = totalFileSize(partitions);
    for (auto& partition : partitions) {
        partition->close();
    }
    errorLog.check(fdb_shutdown(), "shutdown");
    const auto usage = ResourceUsage::now();

    fmt::print("\n== end\n");
    fmt::print("  reopen:      {:.3f}s, {} index entries verified\n",
               reopenSeconds,
               indexed);
    fmt::print("  files:       {}\n", formatBytes(sizeFinal));
    fmt::print("  memory:      peak RSS {}, buffer cache used {}\n",
               formatBytes(usage.maxRss),
               formatBytes(cacheUsed));
    fmt::print("  cpu:         user {:.1f}s, system {:.1f}s\n",
               usage.userSeconds,
               usage.systemSeconds);

    if (!opts.json.empty()) {
        JsonObject options;
        options.add("partitions", static_cast<uint64_t>(opts.partitions))
                .add("primary", static_cast<uint64_t>(opts.primary))
                .add("docs", opts.docs)
                .add("keyspace", opts.keyspace)
                .add("maxpad", static_cast<uint64_t>(opts.maxPad))
                .add("duration_sec",
                     static_cast<uint64_t>(opts.duration.count()))
                .add("rate", opts.rate)
                .add("readers", static_cast<uint64_t>(opts.readers))
                .add("full_scan_pct", static_cast<uint64_t>(opts.fullScanPct))
                .add("range_scan_pct", static_cast<uint64_t>(opts.rangeScanPct))
                .add("range_width", opts.rangeWidth)
                .add("inmem_ms", static_cast<uint64_t>(opts.inmem.count()))
                .add("persist_ms", static_cast<uint64_t>(opts.persist.count()))
                .add("buffer_cache", opts.bufferCache)
                .add("wal", opts.walSize)
                .add("writer_lock_prob",
                     static_cast<uint64_t>(opts.maxWriterLockProb))
                .add("keep_headers", static_cast<uint64_t>(opts.keepHeaders))
                .add("compaction", static_cast<uint64_t>(opts.compaction))
                .add("min_frag", static_cast<uint64_t>(opts.minFrag))
                .add("seed", opts.seed);
        JsonObject json;
        json.add("library", library)
                .add("version", std::string_view(fdb_get_lib_version()))
                .add("options", options);
        if (load) {
            json.add("load", phaseJson(*load));
        }
        if (mutate) {
            json.add("mutate", phaseJson(*mutate));
        }
        JsonObject end;
        end.add("reopen_sec", reopenSeconds)
                .add("index_entries", indexed)
                .add("file_bytes_after_load", sizeAfterLoad)
                .add("file_bytes_after_mutate", sizeAfterMutate)
                .add("file_bytes_final", sizeFinal)
                .add("peak_rss_bytes", usage.maxRss)
                .add("buffer_cache_used_bytes",
                     static_cast<uint64_t>(cacheUsed))
                .add("cpu_user_sec", usage.userSeconds)
                .add("cpu_system_sec", usage.systemSeconds)
                .add("errors", errorLog.errors());
        json.add("end", end);
        auto* file = std::fopen(opts.json.c_str(), "w");
        if (file == nullptr) {
            fmt::print(stderr, "Failed to create {}\n", opts.json);
            return 1;
        }
        fmt::print(file, "{}\n", json.str());
        std::fclose(file);
    }

    if (errorLog.errors() != 0) {
        fmt::print("\nFAILED: {} errors (the numbers are not valid)\n",
                   errorLog.errors());
        return 1;
    }
    if (!opts.keep) {
        std::filesystem::remove_all(opts.dir, ec);
    }
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    try {
        return run(parseOptions(argc, argv));
    } catch (const std::exception& exception) {
        fmt::print(stderr, "Fatal error: {}\n", exception.what());
        return 1;
    }
}
