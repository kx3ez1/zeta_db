#include <gtest/gtest.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <chrono>
#include <vector>
#include <string>
#include <random>

extern "C" {
#include "engine.h"
}

const char *benchmark_wal_path = "test_key_benchmark_wal.log";

TEST(KeyAvailabilityBenchmark, RunBenchmark) {
    // Clean up past WAL
    unlink(benchmark_wal_path);

    // Number of keys and queries
    const int NUM_KEYS = 10000;
    const int NUM_QUERIES = 500000;

    printf("\n==================================================\n");
    printf("  KEY AVAILABILITY BENCHMARK (10K KEYS)\n");
    printf("==================================================\n");

    // We will run the benchmark for two value sizes:
    // 1. Small values (16 bytes)
    // 2. Large values (4096 bytes)
    size_t value_sizes[] = {16, 4096};

    for (size_t val_size : value_sizes) {
        printf("\n--- Testing with Value Size: %zu bytes ---\n", val_size);

        // Initialize engine
        CoreEngine *db = engine_init(benchmark_wal_path);
        ASSERT_NE(db, nullptr);

        // Pre-create keys to avoid overhead of string construction during timing
        std::vector<std::string> keys;
        keys.reserve(NUM_KEYS);
        for (int i = 0; i < NUM_KEYS; i++) {
            keys.push_back("key_" + std::to_string(i));
        }

        // Construct value payload
        std::vector<char> value_payload(val_size, 'a');

        // 1. Benchmark insertion of 10k keys
        printf("Inserting %d keys (bulk load with engine_put_raw)...\n", NUM_KEYS);
        auto start_insert = std::chrono::high_resolution_clock::now();
        for (int i = 0; i < NUM_KEYS; i++) {
            engine_put_raw(db, keys[i].c_str(), VAL_STRING, value_payload.data(), val_size);
        }
        auto end_insert = std::chrono::high_resolution_clock::now();
        std::chrono::duration<double, std::milli> insert_duration = end_insert - start_insert;
        printf("Inserted 10k keys in %.2f ms (%.2f ops/sec)\n", 
               insert_duration.count(), (NUM_KEYS / insert_duration.count()) * 1000.0);

        // Generate query pool (50% hits, 50% misses)
        std::vector<std::string> query_keys;
        query_keys.reserve(NUM_QUERIES);
        
        std::mt19937 rng(42);
        std::uniform_int_distribution<int> dist_existing(0, NUM_KEYS - 1);
        std::uniform_int_distribution<int> dist_missing(NUM_KEYS, NUM_KEYS * 2);
        std::uniform_int_distribution<int> dist_type(0, 1);

        for (int i = 0; i < NUM_QUERIES; i++) {
            if (dist_type(rng) == 0) {
                query_keys.push_back(keys[dist_existing(rng)]);
            } else {
                query_keys.push_back("missing_" + std::to_string(dist_missing(rng)));
            }
        }

        // 2. Benchmark engine_get (traditional check)
        printf("Benchmarking engine_get() for existence check (%d queries)...\n", NUM_QUERIES);
        volatile int get_hits = 0;
        auto start_get = std::chrono::high_resolution_clock::now();
        for (int i = 0; i < NUM_QUERIES; i++) {
            RawValue *val = engine_get(db, query_keys[i].c_str());
            if (val != nullptr) {
                get_hits++;
            }
        }
        auto end_get = std::chrono::high_resolution_clock::now();
        std::chrono::duration<double, std::milli> get_duration = end_get - start_get;
        double get_ops_sec = (NUM_QUERIES / get_duration.count()) * 1000.0;
        printf("  Total Time: %.2f ms\n", get_duration.count());
        printf("  Throughput: %.2f ops/sec\n", get_ops_sec);
        printf("  Hits found: %d / %d\n", get_hits, NUM_QUERIES);

        // 3. Benchmark engine_exists (new lightweight check)
        printf("Benchmarking engine_exists() for existence check (%d queries)...\n", NUM_QUERIES);
        volatile int exists_hits = 0;
        auto start_exists = std::chrono::high_resolution_clock::now();
        for (int i = 0; i < NUM_QUERIES; i++) {
            if (engine_exists(db, query_keys[i].c_str())) {
                exists_hits++;
            }
        }
        auto end_exists = std::chrono::high_resolution_clock::now();
        std::chrono::duration<double, std::milli> exists_duration = end_exists - start_exists;
        double exists_ops_sec = (NUM_QUERIES / exists_duration.count()) * 1000.0;
        printf("  Total Time: %.2f ms\n", exists_duration.count());
        printf("  Throughput: %.2f ops/sec\n", exists_ops_sec);
        printf("  Hits found: %d / %d\n", exists_hits, NUM_QUERIES);

        // Verification
        EXPECT_EQ(get_hits, exists_hits);

        // Compare speedup
        double speedup = exists_ops_sec / get_ops_sec;
        printf("Result: engine_exists() is %.2fx faster than engine_get() for existence checks!\n", speedup);

        // Shutdown and clean up for this iteration
        engine_shutdown(db);
        unlink(benchmark_wal_path);
    }
    printf("==================================================\n\n");
}
