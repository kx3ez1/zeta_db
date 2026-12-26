#include <gtest/gtest.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern "C" {
#include "engine.h"
#include "wal.h"
}

const char *test_wal_path = "test_crud_gtest_wal.log";

static void query_cb(const char *key, const RawValue *val, void *user_data) {
    (void)key;
    (void)val;
    int *count = (int*)user_data;
    (*count)++;
}

TEST(CRUDTest, OperationsAndRecovery) {
    unlink(test_wal_path);

    // 1. Initialize Engine (Create)
    CoreEngine *db = engine_init(test_wal_path);
    ASSERT_NE(db, nullptr);

    // 2. Create Operation
    bool ok = engine_put(db, "alpha_star", VAL_STRING, "Centauri", 9);
    EXPECT_TRUE(ok);
    
    ok = engine_put(db, "beta_star", VAL_STRING, "Hydri", 6);
    EXPECT_TRUE(ok);

    // 3. Read Operation
    RawValue *val = engine_get(db, "alpha_star");
    ASSERT_NE(val, nullptr);
    EXPECT_EQ(val->type, VAL_STRING);
    EXPECT_STREQ((char*)val->data, "Centauri");

    // 4. Update Operation
    ok = engine_put(db, "alpha_star", VAL_STRING, "Centauri Prime", 15);
    EXPECT_TRUE(ok);

    val = engine_get(db, "alpha_star");
    ASSERT_NE(val, nullptr);
    EXPECT_STREQ((char*)val->data, "Centauri Prime");

    // 5. Delete Operation
    ok = engine_delete(db, "alpha_star");
    EXPECT_TRUE(ok);

    val = engine_get(db, "alpha_star");
    EXPECT_EQ(val, nullptr);

    // 6. Recovery Test (Create again, shutdown, reload)
    engine_put(db, "gamma_star", VAL_STRING, "Crucis", 7);
    engine_shutdown(db);

    // Re-initialize using the same log
    db = engine_init(test_wal_path);
    ASSERT_NE(db, nullptr);

    // Check recovered keys
    val = engine_get(db, "gamma_star");
    ASSERT_NE(val, nullptr);
    EXPECT_STREQ((char*)val->data, "Crucis");

    // Check that deleted key is still deleted
    val = engine_get(db, "alpha_star");
    EXPECT_EQ(val, nullptr);

    val = engine_get(db, "beta_star");
    ASSERT_NE(val, nullptr);
    EXPECT_STREQ((char*)val->data, "Hydri");

    // 7. Filter Queries
    int query_count = 0;
    engine_search(db, "Hydri", "substring", &query_count, query_cb);
    EXPECT_EQ(query_count, 0); // "Hydri" is a value, not a key; should not match anymore.

    int query_count_beta = 0;
    engine_search(db, "beta", "substring", &query_count_beta, query_cb);
    EXPECT_EQ(query_count_beta, 1); // "beta_star" contains "beta", should match.

    engine_shutdown(db);
    unlink(test_wal_path);
}

// PUT with size 0 is a tombstone: it must delete an existing key.
TEST(CRUDTest, EmptyValueIsTombstone) {
    unlink(test_wal_path);
    CoreEngine *db = engine_init(test_wal_path);
    ASSERT_NE(db, nullptr);

    EXPECT_TRUE(engine_put(db, "tomb_key", VAL_STRING, "data", 5));
    RawValue *val = engine_get(db, "tomb_key");
    ASSERT_NE(val, nullptr);

    EXPECT_TRUE(engine_put(db, "tomb_key", VAL_STRING, "", 0));
    val = engine_get(db, "tomb_key");
    EXPECT_EQ(val, nullptr);

    engine_shutdown(db);
    unlink(test_wal_path);
}

// OCC versions must survive shutdown/recovery so CAS clients keep guarantees.
TEST(CRUDTest, VersionPersistenceAcrossRecovery) {
    unlink(test_wal_path);
    CoreEngine *db = engine_init(test_wal_path);
    ASSERT_NE(db, nullptr);

    EXPECT_TRUE(engine_put(db, "ver_key", VAL_STRING, "one", 4));
    RawValue *val = engine_get(db, "ver_key");
    ASSERT_NE(val, nullptr);
    EXPECT_EQ(val->version, 1U);

    // CAS update bumps to 2
    EXPECT_TRUE(engine_cas_put(db, "ver_key", VAL_STRING, "two", 4, 1));
    val = engine_get(db, "ver_key");
    ASSERT_NE(val, nullptr);
    EXPECT_EQ(val->version, 2U);

    engine_shutdown(db);

    db = engine_init(test_wal_path);
    ASSERT_NE(db, nullptr);
    val = engine_get(db, "ver_key");
    ASSERT_NE(val, nullptr);
    EXPECT_STREQ((char*)val->data, "two");
    EXPECT_EQ(val->version, 2U); // version restored from WAL, not reset

    // Next CAS with the restored version succeeds
    EXPECT_TRUE(engine_cas_put(db, "ver_key", VAL_STRING, "three", 6, 2));
    val = engine_get(db, "ver_key");
    ASSERT_NE(val, nullptr);
    EXPECT_EQ(val->version, 3U);

    engine_shutdown(db);
    unlink(test_wal_path);
}

TEST(CRUDTest, EngineStatistics) {
    unlink(test_wal_path);
    CoreEngine *db = engine_init(test_wal_path);
    ASSERT_NE(db, nullptr);

    EngineStats stats;
    engine_get_stats(db, &stats);
    EXPECT_EQ(stats.num_gets, 0);
    EXPECT_EQ(stats.num_get_misses, 0);
    EXPECT_EQ(stats.num_puts, 0);
    EXPECT_EQ(stats.num_deletes, 0);
    EXPECT_EQ(stats.total_keys, 0);
    EXPECT_EQ(stats.total_value_bytes, 0);

    // Write a key
    engine_put(db, "key1", VAL_STRING, "value1", 7); // size = 7
    engine_get_stats(db, &stats);
    EXPECT_EQ(stats.num_puts, 1);
    EXPECT_EQ(stats.total_keys, 1);
    EXPECT_EQ(stats.total_value_bytes, 7);

    // Get key (success)
    engine_get(db, "key1");
    engine_get_stats(db, &stats);
    EXPECT_EQ(stats.num_gets, 1);
    
    // Get key (miss)
    engine_get(db, "nonexistent");
    engine_get_stats(db, &stats);
    EXPECT_EQ(stats.num_gets, 2);
    EXPECT_EQ(stats.num_get_misses, 1);

    // Overwrite key
    engine_put(db, "key1", VAL_STRING, "val2", 5); // size change: 7 -> 5
    engine_get_stats(db, &stats);
    EXPECT_EQ(stats.num_puts, 2);
    EXPECT_EQ(stats.total_keys, 1);
    EXPECT_EQ(stats.total_value_bytes, 5);

    // CAS test
    // Conflict
    bool cas_ok = engine_cas_put(db, "key1", VAL_STRING, "val3", 5, 999);
    EXPECT_FALSE(cas_ok);
    engine_get_stats(db, &stats);
    EXPECT_EQ(stats.num_cas_conflict, 1);
    EXPECT_EQ(stats.num_cas_success, 0);

    // Success (current version after init and overwrite is 2)
    RawValue *v = engine_get(db, "key1");
    ASSERT_NE(v, nullptr);
    uint64_t current_ver = v->version;
    
    cas_ok = engine_cas_put(db, "key1", VAL_STRING, "val3", 5, current_ver);
    EXPECT_TRUE(cas_ok);
    engine_get_stats(db, &stats);
    EXPECT_EQ(stats.num_cas_conflict, 1);
    EXPECT_EQ(stats.num_cas_success, 1);

    // Delete
    engine_delete(db, "key1");
    engine_get_stats(db, &stats);
    EXPECT_EQ(stats.num_deletes, 1);
    EXPECT_EQ(stats.total_keys, 0);
    EXPECT_EQ(stats.total_value_bytes, 0);

    // Check shard keys sums up to total_keys
    uint64_t total_shard_keys = 0;
    for (int i = 0; i < 16; i++) {
        total_shard_keys += stats.keys_per_shard[i];
    }
    EXPECT_EQ(total_shard_keys, 0);

    engine_shutdown(db);
    unlink(test_wal_path);
}

