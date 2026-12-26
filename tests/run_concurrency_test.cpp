#include <gtest/gtest.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern "C" {
#include "engine.h"
#include "wal.h"
}

#define NUM_WORKERS 200
#define OPS_PER_WORKER 10

pthread_barrier_t sync_barrier;
CoreEngine *global_db = NULL;
const char *test_wal_path = "test_concurrency_gtest_wal.log";

class ConcurrencyTest : public ::testing::Test {
protected:
    void SetUp() override {
        unlink(test_wal_path);
        global_db = engine_init(test_wal_path);
        ASSERT_NE(global_db, nullptr);
    }

    void TearDown() override {
        if (global_db) {
            engine_shutdown(global_db);
            global_db = NULL;
        }
        unlink(test_wal_path);
    }
};

static void count_cb(const char *key, const RawValue *val, void *user_data) {
    (void)key;
    (void)val;
    int *count = (int*)user_data;
    (*count)++;
}

static int get_record_count(CoreEngine *db) {
    int count = 0;
    engine_scan(db, &count, count_cb);
    return count;
}

static void* concurrent_tx_worker(void* arg) {
    int id = *(int*)arg;
    free(arg);

    pthread_barrier_wait(&sync_barrier);

    for (int i = 0; i < OPS_PER_WORKER; i++) {
        char key[32];
        char val[32];
        snprintf(key, sizeof(key), "tx_key_%d_%d", id, i);
        snprintf(val, sizeof(val), "payload_%d", i);

        engine_put(global_db, key, VAL_STRING, val, strlen(val) + 1);
        
        if (i % 10 == 0) {
            RawValue* retrieved = engine_get(global_db, key);
            (void)retrieved;
        }
    }

    pthread_exit(NULL);
}

static void* concurrent_shared_key_worker(void* arg) {
    int id = *(int*)arg;
    free(arg);

    pthread_barrier_wait(&sync_barrier);

    for (int i = 0; i < OPS_PER_WORKER; i++) {
        char val[32];
        snprintf(val, sizeof(val), "thread_%d_op_%d", id, i);
        
        engine_put(global_db, "shared_key", VAL_STRING, val, strlen(val) + 1);

        RawValue* retrieved = engine_get(global_db, "shared_key");
        (void)retrieved;
    }

    pthread_exit(NULL);
}

TEST_F(ConcurrencyTest, IsolatedConcurrentWrites) {
    pthread_barrier_init(&sync_barrier, NULL, NUM_WORKERS);
    pthread_t threads[NUM_WORKERS];
    for (int i = 0; i < NUM_WORKERS; i++) {
        int* thread_id = (int*)malloc(sizeof(int));
        *thread_id = i;
        pthread_create(&threads[i], NULL, concurrent_tx_worker, thread_id);
    }
    for (int i = 0; i < NUM_WORKERS; i++) {
        pthread_join(threads[i], NULL);
    }
    pthread_barrier_destroy(&sync_barrier);

    int expected_total = NUM_WORKERS * OPS_PER_WORKER;
    int actual_total = get_record_count(global_db);
    EXPECT_EQ(actual_total, expected_total);
}

TEST_F(ConcurrencyTest, SharedKeyWrites) {
    pthread_barrier_init(&sync_barrier, NULL, NUM_WORKERS);
    pthread_t threads[NUM_WORKERS];
    for (int i = 0; i < NUM_WORKERS; i++) {
        int* thread_id = (int*)malloc(sizeof(int));
        *thread_id = i;
        pthread_create(&threads[i], NULL, concurrent_shared_key_worker, thread_id);
    }
    for (int i = 0; i < NUM_WORKERS; i++) {
        pthread_join(threads[i], NULL);
    }
    pthread_barrier_destroy(&sync_barrier);

    RawValue* final_val = engine_get(global_db, "shared_key");
    ASSERT_NE(final_val, nullptr);
    EXPECT_EQ(final_val->type, VAL_STRING);
}
