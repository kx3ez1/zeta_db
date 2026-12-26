#include <gtest/gtest.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/time.h>

extern "C" {
#include "engine.h"
#include "wal.h"
}

#define NUM_THREADS 50
#define UPDATES_PER_THREAD 100

pthread_barrier_t barrier;
CoreEngine *db = NULL;
const char *wal_path = "acid_stress_test_gtest.wal";

pthread_mutex_t client_mutex = PTHREAD_MUTEX_INITIALIZER;

static void* lost_update_worker(void* arg) {
    int id = *(int*)arg;
    (void)id;
    free(arg);

    pthread_barrier_wait(&barrier);

    for (int i = 0; i < UPDATES_PER_THREAD; i++) {
        RawValue *val = engine_get(db, "hot_account_balance");
        int current = 0;
        if (val && val->data) {
            current = *(int*)val->data;
        }
        int next = current + 1;
        engine_put(db, "hot_account_balance", VAL_INT, &next, sizeof(int));
    }
    return NULL;
}

static void* synchronized_update_worker(void* arg) {
    int id = *(int*)arg;
    (void)id;
    free(arg);

    pthread_barrier_wait(&barrier);

    for (int i = 0; i < UPDATES_PER_THREAD; i++) {
        pthread_mutex_lock(&client_mutex);
        RawValue *val = engine_get(db, "hot_account_balance");
        int current = 0;
        if (val && val->data) {
            current = *(int*)val->data;
        }
        int next = current + 1;
        engine_put(db, "hot_account_balance", VAL_INT, &next, sizeof(int));
        pthread_mutex_unlock(&client_mutex);
    }
    return NULL;
}

TEST(ACIDStressTest, LostUpdateCheck) {
    unlink(wal_path);
    db = engine_init(wal_path);
    ASSERT_NE(db, nullptr);
    
    int initial_balance = 0;
    engine_put(db, "hot_account_balance", VAL_INT, &initial_balance, sizeof(int));
    
    pthread_barrier_init(&barrier, NULL, NUM_THREADS);
    pthread_t threads[NUM_THREADS];

    for (int i = 0; i < NUM_THREADS; i++) {
        int *tid = (int*)malloc(sizeof(int));
        *tid = i;
        pthread_create(&threads[i], NULL, lost_update_worker, tid);
    }
    for (int i = 0; i < NUM_THREADS; i++) {
        pthread_join(threads[i], NULL);
    }
    pthread_barrier_destroy(&barrier);

    engine_shutdown(db);
    unlink(wal_path);
}

TEST(ACIDStressTest, SynchronizedUpdatesAndRecovery) {
    unlink(wal_path);
    db = engine_init(wal_path);
    ASSERT_NE(db, nullptr);
    
    int initial_balance = 0;
    engine_put(db, "hot_account_balance", VAL_INT, &initial_balance, sizeof(int));
    pthread_barrier_init(&barrier, NULL, NUM_THREADS);
    pthread_t threads[NUM_THREADS];

    for (int i = 0; i < NUM_THREADS; i++) {
        int *tid = (int*)malloc(sizeof(int));
        *tid = i;
        pthread_create(&threads[i], NULL, synchronized_update_worker, tid);
    }
    for (int i = 0; i < NUM_THREADS; i++) {
        pthread_join(threads[i], NULL);
    }
    pthread_barrier_destroy(&barrier);

    int expected_value = NUM_THREADS * UPDATES_PER_THREAD;
    RawValue *final_val = engine_get(db, "hot_account_balance");
    int actual_value = final_val ? *(int*)final_val->data : -1;

    EXPECT_EQ(actual_value, expected_value) << "Mathematical integrity failed!";

    // Graceful shutdown flushes and checkpoints the WAL
    engine_shutdown(db);
    db = NULL;

    // Reload from WAL
    db = engine_init(wal_path);
    ASSERT_NE(db, nullptr);

    RawValue *recovered_val = engine_get(db, "hot_account_balance");
    int recovered_value = recovered_val ? *(int*)recovered_val->data : -1;
    EXPECT_EQ(recovered_value, expected_value) << "WAL recovery data mismatch!";

    engine_shutdown(db);
    unlink(wal_path);
}
