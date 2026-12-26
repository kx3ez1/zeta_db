#include <gtest/gtest.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern "C" {
#include "engine.h"
}

#define NUM_REQUESTS 10
#define PRODUCT_KEY "product_quantity"
#define MAX_RETRIES 5

pthread_barrier_t sync_barrier;
CoreEngine *global_db = NULL;
const char *test_wal_path = "test_occ_gtest_wal.log";

int success_count = 0;
int failure_count = 0;
int retry_totals = 0;
pthread_mutex_t stats_mutex = PTHREAD_MUTEX_INITIALIZER;

static void *purchase_worker_occ(void *arg) {
    int id = *(int *)arg;
    free(arg);

    pthread_barrier_wait(&sync_barrier);

    int attempts = 0;
    bool committed = false;

    for (attempts = 1; attempts <= MAX_RETRIES; attempts++) {
        RawValue *val = engine_get(global_db, PRODUCT_KEY);
        int current_qty = 0;
        uint64_t current_ver = 0;
        if (val && val->type == VAL_INT) {
            current_qty = *(int *)val->data;
            current_ver = val->version;
        }

        usleep(10000);

        if (current_qty > 0) {
            int new_qty = current_qty - 1;
            if (engine_cas_put(global_db, PRODUCT_KEY, VAL_INT, &new_qty, sizeof(new_qty), current_ver)) {
                pthread_mutex_lock(&stats_mutex);
                success_count++;
                retry_totals += (attempts - 1);
                pthread_mutex_unlock(&stats_mutex);
                committed = true;
                break;
            } else {
                usleep(1000 * id);
            }
        } else {
            pthread_mutex_lock(&stats_mutex);
            failure_count++;
            retry_totals += (attempts - 1);
            pthread_mutex_unlock(&stats_mutex);
            committed = true;
            break;
        }
    }

    if (!committed) {
        pthread_mutex_lock(&stats_mutex);
        failure_count++;
        retry_totals += MAX_RETRIES;
        pthread_mutex_unlock(&stats_mutex);
    }

    pthread_exit(NULL);
}

TEST(OCCTest, OversellingPrevention) {
    unlink(test_wal_path);
    global_db = engine_init(test_wal_path);
    ASSERT_NE(global_db, nullptr);

    int initial_qty = 1;
    engine_put(global_db, PRODUCT_KEY, VAL_INT, &initial_qty, sizeof(initial_qty));

    pthread_barrier_init(&sync_barrier, NULL, NUM_REQUESTS);
    pthread_t threads[NUM_REQUESTS];

    for (int i = 0; i < NUM_REQUESTS; i++) {
        int *thread_id = (int*)malloc(sizeof(int));
        *thread_id = i + 1;
        pthread_create(&threads[i], NULL, purchase_worker_occ, thread_id);
    }

    for (int i = 0; i < NUM_REQUESTS; i++) {
        pthread_join(threads[i], NULL);
    }
    pthread_barrier_destroy(&sync_barrier);

    int final_qty = -999;
    RawValue *val = engine_get(global_db, PRODUCT_KEY);
    if (val && val->type == VAL_INT) {
        final_qty = *(int *)val->data;
    }

    EXPECT_EQ(success_count, 1) << "OCC failed to prevent overselling! Sold: " << success_count;
    EXPECT_EQ(final_qty, 0) << "Final quantity mismatch!";

    engine_shutdown(global_db);
    unlink(test_wal_path);
}
