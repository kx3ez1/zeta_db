#include <gtest/gtest.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <signal.h>
#include <fcntl.h>
#include <string>
#include <vector>
#include <algorithm>

extern "C" {
#include "engine.h"
#include "wal.h"
}

// Test 1: The Hard-Kill Reconstruction Test
TEST(CrashSafetyTest, HardKillReconstructionTest) {
    const char *wal_path = "crash_recovery_test.wal";
    unlink(wal_path);

    pid_t pid = fork();
    ASSERT_GE(pid, 0);

    if (pid == 0) {
        CoreEngine *db = engine_init(wal_path);
        if (!db) exit(1);

        for (int i = 0; i < 5000; i++) {
            char key[64];
            snprintf(key, sizeof(key), "key_reconstruct_%d", i);
            int val = i;
            engine_put(db, key, VAL_INT, &val, sizeof(int));
        }

        for (int i = 0; i < 2000; i++) {
            char key[64];
            snprintf(key, sizeof(key), "key_reconstruct_%d", i);
            int val = i * 10;
            engine_put(db, key, VAL_INT, &val, sizeof(int));
        }

        // Stay alive so the parent can hard-kill us after WAL has flushed.
        // The WAL background thread flushes every ~1 second; sleep long enough
        // to guarantee at least one full flush cycle before the kill.
        sleep(10);
        exit(0);  // Should never be reached
    }

    // Let the child run for 1.5 seconds so the WAL background flush thread
    // has time to write at least one batch to disk, then simulate a hard crash.
    usleep(1500000);
    kill(pid, SIGKILL);

    int status;
    waitpid(pid, &status, 0);

    CoreEngine *db = engine_init(wal_path);
    ASSERT_NE(db, nullptr);

    // The secondary index must be internally consistent after recovery.
    EXPECT_TRUE(engine_index_is_sorted(db));

    engine_shutdown(db);
    unlink(wal_path);
}

// Test 2: Corrupt WAL Boundary Test
TEST(CrashSafetyTest, CorruptWalBoundaryTest) {
    const char *wal_path = "corrupt_boundary_test.wal";
    unlink(wal_path);

    CoreEngine *db = engine_init(wal_path);
    ASSERT_NE(db, nullptr);

    for (int i = 0; i < 10; i++) {
        char key[32];
        snprintf(key, sizeof(key), "valid_key_%d", i);
        int val = i * 100;
        engine_put(db, key, VAL_INT, &val, sizeof(int));
    }
    engine_shutdown(db);

    int fd = open(wal_path, O_WRONLY | O_APPEND);
    ASSERT_GE(fd, 0);
    
    uint32_t garbage_k_len = 0xFFFFFFFF; 
    write(fd, &garbage_k_len, sizeof(uint32_t));
    
    const char *garbage = "SOME TRUNCATED GARBAGE BYTES";
    write(fd, garbage, strlen(garbage));
    close(fd);

    db = engine_init(wal_path);
    ASSERT_NE(db, nullptr);

    for (int i = 0; i < 10; i++) {
        char key[32];
        snprintf(key, sizeof(key), "valid_key_%d", i);
        RawValue *val = engine_get(db, key);
        ASSERT_NE(val, nullptr) << "Failed to recover key: " << key;
        EXPECT_EQ(val->type, VAL_INT);
        int retrieved = *(int*)val->data;
        EXPECT_EQ(retrieved, i * 100);
    }

    engine_shutdown(db);
    unlink(wal_path);
}
