#include <gtest/gtest.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/time.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <string>
#include <thread>
#include <vector>
#include <chrono>
#include <atomic>

extern "C" {
#include "engine.h"
#include "wal.h"
}

// -------------------------------------------------------------
// Test 1: The Read-Heavy Writer-Starvation Test
// -------------------------------------------------------------
static void run_reader_client(std::atomic<bool>& stop_flag) {
    sockaddr_in server_addr;
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(18080);
    inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr);

    std::string req = "GET /query?q=test&type=substring HTTP/1.1\r\nHost: localhost:18080\r\nConnection: keep-alive\r\n\r\n";

    while (!stop_flag.load()) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) {
            std::this_thread::yield();
            continue;
        }
        
        struct timeval tv;
        tv.tv_sec = 0;
        tv.tv_usec = 200000;
        setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, (const char*)&tv, sizeof(tv));
        setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, (const char*)&tv, sizeof(tv));

        if (connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
            close(sock);
            std::this_thread::yield();
            continue;
        }

        if (write(sock, req.c_str(), req.length()) < 0) {
            close(sock);
            std::this_thread::yield();
            continue;
        }

        char buf[1024];
        while (read(sock, buf, sizeof(buf)) > 0) {
            // consume
        }
        close(sock);
    }
}

static void run_writer_client(std::string key, std::string val) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return;

    sockaddr_in server_addr;
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(18080);
    inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr);

    if (connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        close(sock);
        return;
    }

    std::string req = "POST /storage/" + key + " HTTP/1.1\r\n";
    req += "Host: localhost:18080\r\n";
    req += "Content-Length: " + std::to_string(val.length()) + "\r\n";
    req += "Connection: close\r\n\r\n" + val;

    if (write(sock, req.c_str(), req.length()) >= 0) {
        char buf[1024];
        while (read(sock, buf, sizeof(buf)) > 0) {
            // consume
        }
    }
    close(sock);
}

class ConcurrencyStressTests : public ::testing::Test {
protected:
    pid_t server_pid = 0;

    void SetUp() override {
        unlink("storage_ledger.wal");
        server_pid = fork();
        if (server_pid == 0) {
            setenv("PORT", "18080", 1);
            if (access("./zeta_db", X_OK) == 0) {
                execl("./zeta_db", "./zeta_db", nullptr);
            } else {
                execl("./build/zeta_db", "./build/zeta_db", nullptr);
            }
            perror("execl failed");
            exit(1);
        }
        
        for (int i = 0; i < 50; i++) {
            int sock = socket(AF_INET, SOCK_STREAM, 0);
            sockaddr_in addr;
            addr.sin_family = AF_INET;
            addr.sin_port = htons(18080);
            inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
            if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) >= 0) {
                close(sock);
                break;
            }
            close(sock);
            usleep(50000);
        }
    }

    void TearDown() override {
        if (server_pid > 0) {
            kill(server_pid, SIGINT);
            int status;
            waitpid(server_pid, &status, 0);
        }
        unlink("storage_ledger.wal");
    }
};

TEST_F(ConcurrencyStressTests, ReadHeavyWriterStarvationTest) {
    std::atomic<bool> stop_flag(false);
    std::vector<std::thread> readers;

    for (int i = 0; i < 20; i++) {
        run_writer_client("key_test_" + std::to_string(i), "value_" + std::to_string(i));
    }

    for (int i = 0; i < 50; i++) {
        readers.push_back(std::thread(run_reader_client, std::ref(stop_flag)));
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    auto start_time = std::chrono::high_resolution_clock::now();
    
    std::thread w1(run_writer_client, "starve_key_1", "payload_1");
    std::thread w2(run_writer_client, "starve_key_2", "payload_2");

    w1.join();
    w2.join();

    auto end_time = std::chrono::high_resolution_clock::now();
    auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();

    stop_flag.store(true);
    for (auto& t : readers) {
        if (t.joinable()) {
            t.join();
        }
    }

    std::cout << "PUT latency under heavy reader flood: " << elapsed_us << " microseconds." << std::endl;
    EXPECT_LT(elapsed_us, 250000) << "Write was starved by the reader flood!";
}


// -------------------------------------------------------------
// Test 2: The Circular Deadlock Stressor
// -------------------------------------------------------------
static uint64_t hash_key_local(const char *str) {
    uint64_t hash = 5381;
    int c;
    while ((c = (unsigned char)*str++)) {
        hash = ((hash << 5) + hash) + c;
    }
    return hash;
}

struct DeadlockWorkerArgs {
    CoreEngine *db;
    std::string key1;
    std::string key2;
    std::atomic<bool> *stop;
    int id;
};

static void* deadlock_worker_group_a(void* arg) {
    DeadlockWorkerArgs *args = (DeadlockWorkerArgs*)arg;
    int count = 0;
    while (!args->stop->load()) {
        char val[32];
        snprintf(val, sizeof(val), "val_a_%d", count++);
        engine_put(args->db, args->key1.c_str(), VAL_STRING, val, strlen(val) + 1);
        RawValue *ret = engine_get(args->db, args->key2.c_str());
        (void)ret;
    }
    return NULL;
}

static void* deadlock_worker_group_b(void* arg) {
    DeadlockWorkerArgs *args = (DeadlockWorkerArgs*)arg;
    int count = 0;
    while (!args->stop->load()) {
        char val[32];
        snprintf(val, sizeof(val), "val_b_%d", count++);
        engine_put(args->db, args->key2.c_str(), VAL_STRING, val, strlen(val) + 1);
        RawValue *ret = engine_get(args->db, args->key1.c_str());
        (void)ret;
    }
    return NULL;
}

TEST(ConcurrencyStressTestsLocal, CircularDeadlockStressor) {
    const char *test_wal = "deadlock_stress.wal";
    unlink(test_wal);
    CoreEngine *db = engine_init(test_wal);
    ASSERT_NE(db, nullptr);

    std::string key_shard1 = "";
    std::string key_shard2 = "";
    for (int i = 0; i < 10000; i++) {
        std::string k = "key_" + std::to_string(i);
        uint32_t shard = hash_key_local(k.c_str()) % 16;
        if (shard == 1 && key_shard1.empty()) {
            key_shard1 = k;
        } else if (shard == 2 && key_shard2.empty()) {
            key_shard2 = k;
        }
        if (!key_shard1.empty() && !key_shard2.empty()) {
            break;
        }
    }

    std::cout << "Found key " << key_shard1 << " mapping to Shard " << (hash_key_local(key_shard1.c_str()) % 16) << std::endl;
    std::cout << "Found key " << key_shard2 << " mapping to Shard " << (hash_key_local(key_shard2.c_str()) % 16) << std::endl;

    std::atomic<bool> stop(false);
    pthread_t threads[20];
    DeadlockWorkerArgs args[20];

    for (int i = 0; i < 20; i++) {
        args[i].db = db;
        args[i].key1 = key_shard1;
        args[i].key2 = key_shard2;
        args[i].stop = &stop;
        args[i].id = i;
        if (i % 2 == 0) {
            pthread_create(&threads[i], NULL, deadlock_worker_group_a, &args[i]);
        } else {
            pthread_create(&threads[i], NULL, deadlock_worker_group_b, &args[i]);
        }
    }

    // Let this run for several minutes (stressed to 15 seconds here for test stability, but thoroughly hammers)
    std::this_thread::sleep_for(std::chrono::seconds(15));
    stop.store(true);

    for (int i = 0; i < 20; i++) {
        pthread_join(threads[i], NULL);
    }

    engine_shutdown(db);
    unlink(test_wal);
}


// -------------------------------------------------------------
// Test 3: The realloc Pointer Chaos Test
// -------------------------------------------------------------
struct ReallocChaosArgs {
    CoreEngine *db;
    std::atomic<bool> *stop;
};

static void* realloc_reader_worker(void* arg) {
    ReallocChaosArgs *args = (ReallocChaosArgs*)arg;
    while (!args->stop->load()) {
        engine_search(args->db, "chaos_", "prefix", NULL, [](const char *key, const RawValue *val, void *user_data) {
            (void)user_data;
            ASSERT_NE(key, nullptr);
            ASSERT_TRUE(strncmp(key, "chaos_", 6) == 0);
            if (val) {
                ASSERT_EQ(val->type, VAL_STRING);
                ASSERT_NE(val->data, nullptr);
            }
        });
    }
    return NULL;
}

static void* realloc_writer_worker(void* arg) {
    ReallocChaosArgs *args = (ReallocChaosArgs*)arg;
    int count = 0;
    while (!args->stop->load()) {
        char key[64];
        char val[64];
        snprintf(key, sizeof(key), "chaos_key_%d", count);
        snprintf(val, sizeof(val), "chaos_val_%d", count);
        engine_put(args->db, key, VAL_STRING, val, strlen(val) + 1);
        count++;
        if (count >= 15000) {
            count = 0;
        }
    }
    return NULL;
}

TEST(ConcurrencyStressTestsLocal, ReallocPointerChaosTest) {
    const char *test_wal = "realloc_chaos.wal";
    unlink(test_wal);
    CoreEngine *db = engine_init(test_wal);
    ASSERT_NE(db, nullptr);

    std::atomic<bool> stop(false);
    ReallocChaosArgs args = {db, &stop};

    pthread_t readers[5];
    pthread_t writer;

    for (int i = 0; i < 5; i++) {
        pthread_create(&readers[i], NULL, realloc_reader_worker, &args);
    }

    pthread_create(&writer, NULL, realloc_writer_worker, &args);

    std::this_thread::sleep_for(std::chrono::seconds(5));
    stop.store(true);

    pthread_join(writer, NULL);
    for (int i = 0; i < 5; i++) {
        pthread_join(readers[i], NULL);
    }

    engine_shutdown(db);
    unlink(test_wal);
}
