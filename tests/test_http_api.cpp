#include <gtest/gtest.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <signal.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <string>
#include <iostream>

static pid_t server_pid = 0;

struct HTTPResponse {
    int status_code;
    std::string content_type;
    std::string body;
};

static std::string send_http_request(const std::string& method, const std::string& path, const std::string& body = "", const std::string& headers = "") {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return "";
    
    sockaddr_in server_addr;
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(18080);
    inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr);
    
    if (connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        close(sock);
        return "";
    }
    
    std::string req = method + " " + path + " HTTP/1.1\r\n";
    req += "Host: localhost:18080\r\n";
    req += "Connection: close\r\n";
    if (!headers.empty()) {
        req += headers;
    }
    if (!body.empty()) {
        req += "Content-Length: " + std::to_string(body.length()) + "\r\n";
    }
    req += "\r\n" + body;
    
    ssize_t bytes_written = write(sock, req.c_str(), req.length());
    (void)bytes_written;
    
    std::string response;
    char buffer[4096];
    ssize_t n;
    while ((n = read(sock, buffer, sizeof(buffer) - 1)) > 0) {
        buffer[n] = '\0';
        response += buffer;
    }
    close(sock);
    return response;
}

static HTTPResponse parse_response(const std::string& raw) {
    HTTPResponse resp;
    resp.status_code = 0;
    
    size_t status_end = raw.find("\r\n");
    if (status_end == std::string::npos) return resp;
    
    std::string status_line = raw.substr(0, status_end);
    size_t space1 = status_line.find(' ');
    if (space1 != std::string::npos) {
        size_t space2 = status_line.find(' ', space1 + 1);
        if (space2 != std::string::npos) {
            resp.status_code = std::stoi(status_line.substr(space1 + 1, space2 - space1 - 1));
        }
    }
    
    size_t body_start = raw.find("\r\n\r\n");
    if (body_start != std::string::npos) {
        resp.body = raw.substr(body_start + 4);
    }
    
    size_t ct_pos = raw.find("Content-Type: ");
    if (ct_pos != std::string::npos) {
        size_t ct_end = raw.find("\r\n", ct_pos);
        if (ct_end != std::string::npos) {
            resp.content_type = raw.substr(ct_pos + 14, ct_end - ct_pos - 14);
        }
    }
    
    return resp;
}

class HTTPAPITest : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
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
        
        // Wait for server to bind
        for (int i = 0; i < 30; i++) {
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
            usleep(100000); // 100ms
        }
    }

    static void TearDownTestSuite() {
        if (server_pid > 0) {
            kill(server_pid, SIGINT);
            int status;
            waitpid(server_pid, &status, 0);
        }
        unlink("storage_ledger.wal");
    }
};

TEST_F(HTTPAPITest, CRUDOperations) {
    // 1. Create string
    std::string raw = send_http_request("POST", "/star_vega", "Vega");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"status\":\"success\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"code\":\"OK\""), std::string::npos);

    // 2. Read string
    raw = send_http_request("GET", "/star_vega");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"value\":\"Vega\""), std::string::npos);

    // 3. Update string
    raw = send_http_request("POST", "/star_vega", "Vega Prime");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    // 4. Read updated
    raw = send_http_request("GET", "/star_vega");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"value\":\"Vega Prime\""), std::string::npos);
}

TEST_F(HTTPAPITest, KeyExistsCheck) {
    // 1. Check non-existing key
    std::string raw = send_http_request("GET", "/exists/nonexistent_key_123");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 404);
    EXPECT_NE(resp.body.find("\"code\":\"KEY_NOT_FOUND\""), std::string::npos);

    // 2. Put key
    send_http_request("POST", "/exists_test_key", "existing_value");

    // 3. Check existing key
    raw = send_http_request("GET", "/exists/exists_test_key");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"exists\":true"), std::string::npos);
}

TEST_F(HTTPAPITest, JSONValidation) {
    // 1. Valid JSON
    std::string raw = send_http_request("POST", "/star_meta", "{\"constellation\":\"Lyra\",\"magnitude\":0.03}");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    // 2. Invalid JSON (should fail)
    raw = send_http_request("POST", "/star_meta", "{\"constellation\":\"Lyra\",\"magnitude\":");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 400);
    EXPECT_EQ(resp.body, "{\"status\":\"error\",\"code\":\"INVALID_JSON\",\"message\":\"invalid json\"}");
}

TEST_F(HTTPAPITest, DeleteOperation) {
    // Insert star
    send_http_request("POST", "/star_delete_test", "Orionis");

    // Delete it
    std::string raw = send_http_request("GET", "/star_delete_test?delete=true");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"status\":\"success\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"code\":\"OK\""), std::string::npos);

    // Retrieve again (404 expected)
    raw = send_http_request("GET", "/star_delete_test");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 404);

    // Attempt to delete again (404 expected)
    raw = send_http_request("GET", "/star_delete_test?delete=true");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 404);
}

TEST_F(HTTPAPITest, QueryAndPagination) {
    // Setup data
    send_http_request("POST", "/star_Alpha_x", "Alpha Centauri");
    send_http_request("POST", "/star_Alpha_y", "Alpha Cygni");
    send_http_request("POST", "/star_Beta_z", "Beta Hydri");

    // Search Alpha (Default pagination)
    std::string raw = send_http_request("GET", "/query?q=Alpha");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"status\":\"success\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"code\":\"OK\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"data\":{"), std::string::npos);
    EXPECT_NE(resp.body.find("\"total\":2"), std::string::npos);
    EXPECT_NE(resp.body.find("\"truncated\":false"), std::string::npos);

    // Search Alpha (Limit/Offset)
    raw = send_http_request("GET", "/query?q=Alpha&limit=1&offset=1");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"total\":2"), std::string::npos);
    EXPECT_NE(resp.body.find("\"limit\":1"), std::string::npos);
    EXPECT_NE(resp.body.find("\"offset\":1"), std::string::npos);
    EXPECT_NE(resp.body.find("\"truncated\":false"), std::string::npos);

    // Search with explicit type=prefix
    raw = send_http_request("GET", "/query?q=star_Alpha&type=prefix");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"total\":2"), std::string::npos);
    EXPECT_NE(resp.body.find("\"truncated\":false"), std::string::npos);

    // Search with explicit type=suffix
    raw = send_http_request("GET", "/query?q=Alpha_x&type=suffix");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"total\":1"), std::string::npos);
    EXPECT_NE(resp.body.find("\"truncated\":false"), std::string::npos);

    // Search with explicit type=wildcard
    raw = send_http_request("GET", "/query?q=*Alpha*&type=wildcard");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"total\":2"), std::string::npos);
    EXPECT_NE(resp.body.find("\"truncated\":false"), std::string::npos);
}

TEST_F(HTTPAPITest, PrometheusMetrics) {
    std::string raw = send_http_request("GET", "/metrics");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("zeta_db_gets_total"), std::string::npos);
    EXPECT_NE(resp.body.find("zeta_db_puts_total"), std::string::npos);
    EXPECT_NE(resp.body.find("zeta_db_keys_active"), std::string::npos);
    EXPECT_NE(resp.body.find("zeta_db_value_bytes"), std::string::npos);
    EXPECT_NE(resp.body.find("zeta_db_shard_keys{shard=\"0\"}"), std::string::npos);
    
    ASSERT_FALSE(resp.body.empty());
    EXPECT_EQ(resp.body.back(), '\n');
}

TEST_F(HTTPAPITest, LimitAndOverflowRobustness) {
    // 1. Large request payload / body
    std::string large_body(9000, 'A');
    std::string raw_post = send_http_request("POST", "/star_large", large_body);
    if (!raw_post.empty()) {
        HTTPResponse resp_post = parse_response(raw_post);
        std::cout << "[LimitAndOverflowRobustness] Large Body POST Status: " << resp_post.status_code << std::endl;
        EXPECT_TRUE(resp_post.status_code == 200 || resp_post.status_code == 400 || resp_post.status_code == 0);
        
        if (resp_post.status_code == 200) {
            std::string raw_get = send_http_request("GET", "/star_large");
            HTTPResponse resp_get = parse_response(raw_get);
            std::cout << "[LimitAndOverflowRobustness] Large Body GET Status: " << resp_get.status_code << ", Body length: " << resp_get.body.length() << std::endl;
            EXPECT_TRUE(resp_get.status_code == 200 || resp_get.status_code == 0);
        }
    }

    // 2. Long method and path limits
    std::string long_method(300, 'X');
    std::string raw_bad = send_http_request(long_method, "/star_vega");
    if (!raw_bad.empty()) {
        HTTPResponse resp_bad = parse_response(raw_bad);
        std::cout << "[LimitAndOverflowRobustness] Long Method Status: " << resp_bad.status_code << std::endl;
        EXPECT_TRUE(resp_bad.status_code == 400 || resp_bad.status_code == 405 || resp_bad.status_code == 0);
    }
}

TEST_F(HTTPAPITest, ValIntSupport) {
    // 1. Create int value
    std::string raw = send_http_request("POST", "/val_int_key?type=VAL_INT", "12345");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"status\":\"success\""), std::string::npos);

    // 2. Read int value
    raw = send_http_request("GET", "/val_int_key");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"type\":\"VAL_INT\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"value\":12345"), std::string::npos);

    // 3. Create int value using type=int
    raw = send_http_request("POST", "/val_int_key_2?type=int", "-9876");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    // 4. Read int value 2
    raw = send_http_request("GET", "/val_int_key_2");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"type\":\"VAL_INT\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"value\":-9876"), std::string::npos);

    // 5. Zero testing
    raw = send_http_request("POST", "/val_int_zero?type=VAL_INT", "0");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    raw = send_http_request("GET", "/val_int_zero");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"value\":0"), std::string::npos);

    // 6. Maximum INT32 boundary test (2147483647)
    raw = send_http_request("POST", "/val_int_max?type=VAL_INT", "2147483647");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    raw = send_http_request("GET", "/val_int_max");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"value\":2147483647"), std::string::npos);

    // 7. Minimum INT32 boundary test (-2147483648)
    raw = send_http_request("POST", "/val_int_min?type=VAL_INT", "-2147483648");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    raw = send_http_request("GET", "/val_int_min");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"value\":-2147483648"), std::string::npos);

    // 8. Overflow testing (2147483648)
    raw = send_http_request("POST", "/val_int_overflow?type=VAL_INT", "2147483648");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 400);
    EXPECT_NE(resp.body.find("\"code\":\"INVALID_INTEGER\""), std::string::npos);
    EXPECT_NE(resp.body.find("integer overflow"), std::string::npos);

    // 9. Underflow testing (-2147483649)
    raw = send_http_request("POST", "/val_int_underflow?type=VAL_INT", "-2147483649");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 400);
    EXPECT_NE(resp.body.find("\"code\":\"INVALID_INTEGER\""), std::string::npos);

    // 10. Large positive overflow
    raw = send_http_request("POST", "/val_int_large_overflow?type=VAL_INT", "9999999999999999999999999999999999999");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 400);
    EXPECT_NE(resp.body.find("\"code\":\"INVALID_INTEGER\""), std::string::npos);

    // 11. Large negative underflow
    raw = send_http_request("POST", "/val_int_large_underflow?type=VAL_INT", "-9999999999999999999999999999999999999");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 400);
    EXPECT_NE(resp.body.find("\"code\":\"INVALID_INTEGER\""), std::string::npos);

    // 12. Invalid syntax testing
    raw = send_http_request("POST", "/val_int_invalid?type=VAL_INT", "123abc");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 400);
    EXPECT_NE(resp.body.find("\"code\":\"INVALID_INTEGER\""), std::string::npos);

    // 13. Empty payload testing
    raw = send_http_request("POST", "/val_int_empty?type=VAL_INT", "");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 400);
}

TEST_F(HTTPAPITest, AlgorithmicCorrectnessEdgeCases) {
    // 1. The Empty Engine Test / No Matches
    std::string raw = send_http_request("GET", "/query?q=nonexistent_prefix_xyz&type=prefix");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"total\":0"), std::string::npos);

    raw = send_http_request("GET", "/query?q=nonexistent_substring_xyz&type=substring");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"total\":0"), std::string::npos);

    raw = send_http_request("GET", "/query?q=*nonexistent_wildcard_xyz*&type=wildcard");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"total\":0"), std::string::npos);

    // 2. Single-Character / Short-Key Test
    send_http_request("POST", "/a", "value_a");
    send_http_request("POST", "/b", "value_b");
    send_http_request("POST", "/c", "value_c");

    raw = send_http_request("GET", "/query?q=a&type=substring");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"total\":"), std::string::npos);

    // 3. Lexicographical Boundary Test
    send_http_request("POST", "/Key_1", "val1");
    send_http_request("POST", "/key_2", "val2");
    send_http_request("POST", "/KEY_3", "val3");
    send_http_request("POST", "/key_3", "val4");

    raw = send_http_request("GET", "/query?q=key&type=prefix");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("key_2"), std::string::npos);
    EXPECT_NE(resp.body.find("key_3"), std::string::npos);
    EXPECT_EQ(resp.body.find("KEY_3"), std::string::npos);
    EXPECT_EQ(resp.body.find("Key_1"), std::string::npos);

    // 4. The "All-Matches" Duplicate Flood Test
    for (int i = 0; i < 1000; i++) {
        std::string key = "/user_" + std::to_string(i) + "_status";
        send_http_request("POST", key, "active");
    }

    raw = send_http_request("GET", "/query?q=status&type=substring&offset=950&limit=10");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"total\":1000"), std::string::npos);
    EXPECT_NE(resp.body.find("\"limit\":10"), std::string::npos);
    EXPECT_NE(resp.body.find("\"offset\":950"), std::string::npos);
}

TEST(HTTPAuthTest, UnauthorizedAndAuthorizedAccess) {
    // Restart the server with auth enabled and a static API key
    // We can run a custom build of the server process for this test specifically.
    unlink("storage_ledger.wal");
    pid_t auth_pid = fork();
    if (auth_pid == 0) {
        setenv("ENABLE_AUTH", "true", 1);
        setenv("API_KEY", "super_secret_test_key", 1);
        setenv("PORT", "8090", 1);
        if (access("./zeta_db", X_OK) == 0) {
            execl("./zeta_db", "./zeta_db", nullptr);
        } else {
            execl("./build/zeta_db", "./build/zeta_db", nullptr);
        }
        perror("execl failed");
        exit(1);
    }
    
    // Wait for server to bind on port 8090
    for (int i = 0; i < 30; i++) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr;
        addr.sin_family = AF_INET;
        addr.sin_port = htons(8090);
        inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
        if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) >= 0) {
            close(sock);
            break;
        }
        close(sock);
        usleep(100000); // 100ms
    }

    auto send_auth_request = [](const std::string& method, const std::string& path, const std::string& body = "", const std::string& headers = "") {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) return std::string("");
        sockaddr_in server_addr;
        server_addr.sin_family = AF_INET;
        server_addr.sin_port = htons(8090);
        inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr);
        if (connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
            close(sock);
            return std::string("");
        }
        std::string req = method + " " + path + " HTTP/1.1\r\nHost: localhost:8090\r\nConnection: close\r\n";
        if (!headers.empty()) req += headers;
        if (!body.empty()) req += "Content-Length: " + std::to_string(body.length()) + "\r\n";
        req += "\r\n" + body;
        write(sock, req.c_str(), req.length());
        std::string response;
        char buffer[4096];
        ssize_t n;
        while ((n = read(sock, buffer, sizeof(buffer) - 1)) > 0) {
            buffer[n] = '\0';
            response += buffer;
        }
        close(sock);
        return response;
    };

    // 1. Send request without any credentials
    std::string raw = send_auth_request("GET", "/star_vega");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 401);

    // 2. Send request with valid X-API-Key
    raw = send_auth_request("POST", "/star_vega", "Vega", "X-API-Key: super_secret_test_key\r\n");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    // 3. Send request with valid Authorization Bearer
    raw = send_auth_request("GET", "/star_vega", "", "Authorization: Bearer super_secret_test_key\r\n");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"value\":\"Vega\""), std::string::npos);

    // 4. Send request with invalid key
    raw = send_auth_request("GET", "/star_vega", "", "X-API-Key: wrong_key\r\n");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 401);

    // Terminate auth server
    kill(auth_pid, SIGINT);
    int status;
    waitpid(auth_pid, &status, 0);
    unlink("storage_ledger.wal");
}

TEST_F(HTTPAPITest, BulkOperations) {
    // 1. Test Bulk Put
    std::string put_payload = R"({
        "writes": [
            {"key": "bulk_k1", "value": "hello_bulk"},
            {"key": "bulk_k2", "type": "VAL_INT", "value": 9999},
            {"key": "bulk_k3", "value": {"nested_key": "nested_value"}}
        ]
    })";

    std::string raw = send_http_request("POST", "/bulk/put", put_payload);
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"status\":\"success\""), std::string::npos);
    EXPECT_NE(resp.body.find("bulk_k1"), std::string::npos);
    EXPECT_NE(resp.body.find("bulk_k2"), std::string::npos);
    EXPECT_NE(resp.body.find("bulk_k3"), std::string::npos);

    // 2. Test Bulk Get
    std::string get_payload = R"({
        "keys": ["bulk_k1", "bulk_k2", "bulk_k3", "bulk_nonexistent"]
    })";
    raw = send_http_request("POST", "/bulk/get", get_payload);
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"key\":\"bulk_k1\",\"status\":\"success\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"value\":\"hello_bulk\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"key\":\"bulk_k2\",\"status\":\"success\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"value\":9999"), std::string::npos);
    EXPECT_NE(resp.body.find("\"key\":\"bulk_k3\",\"status\":\"success\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"value\":{\"nested_key\":\"nested_value\"}"), std::string::npos);
    EXPECT_NE(resp.body.find("\"key\":\"bulk_nonexistent\",\"status\":\"error\",\"code\":\"KEY_NOT_FOUND\""), std::string::npos);

    // 3. Test Bulk Delete
    std::string delete_payload = R"({
        "keys": ["bulk_k1", "bulk_k3", "bulk_nonexistent"]
    })";
    raw = send_http_request("POST", "/bulk/delete", delete_payload);
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"key\":\"bulk_k1\",\"status\":\"success\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"key\":\"bulk_k3\",\"status\":\"success\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"key\":\"bulk_nonexistent\",\"status\":\"error\",\"code\":\"KEY_NOT_FOUND\""), std::string::npos);

    // 4. Verify they are gone
    raw = send_http_request("POST", "/bulk/get", get_payload);
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"key\":\"bulk_k1\",\"status\":\"error\",\"code\":\"KEY_NOT_FOUND\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"key\":\"bulk_k2\",\"status\":\"success\""), std::string::npos);
}

TEST(HTTPTruncationTest, TruncationEnforcement) {
    unlink("storage_ledger.wal");
    pid_t trunc_pid = fork();
    if (trunc_pid == 0) {
        setenv("MAX_QUERY_BUF_SIZE", "150", 1);
        setenv("PORT", "18095", 1);
        if (access("./zeta_db", X_OK) == 0) {
            execl("./zeta_db", "./zeta_db", nullptr);
        } else {
            execl("./build/zeta_db", "./build/zeta_db", nullptr);
        }
        perror("execl failed");
        exit(1);
    }
    
    // Wait for server to bind on port 18095
    for (int i = 0; i < 30; i++) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr;
        addr.sin_family = AF_INET;
        addr.sin_port = htons(18095);
        inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
        if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) >= 0) {
            close(sock);
            break;
        }
        close(sock);
        usleep(100000); // 100ms
    }

    auto send_trunc_request = [](const std::string& method, const std::string& path, const std::string& body = "") {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) return std::string("");
        sockaddr_in server_addr;
        server_addr.sin_family = AF_INET;
        server_addr.sin_port = htons(18095);
        inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr);
        if (connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
            close(sock);
            return std::string("");
        }
        std::string req = method + " " + path + " HTTP/1.1\r\nHost: localhost:18095\r\nConnection: close\r\n";
        if (!body.empty()) req += "Content-Length: " + std::to_string(body.length()) + "\r\n";
        req += "\r\n" + body;
        write(sock, req.c_str(), req.length());
        std::string response;
        char buffer[4096];
        ssize_t n;
        while ((n = read(sock, buffer, sizeof(buffer) - 1)) > 0) {
            buffer[n] = '\0';
            response += buffer;
        }
        close(sock);
        return response;
    };

    // Insert keys
    send_trunc_request("POST", "/trunc_key_1", "some_value_that_is_quite_long_1");
    send_trunc_request("POST", "/trunc_key_2", "some_value_that_is_quite_long_2");
    send_trunc_request("POST", "/trunc_key_3", "some_value_that_is_quite_long_3");
    send_trunc_request("POST", "/trunc_key_4", "some_value_that_is_quite_long_4");

    // Perform query that will exceed the 150-byte MAX_QUERY_BUF_SIZE limit
    std::string raw = send_trunc_request("GET", "/query?q=trunc_key");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"truncated\":true"), std::string::npos);

    // Terminate truncation server
    kill(trunc_pid, SIGINT);
    int status;
    waitpid(trunc_pid, &status, 0);
    unlink("storage_ledger.wal");
}

TEST_F(HTTPAPITest, RootEndpoint) {
    std::string raw = send_http_request("GET", "/");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"name\":\"ZetaDB\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"endpoints\""), std::string::npos);
}

// Standard HTTP verbs: PUT writes, DELETE removes.
TEST_F(HTTPAPITest, PutAndDeleteVerbs) {
    std::string raw = send_http_request("PUT", "/verb_key", "verb_value");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    raw = send_http_request("GET", "/verb_key");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_NE(resp.body.find("\"value\":\"verb_value\""), std::string::npos);

    raw = send_http_request("DELETE", "/verb_key");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    raw = send_http_request("GET", "/verb_key");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 404);
}

// Chunked transfer encoding is not supported and must be rejected with 411.
TEST_F(HTTPAPITest, ChunkedTransferRejected) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(sock, 0);
    sockaddr_in addr;
    addr.sin_family = AF_INET;
    addr.sin_port = htons(18080);
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    ASSERT_EQ(connect(sock, (struct sockaddr*)&addr, sizeof(addr)), 0);

    std::string req =
        "POST /chunked_key HTTP/1.1\r\n"
        "Host: localhost:18080\r\n"
        "Transfer-Encoding: chunked\r\n"
        "Connection: close\r\n\r\n"
        "5\r\nhello\r\n0\r\n\r\n";
    EXPECT_EQ(write(sock, req.c_str(), req.length()), (ssize_t)req.length());

    std::string response;
    char buffer[4096];
    ssize_t n;
    while ((n = read(sock, buffer, sizeof(buffer) - 1)) > 0) {
        buffer[n] = '\0';
        response += buffer;
    }
    close(sock);

    HTTPResponse resp = parse_response(response);
    EXPECT_EQ(resp.status_code, 411);
}

// Keys that merely CONTAIN "type=" must not switch the value type.
TEST_F(HTTPAPITest, TypeParamOnlyParsedFromQueryString) {
    std::string raw = send_http_request("POST", "/xtype=int", "plain text");
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    raw = send_http_request("GET", "/xtype=int");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    // Stored as a string, not parsed as an integer
    EXPECT_NE(resp.body.find("\"type\":\"VAL_STRING\""), std::string::npos);
    EXPECT_NE(resp.body.find("\"value\":\"plain text\""), std::string::npos);
}

// Control characters in values must be escaped to keep responses valid JSON.
TEST_F(HTTPAPITest, ControlCharsEscapedInResponses) {
    std::string body = std::string("a\x01\"b") + "\x1F";
    std::string raw = send_http_request("POST", "/esc_key", body);
    HTTPResponse resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);

    raw = send_http_request("GET", "/esc_key");
    resp = parse_response(raw);
    EXPECT_EQ(resp.status_code, 200);
    // Raw control bytes must not appear unescaped in the response
    EXPECT_EQ(resp.body.find('\x01'), std::string::npos);
    EXPECT_EQ(resp.body.find('\x1F'), std::string::npos);
    EXPECT_NE(resp.body.find("\\u0001"), std::string::npos);
    EXPECT_NE(resp.body.find("\\u001f"), std::string::npos);
    EXPECT_NE(resp.body.find("\\\""), std::string::npos);
}



