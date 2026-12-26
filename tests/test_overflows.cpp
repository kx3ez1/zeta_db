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
    server_addr.sin_port = htons(8080);
    inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr);
    
    if (connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        close(sock);
        return "";
    }
    
    std::string req = method + " " + path + " HTTP/1.1\r\n";
    req += "Host: localhost:8080\r\n";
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

class HTTPOverflowTest : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
        unlink("storage_ledger.wal");
        server_pid = fork();
        if (server_pid == 0) {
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
            addr.sin_port = htons(8080);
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

// Test with a very long HTTP method to see if the server handles it without crashing
TEST_F(HTTPOverflowTest, LongMethodOverflow) {
    std::string long_method(500, 'A');
    std::string raw = send_http_request(long_method, "/some_key", "data");
    if (!raw.empty()) {
        HTTPResponse resp = parse_response(raw);
        std::cout << "[LongMethodOverflow] Status: " << resp.status_code << ", Body length: " << resp.body.length() << std::endl;
        EXPECT_TRUE(resp.status_code == 400 || resp.status_code == 405 || resp.status_code == 0);
    } else {
        std::cout << "[LongMethodOverflow] Connection closed by server (no response)" << std::endl;
    }
}

// Test with a very long path (key) to verify it is handled safely
TEST_F(HTTPOverflowTest, LongPathOverflow) {
    std::string long_path = "/" + std::string(1000, 'K');
    std::string raw = send_http_request("POST", long_path, "value");
    if (!raw.empty()) {
        HTTPResponse resp = parse_response(raw);
        std::cout << "[LongPathOverflow] Status: " << resp.status_code << ", Body: " << resp.body << std::endl;
        EXPECT_TRUE(resp.status_code == 200 || resp.status_code == 400 || resp.status_code == 0);
    } else {
        std::cout << "[LongPathOverflow] Connection closed by server (no response)" << std::endl;
    }
}

// Test sending a body larger than the request buffer size limit
TEST_F(HTTPOverflowTest, LargePayloadOverflow) {
    std::string large_body(10000, 'D'); // Server's request buffer is 8192 bytes
    std::string raw = send_http_request("POST", "/large_key", large_body);
    if (!raw.empty()) {
        HTTPResponse resp = parse_response(raw);
        std::cout << "[LargePayloadOverflow] Status: " << resp.status_code << ", Body: " << resp.body << std::endl;
        EXPECT_TRUE(resp.status_code == 200 || resp.status_code == 400 || resp.status_code == 0);
    } else {
        std::cout << "[LargePayloadOverflow] Connection closed by server (no response)" << std::endl;
    }
}

// Test storing a large value and then querying it (checks large buffer responses)
TEST_F(HTTPOverflowTest, LargeResponseOverflow) {
    std::string body_val(9000, 'X'); // Larger than the 8192 response buffer size
    
    // Attempt to store
    std::string raw_post = send_http_request("POST", "/bigval", body_val);
    if (!raw_post.empty()) {
        HTTPResponse resp_post = parse_response(raw_post);
        std::cout << "[LargeResponseOverflow] POST Status: " << resp_post.status_code << std::endl;
        if (resp_post.status_code == 200) {
            // Attempt to read
            std::string raw_get = send_http_request("GET", "/bigval");
            if (!raw_get.empty()) {
                HTTPResponse resp_get = parse_response(raw_get);
                std::cout << "[LargeResponseOverflow] GET Status: " << resp_get.status_code << ", Body length: " << resp_get.body.length() << std::endl;
                EXPECT_TRUE(resp_get.status_code == 200 || resp_get.status_code == 0);
            } else {
                std::cout << "[LargeResponseOverflow] GET Connection closed by server" << std::endl;
            }
        }
    }
}

// Test maximum supported key string length (255 characters is buffer limit in main.c)
TEST_F(HTTPOverflowTest, MaxKeyLengthCheck) {
    // 1. Key of exactly 255 chars (maximum limit for buffer of 256)
    std::string max_key(255, 'k');
    std::string raw_post = send_http_request("POST", "/" + max_key, "value255");
    HTTPResponse resp_post = parse_response(raw_post);
    std::cout << "[MaxKeyLengthCheck] Exact 255-char key POST Status: " << resp_post.status_code << std::endl;
    EXPECT_EQ(resp_post.status_code, 200);

    std::string raw_get = send_http_request("GET", "/" + max_key);
    HTTPResponse resp_get = parse_response(raw_get);
    std::cout << "[MaxKeyLengthCheck] Exact 255-char key GET Status: " << resp_get.status_code << ", Body: " << resp_get.body << std::endl;
    EXPECT_EQ(resp_get.status_code, 200);
    EXPECT_NE(resp_get.body.find("\"value\":\"value255\""), std::string::npos);

    // 2. Overlong key (260 characters) - should truncate safely or fail, but not crash
    std::string over_key(260, 'o');
    std::string raw_over_post = send_http_request("POST", "/" + over_key, "value260");
    if (!raw_over_post.empty()) {
        HTTPResponse resp_over_post = parse_response(raw_over_post);
        std::cout << "[MaxKeyLengthCheck] Overlong 260-char key POST Status: " << resp_over_post.status_code << std::endl;
        EXPECT_TRUE(resp_over_post.status_code == 200 || resp_over_post.status_code == 400 || resp_over_post.status_code == 0);
    }
}

// Test overloading with a large number of keys
TEST_F(HTTPOverflowTest, LoadOverloadCheck) {
    const int num_keys = 500;
    std::cout << "[LoadOverloadCheck] Starting insertions of " << num_keys << " keys..." << std::endl;
    // Insert many keys
    for (int i = 0; i < num_keys; ++i) {
        std::string key = "load_test_key_" + std::to_string(i);
        std::string val = "val_" + std::to_string(i);
        std::string raw = send_http_request("POST", "/" + key, val);
        if (!raw.empty()) {
            HTTPResponse resp = parse_response(raw);
            ASSERT_EQ(resp.status_code, 200);
        }
    }
    std::cout << "[LoadOverloadCheck] Inserted " << num_keys << " keys successfully. Verifying sample..." << std::endl;

    // Retrieve and verify a subset
    for (int i = 0; i < num_keys; i += 50) {
        std::string key = "load_test_key_" + std::to_string(i);
        std::string expected_val = "val_" + std::to_string(i);
        std::string raw = send_http_request("GET", "/" + key);
        if (!raw.empty()) {
            HTTPResponse resp = parse_response(raw);
            std::cout << "[LoadOverloadCheck] Key: " << key << ", Expected: " << expected_val << ", Got: " << resp.body << " (Status: " << resp.status_code << ")" << std::endl;
            EXPECT_EQ(resp.status_code, 200);
            EXPECT_NE(resp.body.find("\"value\":\"" + expected_val + "\""), std::string::npos);
        }
    }
}

