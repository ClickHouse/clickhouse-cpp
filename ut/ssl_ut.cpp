/** Collection of integration tests that validate TLS-connectivity to a CH server
 */
#include <clickhouse/base/sslsocket.h>
#include <openssl/ssl2.h>
#include <openssl/ssl3.h>
#include <openssl/tls1.h>

#include <cerrno>
#include <cstring>
#include <optional>
#include <thread>

#if defined(_unix_)
#   include <arpa/inet.h>
#   include <netinet/in.h>
#   include <sys/socket.h>
#   include <unistd.h>
#endif

#include "connection_failed_client_test.h"
#include "readonly_client_test.h"
#include "utils.h"

namespace {
    using namespace clickhouse;

    const auto QUERIES = std::vector<std::string> {
        "SELECT version()",
        "SELECT fqdn()",
        "SELECT blockSize()",
        "SELECT uptime()",
        "SELECT now()"
    };
}

#if defined(__linux__)
// On Ubuntu 20.04 /etc/ssl/certs is a default directory with the CA files
const auto DEFAULT_CA_DIRECTORY_PATH = "/etc/ssl/certs";
#elif defined(__APPLE__)
// On macOS we will rely on Homebrew's OpenSSL installation
const auto DEFAULT_CA_DIRECTORY_PATH = "/usr/local/etc/openssl@1.1/cert.pem";
#elif defined(_win_)
// DEBUG ME: mingw - was not able to make it work. Every time it ends with exception:
// "Failed to verify SSL connection, X509_v error: 20 unable to get local issuer certificate"
const auto DEFAULT_CA_DIRECTORY_PATH = "/mingw64/ssl/cert.pem";
// const auto DEFAULT_CA_DIRECTORY_PATH = "/mingw64/ssl/certs";
// const auto DEFAULT_CA_DIRECTORY_PATH = "/mingw64/ssl/certs/ca-bundle.crt";
#endif

INSTANTIATE_TEST_SUITE_P(
    RemoteTLS, ReadonlyClientTest,
    ::testing::Values(ReadonlyClientTest::ParamType {
        ClientOptions()
            .SetHost(           getEnvOrDefault("CLICKHOUSE_SECURE_HOST",     "play.clickhouse.com"))
            .SetPort(   getEnvOrDefault<size_t>("CLICKHOUSE_SECURE_PORT",     "9440"))
            .SetUser(           getEnvOrDefault("CLICKHOUSE_SECURE_USER",     "explorer"))
            .SetPassword(       getEnvOrDefault("CLICKHOUSE_SECURE_PASSWORD", ""))
            .SetDefaultDatabase(getEnvOrDefault("CLICKHOUSE_SECURE_DB",       "default"))
            .SetSendRetries(1)
            .SetPingBeforeQuery(true)
            .SetCompressionMethod(CompressionMethod::None)
            .SetSSLOptions(ClientOptions::SSLOptions()
                    .SetPathToCADirectory(DEFAULT_CA_DIRECTORY_PATH)),
        QUERIES
    }
));


const auto ClickHouseExplorerConfig = ClientOptions()
        .SetHost(           getEnvOrDefault("CLICKHOUSE_SECURE2_HOST",     "play.clickhouse.com"))
        .SetPort(   getEnvOrDefault<size_t>("CLICKHOUSE_SECURE2_PORT",     "9440"))
        .SetUser(           getEnvOrDefault("CLICKHOUSE_SECURE2_USER",     "explorer"))
        .SetPassword(       getEnvOrDefault("CLICKHOUSE_SECURE2_PASSWORD", ""))
        .SetDefaultDatabase(getEnvOrDefault("CLICKHOUSE_SECURE2_DB",       "default"))
        .SetSendRetries(1)
        .SetPingBeforeQuery(true)
        .SetCompressionMethod(CompressionMethod::None);


INSTANTIATE_TEST_SUITE_P(
    Remote_GH_API_TLS, ReadonlyClientTest,
    ::testing::Values(ReadonlyClientTest::ParamType {
        ClientOptions(ClickHouseExplorerConfig)
            .SetSSLOptions(ClientOptions::SSLOptions()
                    .SetPathToCADirectory(DEFAULT_CA_DIRECTORY_PATH)),
        QUERIES
    }
));

// For some reasons doesn't work on MacOS.
// Looks like `VerifyCAPath` has no effect, while parsing and setting value works.
// Also for some reason SetPathToCADirectory() + SSL_CTX_load_verify_locations() works.
#if !defined(__APPLE__)
TEST(OpenSSLConfiguration, DISABLED_ValidValues) {
    // Verify that Client with valid configuration set via SetConfiguration is able to connect.

    EXPECT_NO_THROW(
        Client(ClientOptions(ClickHouseExplorerConfig)
                .SetSSLOptions(ClientOptions::SSLOptions()
                        .SetConfiguration({
                                {"VerifyCAPath", DEFAULT_CA_DIRECTORY_PATH},
                                {"MinProtocol", "TLSv1.3"},
                                {"VerifyMode", "Peer"},
                                {"no_comp"} // shorthand for command with no value
                        })
        ))
    );
}
#endif

TEST(OpenSSLConfiguration, InValidValues) {
    // Verify that invalid options cause throwing exception.
    std::vector<ClientOptions::SSLOptions::CommandAndValue> configurations = {
        {"VerifyCAPath", std::nullopt},              // missing required value
        {"VerifyCAPath"},                            // missing required value, shorthand
        {"MinProtocol", "NOT A STRING"},             // invalid value
        {"MinProtocol", ""},                         // invalid value
        {"unknownCommand"},                          // invalid command, shorthand
        {"unknownCommand", "with unexpected value"}, // invalid command + some value
        {"", std::nullopt},                          // empty command with no value
        {""},                                        // empty command with no value
        {"no_comp", "unexpected value"}              // value for command that doesn't require a value.
    };

    // Unfortunately, there is no way of checking configuration validity without
    // creating a Client and pointing that client to a working CH server.
    // So we mix valid and invalid configurations by providing the correct
    // server config but incorrect single Command-Value pair individually.
    for (const auto & cv : configurations) {
        EXPECT_ANY_THROW(
            Client(ClientOptions(ClickHouseExplorerConfig)
                    .SetSSLOptions(ClientOptions::SSLOptions()
                            .SetConfiguration({cv})
            ));
        ) << "On command \'" << cv.command << "\' and value: " << (cv.value ? *cv.value : "<EMPTY>");
    }
}

TEST(SSLContext, MissingCAFileErrorNamesFileAndReason) {
    const std::string path = "/nonexistent/clickhouse-cpp-ut/ca.pem";
    SSLParams params{};
    params.path_to_ca_files = {path};

    try {
        SSLContext context(params);
        FAIL() << "Expected OpenSSLError for a missing CA file";
    } catch (const OpenSSLError& e) {
        const std::string what = e.what();
        EXPECT_NE(what.find(path), std::string::npos) << what;
        EXPECT_NE(what.find(std::strerror(ENOENT)), std::string::npos) << what;
    }
}

#if defined(_unix_)
namespace {

// Return the server name from the SNI extension of a TLS ClientHello record, if it has one.
std::optional<std::string> ParseSNI(const std::string & record) {
    size_t pos = 5 + 4 + 2 + 32; // record header, handshake header, version, random
    auto u8 = [&](size_t at) { return static_cast<size_t>(static_cast<unsigned char>(record.at(at))); };
    auto u16 = [&](size_t at) { return (u8(at) << 8) | u8(at + 1); };

    pos += 1 + u8(pos);  // session id
    pos += 2 + u16(pos); // cipher suites
    pos += 1 + u8(pos);  // compression methods
    const size_t extensions_end = pos + 2 + u16(pos);
    pos += 2;
    while (pos + 4 <= extensions_end) {
        const size_t type = u16(pos);
        const size_t size = u16(pos + 2);
        if (type == 0) // server_name: list size (2), name type (1), name size (2), name
            return record.substr(pos + 4 + 5, u16(pos + 4 + 3));
        pos += 4 + size;
    }
    return std::nullopt;
}

// Connect an SSLSocket to a local listener that records the ClientHello and closes the connection.
// The handshake always fails, so the caller only gets the bytes the client sent.
std::string CaptureClientHello(const std::string & host, SSLParams params) {
    const int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    EXPECT_GE(listen_fd, 0);

    sockaddr_in local{};
    local.sin_family = AF_INET;
    local.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    EXPECT_EQ(0, ::bind(listen_fd, reinterpret_cast<sockaddr *>(&local), sizeof(local)));
    EXPECT_EQ(0, ::listen(listen_fd, 1));
    const timeval accept_timeout{5, 0}; // do not hang if the client never connects
    ::setsockopt(listen_fd, SOL_SOCKET, SO_RCVTIMEO, &accept_timeout, sizeof(accept_timeout));
    socklen_t local_size = sizeof(local);
    EXPECT_EQ(0, ::getsockname(listen_fd, reinterpret_cast<sockaddr *>(&local), &local_size));

    std::string client_hello;
    std::thread server([&] {
        const int fd = ::accept(listen_fd, nullptr, nullptr);
        if (fd < 0)
            return;
        char buffer[16384];
        const auto size = ::recv(fd, buffer, sizeof(buffer), 0);
        if (size > 0)
            client_hello.assign(buffer, static_cast<size_t>(size));
        ::close(fd);
    });

    params.use_SNI = true;
    SSLContext context(params);
    EXPECT_ANY_THROW(SSLSocket(NetworkAddress(host, std::to_string(ntohs(local.sin_port))),
                               SocketTimeoutParams{}, params, context));

    server.join();
    ::close(listen_fd);
    return client_hello;
}

} // namespace

TEST(SSLSocketSNI, IPAddressHostIsNotSentAsServerName) {
    // RFC 6066 section 3: the server name must be a DNS host name, never an IP literal.
    const auto sni = ParseSNI(CaptureClientHello("127.0.0.1", SSLParams{}));
    EXPECT_FALSE(sni.has_value()) << "SNI: " << sni.value_or("");
}

TEST(SSLSocketSNI, HostNameIsSentAsServerName) {
    EXPECT_EQ(std::optional<std::string>("localhost"), ParseSNI(CaptureClientHello("localhost", SSLParams{})));
}

TEST(SSLSocketSNI, ServerHostNameOverridesTheAddress) {
    SSLParams params{};
    params.server_host_name = "clickhouse.example.com";
    EXPECT_EQ(std::optional<std::string>("clickhouse.example.com"), ParseSNI(CaptureClientHello("127.0.0.1", params)));
}

TEST(SSLSocketSNI, HostNameStartingWithAnIPAddressIsSentAsServerName) {
    SSLParams params{};
    params.server_host_name = "192.0.2.1.example.com";
    EXPECT_EQ(std::optional<std::string>("192.0.2.1.example.com"), ParseSNI(CaptureClientHello("127.0.0.1", params)));
}

TEST(SSLSocketSNI, IPv6AddressServerHostNameIsNotSentAsServerName) {
    SSLParams params{};
    params.server_host_name = "2001:db8::1";
    const auto sni = ParseSNI(CaptureClientHello("127.0.0.1", params));
    EXPECT_FALSE(sni.has_value()) << "SNI: " << sni.value_or("");
}

TEST(SSLSocketSNI, IPAddressServerHostNameIsNotSentAsServerName) {
    SSLParams params{};
    params.server_host_name = "192.0.2.1";
    const auto sni = ParseSNI(CaptureClientHello("127.0.0.1", params));
    EXPECT_FALSE(sni.has_value()) << "SNI: " << sni.value_or("");
}
#endif // _unix_

//INSTANTIATE_TEST_SUITE_P(
//    Remote_GH_API_TLS_WithStringConfig, ReadonlyClientTest,
//    ::testing::Values(ReadonlyClientTest::ParamType {
//        ClientOptions(ClickHouseExplorerConfig)
//            .SetSSLOptions(ClientOptions::SSLOptions()
//                    .SetConfiguration({{"", DEFAULT_CA_DIRECTORY_PATH}})
//        QUERIES
//    }
//));

INSTANTIATE_TEST_SUITE_P(
    Remote_GH_API_TLS_no_CA, ReadonlyClientTest,
    ::testing::Values(ReadonlyClientTest::ParamType {
        ClientOptions(ClickHouseExplorerConfig)
            .SetSSLOptions(ClientOptions::SSLOptions()
                     .SetUseDefaultCALocations(false)
                     .SetSkipVerification(true)), // No CA loaded, but verification is skipped
        {"SELECT 1;"}
    }
));

INSTANTIATE_TEST_SUITE_P(
    Remote_GH_API_TLS_no_CA, ConnectionFailedClientTest,
    ::testing::Values(ConnectionFailedClientTest::ParamType {
        ClientOptions(ClickHouseExplorerConfig)
            .SetSSLOptions(ClientOptions::SSLOptions()
                     .SetUseDefaultCALocations(false)),
        ExpectingException{"X509_v error: 20 unable to get local issuer certificate"}
    }
));

INSTANTIATE_TEST_SUITE_P(
    Remote_GH_API_TLS_wrong_TLS_version, ConnectionFailedClientTest,
    ::testing::Values(ConnectionFailedClientTest::ParamType {
        ClientOptions(ClickHouseExplorerConfig)
            .SetSSLOptions(ClientOptions::SSLOptions()
                    .SetUseDefaultCALocations(false)
                    // Impossible range (min > max) so that the handshake fails with
                    // "no protocols available" on every OpenSSL version. SSL3_VERSION
                    // was used before, but OpenSSL 4.0 removed SSLv3 entirely and
                    // SSL_CTX_set_max_proto_version(SSL3_VERSION) now fails outright.
                    .SetMinProtocolVersion(TLS1_3_VERSION)
                    .SetMaxProtocolVersion(TLS1_2_VERSION)),
        ExpectingException{"no protocols available"}
    }
));


//// Special test that require properly configured TLS-enabled version of CH running locally
//INSTANTIATE_TEST_SUITE_P(
//    LocalhostTLS_None, ReadonlyClientTest,
//    ::testing::Values(std::tuple<ClientOptions, std::vector<std::string> > {
//        ClientOptions()
//            .SetHost("127.0.0.1")
//            .SetPort(9440)
//            .SetUser("default")
//            .SetPingBeforeQuery(true)
//            .SetCompressionMethod(CompressionMethod::None)
//            .SetSSLOptions(ClientOptions::SSLOptions()
//                    .SetPathToCADirectory("./CA/")
//                    .SetUseSNI(false)),
//        QUERIES
//    }
//));

//INSTANTIATE_TEST_SUITE_P(
//    LocalhostTLS_LZ4, ReadonlyClientTest,
//    ::testing::Values(std::tuple<ClientOptions, std::vector<std::string> > {
//        ClientOptions()
//            .SetHost("127.0.0.1")
//            .SetPort(9440)
//            .SetUser("default")
//            .SetPingBeforeQuery(true)
//            .SetCompressionMethod(CompressionMethod::LZ4)
//            .SetSSLOptions(ClientOptions::SSLOptions()
//                    .SetPathToCADirectory("./CA/")
//                    .SetUseSNI(false)),
//        QUERIES
//    }
//));
