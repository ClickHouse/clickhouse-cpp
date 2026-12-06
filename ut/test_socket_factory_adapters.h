#pragma once

#include "clickhouse/base/socket.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace clickhouse {

/** Records requested endpoints and optionally fails one matching connection attempt.
 *
 * Successful attempts are redirected to actual_endpoint, allowing tests to exercise
 * failover between distinct logical endpoints using a single reachable server. Setting
 * fail_endpoint makes the next matching attempt throw connection_refused and then
 * clears the value. The wrapped factory must outlive the adapter.
 */
struct FailOnceSocketFactoryAdapter : public SocketFactory {
    SocketFactory & socket_factory;
    Endpoint actual_endpoint;
    std::vector<Endpoint> connect_requests{};
    std::optional<Endpoint> fail_endpoint{};

    FailOnceSocketFactoryAdapter(SocketFactory & socket_factory,
                                 Endpoint actual_endpoint)
        : socket_factory(socket_factory)
        , actual_endpoint(std::move(actual_endpoint))
    {}

    std::unique_ptr<SocketBase> connect(const ClientOptions& opts,
                                        const Endpoint& endpoint) override {
        connect_requests.push_back(endpoint);

        if (fail_endpoint && fail_endpoint.value() == endpoint) {
            fail_endpoint.reset();
            throw std::system_error(std::make_error_code(std::errc::connection_refused));
        }

        return socket_factory.connect(opts, actual_endpoint);
    }

    void SetFailEndpoint(std::optional<Endpoint> endpoint) {
        fail_endpoint = std::move(endpoint);
    }

    const std::vector<Endpoint> & ConnectRequests() const {
        return connect_requests;
    }

    void ClearConnectRequests() {
        connect_requests.clear();
    }

    void sleepFor(const std::chrono::milliseconds& duration) override {
        socket_factory.sleepFor(duration);
    }
};

/** Sends each connection to the next endpoint of a list, and records what the client does with the connection.
 *
 * Connection i goes to targets[i] (the last target if i is out of range), whatever endpoint the client requests.
 * For each connection, the adapter records the receive timeouts that the client sets and the flushes of the output
 * (one for each message of the client). The client reads the input_prefix of a target before the data of its endpoint.
 * FailNextWrite() makes the next write to the newest connection fail. The wrapped factory must outlive the adapter.
 * A test can keep `connections` after the client destroys the adapter.
 */
struct ScriptedSocketFactoryAdapter : public SocketFactory {
    struct Target {
        Target(Endpoint endpoint, std::string input_prefix = {})
            : endpoint(std::move(endpoint))
            , input_prefix(std::move(input_prefix))
        {}

        Endpoint endpoint;
        std::string input_prefix;
    };

    struct Connection {
        std::string input_prefix;
        size_t input_prefix_read = 0;
        std::vector<std::chrono::milliseconds> recv_timeouts{};
        size_t flushes = 0;
        bool fail_next_write = false;
    };

    using Connections = std::vector<std::shared_ptr<Connection>>;

    SocketFactory & socket_factory;
    std::vector<Target> targets;
    std::vector<Endpoint> connect_requests{};
    std::shared_ptr<Connections> connections = std::make_shared<Connections>();

    ScriptedSocketFactoryAdapter(SocketFactory & socket_factory, std::vector<Target> targets)
        : socket_factory(socket_factory)
        , targets(std::move(targets))
    {}

    std::unique_ptr<SocketBase> connect(const ClientOptions& opts, const Endpoint& endpoint) override {
        const auto & target = targets.at(std::min(connect_requests.size(), targets.size() - 1));
        connect_requests.push_back(endpoint);

        auto socket = socket_factory.connect(opts, target.endpoint);
        auto connection = std::make_shared<Connection>();
        connection->input_prefix = target.input_prefix;
        connections->push_back(connection);
        return std::make_unique<ScriptedSocket>(std::move(socket), std::move(connection));
    }

    void sleepFor(const std::chrono::milliseconds& duration) override {
        socket_factory.sleepFor(duration);
    }

    void FailNextWrite() {
        connections->back()->fail_next_write = true;
    }

private:
    class PrefixInput : public InputStream {
    public:
        PrefixInput(std::shared_ptr<Connection> connection, std::unique_ptr<InputStream> source)
            : connection_(std::move(connection))
            , source_(std::move(source))
        {}

        bool Skip(size_t) override {
            return false;
        }

    protected:
        size_t DoRead(void* buf, size_t len) override {
            auto & connection = *connection_;
            if (connection.input_prefix_read < connection.input_prefix.size()) {
                const size_t size = std::min(len, connection.input_prefix.size() - connection.input_prefix_read);
                std::memcpy(buf, connection.input_prefix.data() + connection.input_prefix_read, size);
                connection.input_prefix_read += size;
                return size;
            }
            return source_->Read(buf, len);
        }

    private:
        std::shared_ptr<Connection> connection_;
        std::unique_ptr<InputStream> source_;
    };

    class RecordingOutput : public OutputStream {
    public:
        RecordingOutput(std::shared_ptr<Connection> connection, std::unique_ptr<OutputStream> destination)
            : connection_(std::move(connection))
            , destination_(std::move(destination))
        {}

    protected:
        void DoFlush() override {
            ++connection_->flushes;
            destination_->Flush();
        }

        size_t DoWrite(const void* data, size_t len) override {
            if (connection_->fail_next_write) {
                connection_->fail_next_write = false;
                throw std::system_error(std::make_error_code(std::errc::connection_reset));
            }
            return destination_->Write(data, len);
        }

    private:
        std::shared_ptr<Connection> connection_;
        std::unique_ptr<OutputStream> destination_;
    };

    class ScriptedSocket : public SocketBase {
    public:
        ScriptedSocket(std::unique_ptr<SocketBase> socket, std::shared_ptr<Connection> connection)
            : socket_(std::move(socket))
            , connection_(std::move(connection))
        {}

        std::unique_ptr<InputStream> makeInputStream() const override {
            return std::make_unique<PrefixInput>(connection_, socket_->makeInputStream());
        }

        std::unique_ptr<OutputStream> makeOutputStream() const override {
            return std::make_unique<RecordingOutput>(connection_, socket_->makeOutputStream());
        }

        void SetRecvTimeout(std::chrono::milliseconds timeout) override {
            connection_->recv_timeouts.push_back(timeout);
            socket_->SetRecvTimeout(timeout);
        }

        std::chrono::milliseconds GetRecvTimeout() const override {
            return socket_->GetRecvTimeout();
        }

    private:
        std::unique_ptr<SocketBase> socket_;
        std::shared_ptr<Connection> connection_;
    };
};

} // namespace clickhouse
