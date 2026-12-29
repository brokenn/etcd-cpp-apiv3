#define CATCH_CONFIG_MAIN
#include <catch.hpp>

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdlib>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <grpc++/grpc++.h>

#include "etcd/SyncClient.hpp"

// A name under the reserved ".test" TLD: the client cannot resolve it, only
// the proxy knows where it points to.
static const std::string etcd_name = "etcd.proxy.test";
static const std::string etcd_upstream_port = "2379";

static bool resolvable(std::string const& host) {
  struct addrinfo hints = {}, *addrs = nullptr;
  hints.ai_socktype = SOCK_STREAM;
  if (getaddrinfo(host.c_str(), nullptr, &hints, &addrs) != 0) {
    return false;
  }
  freeaddrinfo(addrs);
  return true;
}

static bool is_ip_literal(std::string host) {
  if (host.size() > 1 && host.front() == '[' && host.back() == ']') {
    host = host.substr(1, host.size() - 2);
  }
  unsigned char buf[sizeof(struct in6_addr)];
  return inet_pton(AF_INET, host.c_str(), buf) == 1 ||
         inet_pton(AF_INET6, host.c_str(), buf) == 1;
}

// A minimal HTTP CONNECT proxy that, like the proxies this mode is meant for,
// only tunnels to known host names and refuses IP targets with 403.
class ConnectProxy {
 public:
  explicit ConnectProxy(std::map<std::string, std::string> const& routes)
      : routes_(routes) {
    listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in addr = {};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t len = sizeof(addr);
    REQUIRE(bind(listen_fd_, (struct sockaddr*) &addr, len) == 0);
    REQUIRE(listen(listen_fd_, 16) == 0);
    REQUIRE(getsockname(listen_fd_, (struct sockaddr*) &addr, &len) == 0);
    port_ = ntohs(addr.sin_port);
    acceptor_ = std::thread([this]() { serve(); });
  }

  ~ConnectProxy() {
    shutdown(listen_fd_, SHUT_RDWR);
    acceptor_.join();
    close(listen_fd_);
    {
      std::lock_guard<std::mutex> lock(mtx_);
      for (int fd : fds_) {
        shutdown(fd, SHUT_RDWR);
      }
    }
    for (auto& t : tunnels_) {
      t.join();
    }
    for (int fd : fds_) {
      close(fd);
    }
  }

  std::string url() const {
    return "http://127.0.0.1:" + std::to_string(port_);
  }

  std::vector<std::string> targets() {
    std::lock_guard<std::mutex> lock(mtx_);
    return targets_;
  }

 private:
  void serve() {
    while (true) {
      int fd = accept(listen_fd_, nullptr, nullptr);
      if (fd < 0) {
        return;
      }
      std::lock_guard<std::mutex> lock(mtx_);
      fds_.push_back(fd);
      tunnels_.emplace_back([this, fd]() { handle(fd); });
    }
  }

  void handle(int client) {
    std::string request;
    char buf[4096];
    size_t header_end;
    while ((header_end = request.find("\r\n\r\n")) == std::string::npos) {
      ssize_t n = recv(client, buf, sizeof(buf), 0);
      if (n <= 0) {
        return;
      }
      request.append(buf, n);
    }
    std::string method, target;
    std::istringstream(request.substr(0, request.find("\r\n"))) >> method >>
        target;
    {
      std::lock_guard<std::mutex> lock(mtx_);
      targets_.push_back(target);
    }

    std::string host = target.substr(0, target.rfind(':'));
    auto route = routes_.find(target);
    if (method != "CONNECT") {
      reply(client, "405 Method Not Allowed");
      return;
    }
    if (is_ip_literal(host)) {
      reply(client, "403 Forbidden");
      return;
    }
    int upstream = -1;
    if (route != routes_.end()) {
      upstream = dial(route->second);
    }
    if (upstream < 0) {
      reply(client, "502 Bad Gateway");
      return;
    }
    {
      std::lock_guard<std::mutex> lock(mtx_);
      fds_.push_back(upstream);
    }
    reply(client, "200 Connection established");
    send_all(upstream, request.substr(header_end + 4));
    relay(client, upstream);
  }

  static int dial(std::string const& address) {
    std::string host = address.substr(0, address.rfind(':'));
    std::string port = address.substr(address.rfind(':') + 1);
    struct addrinfo hints = {}, *addrs = nullptr;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICHOST;
    if (getaddrinfo(host.c_str(), port.c_str(), &hints, &addrs) != 0) {
      return -1;
    }
    int fd = socket(addrs->ai_family, SOCK_STREAM, 0);
    if (connect(fd, addrs->ai_addr, addrs->ai_addrlen) != 0) {
      close(fd);
      fd = -1;
    }
    freeaddrinfo(addrs);
    return fd;
  }

  static void reply(int fd, std::string const& status) {
    send_all(fd, "HTTP/1.1 " + status + "\r\n\r\n");
  }

  static bool send_all(int fd, std::string const& data) {
    size_t sent = 0;
    while (sent < data.size()) {
      ssize_t n =
          send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
      if (n <= 0) {
        return false;
      }
      sent += n;
    }
    return true;
  }

  static void relay(int a, int b) {
    struct pollfd fds[2] = {{a, POLLIN, 0}, {b, POLLIN, 0}};
    char buf[16384];
    while (poll(fds, 2, -1) > 0) {
      for (int i = 0; i < 2; ++i) {
        if (fds[i].revents == 0) {
          continue;
        }
        ssize_t n = recv(fds[i].fd, buf, sizeof(buf), 0);
        if (n <= 0 || !send_all(fds[1 - i].fd, std::string(buf, n))) {
          return;
        }
      }
    }
  }

  std::map<std::string, std::string> routes_;
  int listen_fd_ = -1;
  int port_ = 0;
  std::thread acceptor_;
  std::mutex mtx_;
  std::vector<std::thread> tunnels_;
  std::vector<int> fds_;
  std::vector<std::string> targets_;
};

static grpc::ChannelArguments with_proxy(ConnectProxy const& proxy) {
  grpc::ChannelArguments arguments;
  arguments.SetString("grpc.http_proxy", proxy.url());  // GRPC_ARG_HTTP_PROXY
  return arguments;
}

// older grpc versions (e.g. 1.30) report every lame channel error like this
static bool is_lame_channel_error(std::string const& message,
                                  std::string const& expected) {
  return message == expected || message == "lame client channel";
}

static std::map<std::string, std::string> routes() {
  return {{etcd_name + ":" + etcd_upstream_port,
           "127.0.0.1:" + etcd_upstream_port}};
}

TEST_CASE("setup") {
  // make sure the proxy is not bypassed for the targets used below
  unsetenv("no_proxy");
  unsetenv("NO_PROXY");
  REQUIRE_FALSE(resolvable(etcd_name));
}

TEST_CASE("connect by host name through a CONNECT proxy") {
  ConnectProxy proxy(routes());
  {
    etcd::SyncClient etcd("dns:///" + etcd_name + ":" + etcd_upstream_port,
                          with_proxy(proxy));
    REQUIRE(etcd.set("/test/proxy", "42").is_ok());
    etcd::Response resp = etcd.get("/test/proxy");
    REQUIRE(resp.is_ok());
    CHECK("42" == resp.value().as_string());
    REQUIRE(etcd.rm("/test/proxy").is_ok());
  }
  for (auto const& target : proxy.targets()) {
    CHECK(target == etcd_name + ":" + etcd_upstream_port);
  }
  CHECK_FALSE(proxy.targets().empty());
}

TEST_CASE("resolved addresses reach the proxy as IP targets") {
  ConnectProxy proxy(routes());
  {
    etcd::SyncClient etcd("http://127.0.0.1:" + etcd_upstream_port,
                          with_proxy(proxy));
    CHECK_FALSE(etcd.head().is_ok());
  }
  REQUIRE_FALSE(proxy.targets().empty());
  CHECK(proxy.targets()[0] == "127.0.0.1:" + etcd_upstream_port);
}

TEST_CASE("host names are resolved by the library by default") {
  ConnectProxy proxy(routes());
  {
    etcd::SyncClient etcd("http://" + etcd_name + ":" + etcd_upstream_port,
                          with_proxy(proxy));
    etcd::Response resp = etcd.head();
    CHECK_FALSE(resp.is_ok());
    CHECK(is_lame_channel_error(resp.error_message(),
                                "the target uri is not valid"));
  }
  CHECK(proxy.targets().empty());
}

TEST_CASE("a dns: target accepts a single endpoint") {
  ConnectProxy proxy(routes());
  {
    etcd::SyncClient etcd("dns:///" + etcd_name + ":" + etcd_upstream_port +
                              ",dns:///" + etcd_name + ":2479",
                          with_proxy(proxy));
    etcd::Response resp = etcd.head();
    CHECK_FALSE(resp.is_ok());
    CHECK(is_lame_channel_error(
        resp.error_message(),
        "a 'dns:' target accepts only a single endpoint"));
  }
  CHECK(proxy.targets().empty());
}
