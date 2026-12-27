#include "catch.hpp"
#include "framework/n6k_peer.hpp"
#include "framework/n6k_twin.hpp"
#include "ws_msgpack.hpp"

#include <array>
#include <chrono>
#include <memory>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace duckdb;
using n6k_test::PackPush;
using n6k_test::ReadExactWithin;
using n6k_test::ScriptedPeer;
using n6k_test::WriteFramed;

namespace {

using Packer = msgpack::packer<msgpack::sbuffer>;

struct Frame {
	msgpack::object_handle handle;
	const msgpack::object &Get() const {
		return handle.get();
	}
	int64_t Type() const {
		return n6k::GetInt(Get(), "t", -1);
	}
};

n6k_test::SchemaWriter Schemas(std::vector<std::string> names) {
	return [names](Packer &pk) {
		pk.pack_array(static_cast<uint32_t>(names.size()));
		for (auto &name : names) {
			pk.pack(name);
		}
	};
}

std::string PackTaggedPush(int64_t ns, const std::string &catalog, const std::string &schema) {
	msgpack::sbuffer sbuf;
	Packer pk(&sbuf);
	pk.pack_map(5);
	n6k::PackString(pk, "t");
	pk.pack(static_cast<int>(n6k::FrameType::PUSH));
	n6k::PackString(pk, "ns");
	pk.pack(ns);
	n6k::PackString(pk, "op");
	pk.pack(static_cast<int>(n6k::OP_CATALOG_INVALIDATED));
	n6k::PackString(pk, "catalog");
	pk.pack(catalog);
	n6k::PackString(pk, "schemas");
	pk.pack_array(1);
	pk.pack(schema);
	return std::string(sbuf.data(), sbuf.size());
}

class RawClient {
public:
	explicit RawClient(int fd_p) : fd(fd_p) {
	}

	template <size_t N>
	void Hello(const std::array<const char *, N> &caps) {
		Send(n6k::PackHello(static_cast<int>(n6k::FrameType::HELLO), "", caps));
		REQUIRE(Next(n6k::FrameType::HELLO_ACK));
	}

	void Open(int64_t ns, const std::string &catalog) {
		Send(n6k::PackOpen(static_cast<int>(n6k::FrameType::OPEN), static_cast<uint64_t>(ns), catalog));
		REQUIRE(Next(n6k::FrameType::OPEN_ACK));
	}

	void Exec(int64_t ns, int64_t id, const std::string &sql) {
		msgpack::sbuffer sbuf;
		Packer pk(&sbuf);
		pk.pack_map(5);
		n6k::PackString(pk, "t");
		pk.pack(static_cast<int>(n6k::FrameType::REQ));
		n6k::PackString(pk, "id");
		pk.pack(id);
		n6k::PackString(pk, "ns");
		pk.pack(ns);
		n6k::PackString(pk, "op");
		pk.pack(static_cast<int>(n6k::OP_EXEC));
		n6k::PackString(pk, "sql");
		pk.pack(sql);
		Send(std::string(sbuf.data(), sbuf.size()));
	}

	std::unique_ptr<Frame> Next(n6k::FrameType type) {
		for (;;) {
			auto frame = Read();
			if (!frame || frame->Type() == static_cast<int64_t>(type)) {
				return frame;
			}
		}
	}

	std::vector<std::unique_ptr<Frame>> PushesBeforePong() {
		const int64_t id = next_ping++;
		msgpack::sbuffer sbuf;
		Packer pk(&sbuf);
		pk.pack_map(2);
		n6k::PackString(pk, "t");
		pk.pack(static_cast<int>(n6k::FrameType::PING));
		n6k::PackString(pk, "id");
		pk.pack(id);
		Send(std::string(sbuf.data(), sbuf.size()));
		std::vector<std::unique_ptr<Frame>> pushes;
		for (;;) {
			auto frame = Read();
			REQUIRE(frame);
			if (frame->Type() == static_cast<int64_t>(n6k::FrameType::PONG) &&
			    n6k::GetInt(frame->Get(), "id", -1) == id) {
				return pushes;
			}
			if (frame->Type() == static_cast<int64_t>(n6k::FrameType::PUSH)) {
				pushes.push_back(std::move(frame));
			}
		}
	}

private:
	void Send(const std::string &frame) {
		REQUIRE(WriteFramed(fd, frame));
	}

	std::unique_ptr<Frame> Read() {
		for (;;) {
			const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
			char header[n6k::STREAM_HEADER_BYTES];
			if (!ReadExactWithin(fd, header, sizeof(header), deadline)) {
				return nullptr;
			}
			std::string payload(n6k::StreamPayloadLength(header), '\0');
			if (!payload.empty() && !ReadExactWithin(fd, &payload[0], payload.size(), deadline)) {
				return nullptr;
			}
			if (static_cast<unsigned char>(header[4]) != static_cast<unsigned char>(n6k::StreamFrameType::N6K)) {
				continue;
			}
			size_t offset = 0;
			std::unique_ptr<Frame> frame(new Frame());
			frame->handle = msgpack::unpack(payload.data(), payload.size(), offset);
			return frame;
		}
	}

	int fd;
	int64_t next_ping = 1;
};

// One DuckDB that ATTACHes a scripted upstream as `up` and serves its own `local` to raw clients.
class Compute {
public:
	Compute() {
		ExtensionLoader client_loader(*db.instance, "n6k_client");
		LoadInternal(client_loader);
		ExtensionLoader server_loader(*db.instance, "n6k_server");
		N6kServerLoadInternal(server_loader);
		Run("ATTACH ':memory:' AS local");
		Run("ATTACH ':memory:' AS local2");
		const auto connection_id = TwinRows(con, "SELECT connection_id FROM n6k_connect(wsFd => " +
		                                             std::to_string(upstream.ClientFd()) + ", token => '')")
		                               .at(0);
		Run("ATTACH '' AS up (TYPE n6k, CONNECTION '" + connection_id + "')");
		REQUIRE(upstream.OpenNs() != 0);
	}

	~Compute() {
		for (auto &served : serves) {
			n6k::ShutdownSocket(served->pair[0]);
			n6k::ShutdownSocket(served->pair[1]);
		}
		for (auto &served : serves) {
			if (served->thread.joinable()) {
				served->thread.join();
			}
			::close(served->pair[0]);
			::close(served->pair[1]);
		}
	}

	Compute(const Compute &) = delete;
	Compute &operator=(const Compute &) = delete;

	RawClient &Serve() {
		serves.push_back(make_uniq<Served>());
		auto &served = *serves.back();
		if (::socketpair(AF_UNIX, SOCK_STREAM, 0, served.pair) != 0) {
			throw std::runtime_error("socketpair failed");
		}
		const auto session_id =
		    TwinRows(con, "SELECT session_id FROM n6k_serve_create_session(" + std::to_string(served.pair[1]) + ")")
		        .at(0);
		served.thread = std::thread([this, session_id] {
			Connection serve_con(db);
			serve_con.Query("CALL n6k_serve_fd('" + session_id + "'::UUID, 'local', 'local2')");
		});
		served.client = make_uniq<RawClient>(served.pair[0]);
		return *served.client;
	}

	void Run(const std::string &sql) {
		TwinRun(con, sql);
	}

	ScriptedPeer upstream;

private:
	struct Served {
		int pair[2] = {-1, -1};
		std::thread thread;
		unique_ptr<RawClient> client;
	};

	DuckDB db {nullptr};
	Connection con {db};
	std::vector<unique_ptr<Served>> serves;
};

const std::array<const char *, 1> WITH_CAP = {{n6k::CAP_ATTACHED_INVALIDATIONS}};
const std::array<const char *, 0> NO_CAPS = {{}};

void RequireAttachedPush(const Frame &push, const std::string &catalog, const std::vector<std::string> &schemas) {
	REQUIRE(n6k::GetInt(push.Get(), "op", -1) == n6k::OP_CATALOG_INVALIDATED);
	REQUIRE(n6k::GetStr(push.Get(), "catalog") == catalog);
	REQUIRE(n6k::GetStrArray(push.Get(), "schemas") == schemas);
}

} // namespace

TEST_CASE("an upstream invalidation reaches a capable served socket once, tagged with the alias",
          "[attached_invalidations]") {
	Compute compute;
	auto &client = compute.Serve();
	client.Hello(WITH_CAP);
	client.Open(1, "local");
	client.Open(2, "local2");

	compute.upstream.Send(PackPush(compute.upstream.OpenNs(), Schemas({"main"})));

	auto push = client.Next(n6k::FrameType::PUSH);
	REQUIRE(push);
	RequireAttachedPush(*push, "up", {"main"});
	REQUIRE(n6k::GetInt(push->Get(), "ns", 0) == 1);
	REQUIRE(client.PushesBeforePong().empty());
}

TEST_CASE("a capable socket with no open session gets the push without an ns", "[attached_invalidations]") {
	Compute compute;
	auto &client = compute.Serve();
	client.Hello(WITH_CAP);
	// HELLO_ACK precedes the grant taking effect; a PONG follows it.
	REQUIRE(client.PushesBeforePong().empty());

	compute.upstream.Send(PackPush(compute.upstream.OpenNs(), Schemas({"main"})));

	auto push = client.Next(n6k::FrameType::PUSH);
	REQUIRE(push);
	RequireAttachedPush(*push, "up", {"main"});
	REQUIRE_FALSE(n6k::HasKey(push->Get(), "ns"));
	REQUIRE(client.PushesBeforePong().empty());
}

TEST_CASE("a socket without the capability gets no attached invalidation", "[attached_invalidations]") {
	Compute compute;
	auto &capable = compute.Serve();
	capable.Hello(WITH_CAP);
	capable.Open(1, "local");
	auto &plain = compute.Serve();
	plain.Hello(NO_CAPS);
	plain.Open(1, "local");

	compute.upstream.Send(PackPush(compute.upstream.OpenNs(), Schemas({"main"})));

	REQUIRE(capable.Next(n6k::FrameType::PUSH));
	REQUIRE(plain.PushesBeforePong().empty());
}

TEST_CASE("an upstream push that is already tagged or names no schema is not forwarded", "[attached_invalidations]") {
	Compute compute;
	auto &client = compute.Serve();
	client.Hello(WITH_CAP);
	client.Open(1, "local");

	compute.upstream.Send(PackTaggedPush(compute.upstream.OpenNs(), "elsewhere", "main"));
	compute.upstream.Send(PackPush(compute.upstream.OpenNs(), Schemas({})));
	compute.upstream.Send(PackPush(compute.upstream.OpenNs(), Schemas({"after"})));

	auto push = client.Next(n6k::FrameType::PUSH);
	REQUIRE(push);
	RequireAttachedPush(*push, "up", {"after"});
}

TEST_CASE("a host invalidation of a served catalog is untagged, as before", "[attached_invalidations]") {
	Compute compute;
	auto &client = compute.Serve();
	client.Hello(WITH_CAP);
	client.Open(1, "local");

	compute.Run("CALL n6k_serve_push_invalidate('local', 'main')");

	auto push = client.Next(n6k::FrameType::PUSH);
	REQUIRE(push);
	REQUIRE_FALSE(n6k::HasKey(push->Get(), "catalog"));
	REQUIRE(n6k::GetStrArray(push->Get(), "schemas") == std::vector<std::string> {"main"});
}

TEST_CASE("a served client cannot call the attached-invalidation push", "[attached_invalidations]") {
	Compute compute;
	auto &client = compute.Serve();
	client.Hello(WITH_CAP);
	client.Open(1, "local");

	client.Exec(1, 7, "CALL n6k_serve_push_attached_invalidate('up', 'main')");

	auto err = client.Next(n6k::FrameType::ERR);
	REQUIRE(err);
	REQUIRE(n6k::GetStr(err->Get(), "exception_message").find("n6k_serve_push_attached_invalidate") !=
	        std::string::npos);
	REQUIRE(client.PushesBeforePong().empty());
}
