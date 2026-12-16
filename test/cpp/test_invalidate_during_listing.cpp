#include "catch.hpp"
#include "frame_codec.hpp"
#include "framework/n6k_peer.hpp"
#include "framework/n6k_twin.hpp"
#include "n6k_catalog.hpp"

#include <atomic>
#include <string>

using namespace duckdb;
using n6k_test::PackPush;
using n6k_test::PeerRequest;
using n6k_test::ScriptedPeer;

namespace {

using Packer = msgpack::packer<msgpack::sbuffer>;

std::string PackTables(const n6k::FrameTarget &target, const std::string &comment) {
	msgpack::sbuffer sbuf;
	Packer pk(&sbuf);
	pk.pack_map(4 + n6k::NsKeyCount(target));
	n6k::PackTIdInto(pk, n6k::FrameType::RESP_CHUNK, target);
	n6k::PackString(pk, "tables");
	pk.pack_array(1);
	pk.pack_map(3);
	n6k::PackString(pk, "schema");
	pk.pack(std::string("main"));
	n6k::PackString(pk, "name");
	pk.pack(std::string("t"));
	n6k::PackString(pk, "comment");
	pk.pack(comment);
	n6k::PackString(pk, "schemas");
	pk.pack_array(0);
	return std::string(sbuf.data(), sbuf.size());
}

} // namespace

TEST_CASE("an invalidation during TABLES_LIST neither blocks its reply nor is lost", "[peer][invalidation]") {
	ScriptedPeer peer;
	DuckDB db(nullptr);
	Connection con(db);
	ExtensionLoader loader(*db.instance, "n6k_client");
	LoadInternal(loader);
	const auto connection_id = TwinRows(con, "SELECT connection_id FROM n6k_connect(wsFd => " +
	                                             std::to_string(peer.ClientFd()) + ", token => '')")
	                               .at(0);
	TwinRun(con, "ATTACH '' AS up (TYPE n6k, CONNECTION '" + connection_id + "')");

	std::atomic<int> listings {0};
	peer.OnRequest([&](const PeerRequest &request) {
		if (request.op != n6k::OP_TABLES_LIST) {
			return;
		}
		const n6k::FrameTarget target {request.ns, request.id};
		const bool first = ++listings == 1;
		if (first) {
			peer.Send(PackPush(request.ns, [](Packer &pk) {
				pk.pack_array(1);
				pk.pack(std::string("main"));
			}));
		}
		peer.Send(PackTables(target, first ? "before" : "after"));
		peer.Send(n6k::PackRespEnd(target));
	});

	optional_ptr<N6kSource> source;
	con.context->RunFunctionInTransaction(
	    [&]() { source = &Catalog::GetCatalog(*con.context, Identifier("up")).Cast<N6kCatalog>().Source(); });

	std::string comment;
	REQUIRE_NOTHROW(comment = source->Info("main", "t").comment);
	REQUIRE(comment == "before");
	REQUIRE(source->Info("main", "t").comment == "after");
	REQUIRE(source->Info("main", "t").comment == "after");
	REQUIRE(listings == 2);

	peer.OnRequest(nullptr);
}
