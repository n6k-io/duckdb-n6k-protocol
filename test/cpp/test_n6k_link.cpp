#include "catch.hpp"
#include "internal/parking.hpp"
#include "n6k_link.hpp"
#include "n6k_msgpack.hpp"
#include "n6k_protocol_generated.hpp"

#include "duckdb.hpp"

#include <atomic>
#include <memory>
#include <string>

using namespace duckdb;

namespace {

constexpr int64_t kNs = 1;
constexpr uint32_t kLink = 1;
constexpr idx_t kStream = 1;

struct CountingTask : public Task {
	std::atomic<int> rescheduled {0};

	TaskExecutionResult Execute(TaskExecutionMode) override {
		return TaskExecutionResult::TASK_FINISHED;
	}
	void Reschedule() override {
		rescheduled++;
	}
};

struct Waiter {
	shared_ptr<CountingTask> task = make_shared_ptr<CountingTask>();
	shared_ptr<CrossingParking> parking = CrossingParking::Of(InterruptState(weak_ptr<Task>(task)));

	bool Woken() const {
		return task->rescheduled.load() > 0;
	}
};

void DeliverStreamEnd(n6k::N6kLinkState &link) {
	msgpack::sbuffer sbuf;
	msgpack::packer<msgpack::sbuffer> pk(&sbuf);
	pk.pack_map(4);
	n6k::PackString(pk, "t");
	pk.pack(static_cast<int>(n6k::FrameType::STREAM_END));
	n6k::PackString(pk, "ns");
	pk.pack(kNs);
	n6k::PackString(pk, "link");
	pk.pack(kLink);
	n6k::PackString(pk, "stream");
	pk.pack(kStream);
	auto handle = msgpack::unpack(sbuf.data(), sbuf.size());
	link.Deliver(n6k::FrameType::STREAM_END, handle.get(), nullptr, 0);
}

//! Spends the stream's credit, then parks two senders on it as two source threads crediting one result stream do.
void ParkTwoSenders(CrossingStream &stream, Waiter &first, Waiter &second) {
	CrossingFrame frame;
	frame.header = "1";
	for (int i = 0; i < n6k::DEFAULT_BATCH_CREDITS; i++) {
		REQUIRE(stream.Send(frame, CrossingWaker()) == CrossingIo::TAKEN);
	}
	REQUIRE(stream.Send(frame, first.parking->Waker()) == CrossingIo::WAIT);
	REQUIRE(first.parking->Park());
	REQUIRE(stream.Send(frame, second.parking->Waker()) == CrossingIo::WAIT);
	REQUIRE(second.parking->Park());
}

} // namespace

TEST_CASE("every sender waiting for a stream's credit is woken when the peer ends the stream", "[link]") {
	DuckDB db(nullptr);
	auto link = std::make_shared<n6k::N6kLinkState>(*db.instance, kNs, kLink, 4, [](std::string) {});
	auto stream = link->Open(kStream, nullptr);
	Waiter first;
	Waiter second;
	ParkTwoSenders(*stream, first, second);

	DeliverStreamEnd(*link);

	CHECK(second.Woken());
	CHECK(first.Woken());
}

TEST_CASE("every sender waiting for a stream's credit is woken when the link ends", "[link]") {
	DuckDB db(nullptr);
	auto link = std::make_shared<n6k::N6kLinkState>(*db.instance, kNs, kLink, 4, [](std::string) {});
	auto stream = link->Open(kStream, nullptr);
	Waiter first;
	Waiter second;
	ParkTwoSenders(*stream, first, second);

	link->Fail(ErrorData());

	CHECK(second.Woken());
	CHECK(first.Woken());
}
