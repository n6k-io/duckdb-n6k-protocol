#include "n6k_link.hpp"

#include "arrow_ipc_encode.hpp"
#include "n6k_arrow_frame_decoder.hpp"

#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/function/table/arrow/arrow_duck_schema.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <deque>
#include <thread>
#include <vector>

namespace duckdb {
namespace n6k {

namespace {

constexpr idx_t CONTROL_STREAM = 0;

int64_t NowMs() {
	return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
	    .count();
}

void PackError(msgpack::packer<msgpack::sbuffer> &pk, const ErrorData &error) {
	PackString(pk, "exception_type");
	pk.pack(Exception::ExceptionTypeToString(error.Type()));
	PackString(pk, "exception_message");
	pk.pack(error.RawMessage());
}

std::string PackStreamEnd(int64_t ns, uint32_t link, idx_t stream, optional_ptr<const ErrorData> error) {
	msgpack::sbuffer sb;
	msgpack::packer<msgpack::sbuffer> pk(&sb);
	pk.pack_map(error ? 6 : 4);
	PackString(pk, "t");
	pk.pack(static_cast<int>(FrameType::STREAM_END));
	PackString(pk, "ns");
	pk.pack(ns);
	PackString(pk, "link");
	pk.pack(link);
	PackString(pk, "stream");
	pk.pack(stream);
	if (error) {
		PackError(pk, *error);
	}
	return std::string(sb.data(), sb.size());
}

std::string PackStreamCredit(int64_t ns, uint32_t link, idx_t stream, uint32_t n) {
	msgpack::sbuffer sb;
	msgpack::packer<msgpack::sbuffer> pk(&sb);
	pk.pack_map(5);
	PackString(pk, "t");
	pk.pack(static_cast<int>(FrameType::STREAM_CREDIT));
	PackString(pk, "ns");
	pk.pack(ns);
	PackString(pk, "link");
	pk.pack(link);
	PackString(pk, "stream");
	pk.pack(stream);
	PackString(pk, "n");
	pk.pack(n);
	return std::string(sb.data(), sb.size());
}

std::string PackStreamData(int64_t ns, uint32_t link, idx_t stream, bool fin, const char *data, size_t len) {
	msgpack::sbuffer sb;
	msgpack::packer<msgpack::sbuffer> pk(&sb);
	pk.pack_map(5);
	PackString(pk, "t");
	pk.pack(static_cast<int>(FrameType::STREAM_DATA));
	PackString(pk, "ns");
	pk.pack(ns);
	PackString(pk, "link");
	pk.pack(link);
	PackString(pk, "stream");
	pk.pack(stream);
	PackString(pk, "fin");
	pk.pack(fin);
	std::string frame(sb.data(), sb.size());
	frame.append(data, len);
	return frame;
}

//! `[u32 header_len][header][arrow]`.
struct Inbound {
	std::string payload;
	size_t header_len = 0;
};

//! Decodes one stream's rows, on several threads at once after the first frame has primed it. Rows still undecoded
//! keep it alive after the stream.
class StreamDecoder {
public:
	StreamDecoder(DatabaseInstance &db, uint32_t link_p, idx_t stream_p, vector<LogicalType> types_p)
	    : link(link_p), stream(stream_p), types(std::move(types_p)), codec(db) {
	}

	bool Primed() const {
		return !schema_message.empty();
	}

	void Decode(const std::string &payload, size_t offset, DataChunk &rows) {
		auto worker = Borrow();
		Push(worker->decoder, payload.data() + offset, payload.size() - offset);
		if (!Primed()) {
			Prime(worker->decoder);
		}
		if (!worker->scan) {
			worker->scan = make_uniq<ArrowScanLocalState>(make_uniq<ArrowArrayWrapper>(), *codec.context);
			for (idx_t c = 0; c < types.size(); c++) {
				worker->scan->column_ids.push_back(c);
			}
		}
		Convert(*worker, rows);
		// One that threw is never returned: a decoder is unusable after an error.
		std::lock_guard<std::mutex> guard(lock);
		idle.push_back(std::move(worker));
	}

private:
	struct Worker {
		N6kArrowFrameDecoder decoder;
		unique_ptr<ArrowScanLocalState> scan;
	};

	unique_ptr<Worker> Borrow() {
		{
			std::lock_guard<std::mutex> guard(lock);
			if (!idle.empty()) {
				auto worker = std::move(idle.back());
				idle.pop_back();
				return worker;
			}
		}
		auto worker = make_uniq<Worker>();
		Push(worker->decoder, schema_message.data(), schema_message.size());
		return worker;
	}

	void Push(N6kArrowFrameDecoder &decoder, const char *data, size_t len) const {
		if (!decoder.PushFrame(reinterpret_cast<const uint8_t *>(data), len)) {
			throw IOException("n6k: stream %llu of link %llu sent bad Arrow: %s", stream, link, decoder.ErrorMessage());
		}
	}

	void Prime(const N6kArrowFrameDecoder &decoder) {
		if (!decoder.HasSchema()) {
			throw IOException("n6k: stream %llu of link %llu sent rows before a schema", stream, link);
		}
		ArrowTableFunction::PopulateArrowTableSchema(*codec.context, arrow_table, *decoder.GetSchema());
		wire_types = arrow_table.GetTypes();
		if (wire_types.size() != types.size()) {
			throw IOException("n6k: stream %llu of link %llu sent %llu columns, %llu expected", stream, link,
			                  wire_types.size(), types.size());
		}
		any_cast = wire_types != types;
		schema_message = decoder.SchemaMessage();
	}

	void Convert(Worker &worker, DataChunk &rows) {
		auto wrapper = make_shared_ptr<ArrowArrayWrapper>();
		if (!worker.decoder.TryPopBatch(&wrapper->arrow_array)) {
			throw IOException("n6k: stream %llu of link %llu sent a frame with no rows", stream, link);
		}
		const auto count = static_cast<idx_t>(wrapper->arrow_array.length);
		if (count > STANDARD_VECTOR_SIZE) {
			throw IOException("n6k: stream %llu of link %llu sent %llu rows in one frame", stream, link, count);
		}
		auto &scan = *worker.scan;
		scan.Reset();
		scan.chunk = std::move(wrapper);
		auto &columns = arrow_table.GetColumns();
		rows.SetChildCardinality(count);
		if (!any_cast) {
			ArrowTableFunction::ArrowToDuckDB(scan, columns, rows);
			rows.Verify();
			return;
		}
		auto &context = *codec.context;
		DataChunk wire;
		wire.Initialize(context, wire_types);
		wire.SetChildCardinality(count);
		ArrowTableFunction::ArrowToDuckDB(scan, columns, wire);
		for (idx_t c = 0; c < rows.ColumnCount(); c++) {
			if (wire_types[c] != types[c]) {
				VectorOperations::Cast(context, wire.data[c], rows.data[c], count);
			} else {
				rows.data[c].Reference(wire.data[c]);
			}
		}
		rows.Verify();
	}

	const uint32_t link;
	const idx_t stream;
	const vector<LogicalType> types;
	Connection codec;

	// Set by the first frame, before any other thread can hold rows of this stream.
	ArrowTableSchema arrow_table;
	vector<LogicalType> wire_types;
	bool any_cast = false;
	std::string schema_message;

	std::mutex lock;
	std::vector<unique_ptr<Worker>> idle;
};

class UndecodedRows : public CrossingRows {
public:
	UndecodedRows(std::shared_ptr<StreamDecoder> decoder_p, std::string payload_p, size_t offset_p,
	              shared_ptr<N6kUndecodedBudget> budget_p, idx_t reserved_p)
	    : decoder(std::move(decoder_p)), payload(std::move(payload_p)), offset(offset_p), budget(std::move(budget_p)),
	      reserved(reserved_p) {
	}
	~UndecodedRows() override {
		budget->Release(reserved);
	}

	void Decode(DataChunk &out) override {
		decoder->Decode(payload, offset, out);
	}

private:
	std::shared_ptr<StreamDecoder> decoder;
	std::string payload;
	size_t offset;
	shared_ptr<N6kUndecodedBudget> budget;
	idx_t reserved;
};

} // namespace

N6kUndecodedBudget::N6kUndecodedBudget(DatabaseInstance &db) : buffer_manager(BufferManager::GetBufferManager(db)) {
}

shared_ptr<N6kUndecodedBudget> N6kUndecodedBudget::Of(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<N6kUndecodedBudget>(ObjectType(), db);
}

bool N6kUndecodedBudget::TryReserve(idx_t bytes, idx_t limit) {
	if (held.fetch_add(bytes) + bytes > limit) {
		held -= bytes;
		return false;
	}
	try {
		buffer_manager.ReserveMemory(bytes);
	} catch (const OutOfMemoryException &) {
		held -= bytes;
		return false;
	} catch (...) {
		held -= bytes;
		throw;
	}
	return true;
}

void N6kUndecodedBudget::Release(idx_t bytes) {
	buffer_manager.FreeReservedMemory(bytes);
	held -= bytes;
}

ErrorData ErrorOf(const msgpack::object &header) {
	if (!HasKey(header, "exception_type")) {
		return ErrorData();
	}
	return ErrorData(Exception::StringToExceptionType(GetStr(header, "exception_type")),
	                 GetStr(header, "exception_message"));
}

bool IsLinkFrame(FrameType type) {
	switch (type) {
	case FrameType::LINK_OPEN:
	case FrameType::LINK_CANCEL:
	case FrameType::LINK_CLOSE:
	case FrameType::LINK_END:
	case FrameType::STREAM_DATA:
	case FrameType::STREAM_END:
	case FrameType::STREAM_CREDIT:
		return true;
	default:
		return false;
	}
}

std::string PackLinkFrame(FrameType type, int64_t ns, uint32_t link) {
	msgpack::sbuffer sb;
	msgpack::packer<msgpack::sbuffer> pk(&sb);
	pk.pack_map(3);
	PackString(pk, "t");
	pk.pack(static_cast<int>(type));
	PackString(pk, "ns");
	pk.pack(ns);
	PackString(pk, "link");
	pk.pack(link);
	return std::string(sb.data(), sb.size());
}

std::string PackLinkOpen(int64_t ns, uint32_t link, const std::string &txn) {
	msgpack::sbuffer sb;
	msgpack::packer<msgpack::sbuffer> pk(&sb);
	pk.pack_map(4);
	PackString(pk, "t");
	pk.pack(static_cast<int>(FrameType::LINK_OPEN));
	PackString(pk, "ns");
	pk.pack(ns);
	PackString(pk, "link");
	pk.pack(link);
	PackString(pk, "txn");
	pk.pack(txn);
	return std::string(sb.data(), sb.size());
}

std::string PackLinkEnd(int64_t ns, uint32_t link, optional_ptr<const ErrorData> error) {
	msgpack::sbuffer sb;
	msgpack::packer<msgpack::sbuffer> pk(&sb);
	pk.pack_map(error ? 5 : 3);
	PackString(pk, "t");
	pk.pack(static_cast<int>(FrameType::LINK_END));
	PackString(pk, "ns");
	pk.pack(ns);
	PackString(pk, "link");
	pk.pack(link);
	if (error) {
		PackError(pk, *error);
	}
	return std::string(sb.data(), sb.size());
}

struct N6kLinkSlot {
	explicit N6kLinkSlot(idx_t id_p) : id(id_p) {
	}

	const idx_t id;

	// Guarded by N6kLinkState::lock.
	bool opened = false;
	optional_ptr<CrossingReceiver> receiver;
	//! Which Open set `receiver`: only that handle's destruction may drop it.
	idx_t receiver_open = 0;
	std::deque<Inbound> inbound;
	std::string partial;
	size_t queued_bytes = 0;
	bool peer_ended = false;
	ErrorData peer_error;
	bool closed = false;
	bool closed_delivered = false;
	bool delivering = false;
	std::thread::id delivering_thread;
	int send_credits = DEFAULT_BATCH_CREDITS;
	int recv_window = DEFAULT_BATCH_CREDITS;
	vector<CrossingWaker> send_wakers;

	// Used by the one thread at a time that sends, and the one that delivers.
	unique_ptr<Connection> send_codec;
	unique_ptr<ArrowIpcStreamEncoder> encoder;
	std::shared_ptr<StreamDecoder> decoder;
};

class N6kLinkStream : public CrossingStream {
public:
	N6kLinkStream(std::shared_ptr<N6kLinkState> state_p, std::shared_ptr<N6kLinkSlot> slot_p, idx_t open_p)
	    : state(std::move(state_p)), slot(std::move(slot_p)), open(open_p) {
	}
	// The receiver need only outlive this handle, and crossing may drop a handle it never closed.
	~N6kLinkStream() override {
		state->StreamDetach(*slot, open);
	}

	CrossingIo Send(CrossingFrame &frame, CrossingWaker waker) override {
		return state->StreamSend(*slot, frame, waker);
	}
	void Close(optional_ptr<const ErrorData> error) override {
		state->StreamClose(*slot, error);
	}

private:
	std::shared_ptr<N6kLinkState> state;
	std::shared_ptr<N6kLinkSlot> slot;
	idx_t open;
};

N6kLinkState::N6kLinkState(DatabaseInstance &db_p, int64_t ns_p, uint32_t link_p, idx_t streams_p, SendBytes send_p,
                           idx_t undecoded_limit_p)
    : db(db_p), ns(ns_p), link(link_p), streams(streams_p), send(std::move(send_p)), undecoded_limit(undecoded_limit_p),
      undecoded(undecoded_limit > 0 ? N6kUndecodedBudget::Of(db) : nullptr), control_idle_ms(NowMs()),
      last_progress_ms(NowMs()) {
}

N6kLinkState::~N6kLinkState() = default;

void N6kLinkState::Touch() {
	last_progress_ms.store(NowMs());
}

void N6kLinkState::SendFrame(std::string frame) {
	send(std::move(frame));
}

void N6kLinkState::SetOnClose(std::function<void()> on_close_p) {
	std::lock_guard<std::mutex> guard(lock);
	on_close = std::move(on_close_p);
}

bool N6kLinkState::Ended() {
	std::lock_guard<std::mutex> guard(lock);
	return ended;
}

bool N6kLinkState::SendParked() {
	std::lock_guard<std::mutex> guard(lock);
	for (auto &entry : slots) {
		if (!entry.second->send_wakers.empty()) {
			return true;
		}
	}
	return false;
}

void N6kLinkState::SendCancel() {
	if (!cancel_sent.exchange(true)) {
		send(PackLinkFrame(FrameType::LINK_CANCEL, ns, link));
	}
}

std::shared_ptr<N6kLinkSlot> N6kLinkState::SlotOf(idx_t id) {
	auto it = slots.find(id);
	if (it != slots.end()) {
		return it->second;
	}
	if (slots.size() >= N6K_LINK_MAX_STREAMS) {
		throw IOException("n6k: link %llu opened more than %llu streams", link, N6K_LINK_MAX_STREAMS);
	}
	auto slot = std::make_shared<N6kLinkSlot>(id);
	slots[id] = slot;
	return slot;
}

unique_ptr<CrossingStream> N6kLinkState::Open(idx_t id, optional_ptr<CrossingReceiver> receiver) {
	std::shared_ptr<N6kLinkSlot> slot;
	idx_t open;
	{
		std::lock_guard<std::mutex> guard(lock);
		slot = SlotOf(id);
		slot->opened = true;
		slot->receiver = receiver;
		open = ++slot->receiver_open;
	}
	Pump(slot);
	return make_uniq<N6kLinkStream>(shared_from_this(), slot, open);
}

void N6kLinkState::StreamDetach(N6kLinkSlot &slot, idx_t open) {
	std::unique_lock<std::mutex> guard(lock);
	if (slot.receiver_open != open || !slot.receiver) {
		return;
	}
	if (slot.delivering_thread != std::this_thread::get_id()) {
		delivered.wait(guard, [&slot]() { return !slot.delivering; });
	}
	slot.receiver = nullptr;
}

void N6kLinkState::Pump(const std::shared_ptr<N6kLinkSlot> &slot_p) {
	auto &slot = *slot_p;
	std::unique_lock<std::mutex> guard(lock);
	if (slot.delivering || !slot.opened) {
		return;
	}
	slot.delivering = true;
	slot.delivering_thread = std::this_thread::get_id();
	while (!slot.closed) {
		auto receiver = slot.receiver;
		if (!slot.inbound.empty()) {
			auto next = std::move(slot.inbound.front());
			slot.inbound.pop_front();
			slot.queued_bytes -= next.payload.size();
			inbound_bytes -= next.payload.size();
			if (slot.id != CONTROL_STREAM) {
				slot.recv_window++;
			}
			const bool link_ended = ended;
			guard.unlock();
			ErrorData failure;
			try {
				if (receiver) {
					DeliverFrame(slot, std::move(next.payload), next.header_len, *receiver);
				}
				if (slot.id != CONTROL_STREAM && !link_ended) {
					send(PackStreamCredit(ns, link, slot.id, 1));
				}
			} catch (const std::exception &ex) {
				failure = ErrorData(ex);
			}
			guard.lock();
			if (failure.HasError() && !slot.peer_ended) {
				slot.peer_ended = true;
				slot.peer_error = failure;
				inbound_bytes -= slot.queued_bytes;
				slot.queued_bytes = 0;
				slot.inbound.clear();
			}
			continue;
		}
		if (receiver && !slot.closed_delivered && (slot.peer_ended || ended)) {
			slot.closed_delivered = true;
			const auto error = slot.peer_ended ? slot.peer_error : end_error;
			guard.unlock();
			receiver->Closed(error.HasError() ? &error : nullptr);
			guard.lock();
			continue;
		}
		break;
	}
	slot.delivering = false;
	slot.delivering_thread = std::thread::id();
	guard.unlock();
	delivered.notify_all();
}

void N6kLinkState::Deliver(FrameType type, const msgpack::object &header, const char *body, size_t body_len) {
	Touch();
	if (type == FrameType::LINK_END) {
		Fail(ErrorOf(header));
		return;
	}
	const auto stream = GetInt(header, "stream", -1);
	if (stream < 0) {
		throw IOException("n6k: a link frame names no stream");
	}
	const auto id = static_cast<idx_t>(stream);
	switch (type) {
	case FrameType::STREAM_DATA:
		DeliverData(id, header, body, body_len);
		break;
	case FrameType::STREAM_END:
		DeliverEnd(id, header);
		break;
	case FrameType::STREAM_CREDIT:
		DeliverCredit(id, header);
		break;
	default:
		throw IOException("n6k: unexpected frame on a link");
	}
}

void N6kLinkState::DeliverData(idx_t id, const msgpack::object &header, const char *body, size_t body_len) {
	const auto *fin_key = FindKey(header, "fin");
	const bool fin = fin_key && fin_key->type == msgpack::type::BOOLEAN && fin_key->via.boolean;
	std::shared_ptr<N6kLinkSlot> slot;
	{
		std::lock_guard<std::mutex> guard(lock);
		slot = SlotOf(id);
		if (slot->closed) {
			return;
		}
		if (inbound_bytes + body_len > N6K_LINK_MAX_INBOUND_BYTES) {
			throw IOException("n6k: link %llu holds more than %llu inbound bytes", link, N6K_LINK_MAX_INBOUND_BYTES);
		}
		slot->partial.append(body, body_len);
		slot->queued_bytes += body_len;
		inbound_bytes += body_len;
		if (!fin) {
			return;
		}
		if (id != CONTROL_STREAM && --slot->recv_window < 0) {
			throw IOException("n6k: stream %llu of link %llu sent past its credit", id, link);
		}
		if (slot->partial.size() < sizeof(uint32_t)) {
			throw IOException("n6k: stream %llu of link %llu sent a frame with no header length", id, link);
		}
		uint32_t header_len;
		std::memcpy(&header_len, slot->partial.data(), sizeof(header_len));
		if (slot->partial.size() - sizeof(uint32_t) < header_len) {
			throw IOException("n6k: stream %llu of link %llu sent a frame shorter than its header", id, link);
		}
		Inbound frame;
		frame.header_len = header_len;
		frame.payload = std::move(slot->partial);
		slot->partial.clear();
		slot->inbound.push_back(std::move(frame));
		if (id == CONTROL_STREAM) {
			control_unanswered++;
			control_idle_ms.store(0);
		}
	}
	Pump(slot);
}

void N6kLinkState::DeliverEnd(idx_t id, const msgpack::object &header) {
	std::shared_ptr<N6kLinkSlot> slot;
	vector<CrossingWaker> to_wake;
	{
		std::lock_guard<std::mutex> guard(lock);
		slot = SlotOf(id);
		if (slot->peer_ended) {
			return;
		}
		slot->peer_ended = true;
		slot->peer_error = ErrorOf(header);
		std::swap(to_wake, slot->send_wakers);
	}
	for (auto &waker : to_wake) {
		waker.Wake();
	}
	Pump(slot);
}

void N6kLinkState::DeliverCredit(idx_t id, const msgpack::object &header) {
	const auto n = GetInt(header, "n", 0);
	if (n <= 0 || n > DEFAULT_BATCH_CREDITS) {
		throw IOException("n6k: stream %llu of link %llu granted %lld credits", id, link, n);
	}
	vector<CrossingWaker> to_wake;
	{
		std::lock_guard<std::mutex> guard(lock);
		auto slot = SlotOf(id);
		slot->send_credits += static_cast<int>(n);
		if (slot->send_credits > DEFAULT_BATCH_CREDITS) {
			throw IOException("n6k: stream %llu of link %llu granted credit it never used", id, link);
		}
		std::swap(to_wake, slot->send_wakers);
	}
	for (auto &waker : to_wake) {
		waker.Wake();
	}
}

void N6kLinkState::Fail(const ErrorData &error) {
	vector<CrossingWaker> to_wake;
	vector<std::shared_ptr<N6kLinkSlot>> open;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (ended) {
			return;
		}
		ended = true;
		end_error = error;
		for (auto &entry : slots) {
			auto &slot = *entry.second;
			open.push_back(entry.second);
			for (auto &waker : slot.send_wakers) {
				to_wake.push_back(waker);
			}
			slot.send_wakers.clear();
		}
	}
	for (auto &waker : to_wake) {
		waker.Wake();
	}
	for (auto &slot : open) {
		Pump(slot);
	}
}

CrossingIo N6kLinkState::StreamSend(N6kLinkSlot &slot, CrossingFrame &frame, const CrossingWaker &waker) {
	ErrorData failure;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (slot.peer_ended || ended) {
			failure = slot.peer_ended ? slot.peer_error : end_error;
			if (!failure.HasError()) {
				return CrossingIo::DONE;
			}
		} else if (slot.id != CONTROL_STREAM) {
			if (slot.send_credits == 0) {
				if (std::find(slot.send_wakers.begin(), slot.send_wakers.end(), waker) == slot.send_wakers.end()) {
					slot.send_wakers.push_back(waker);
				}
				return CrossingIo::WAIT;
			}
			slot.send_credits--;
		}
	}
	if (failure.HasError()) {
		failure.Throw();
	}
	std::string arrow;
	if (frame.rows.ColumnCount() > 0 && frame.rows.size() > 0) {
		arrow = EncodeRows(slot, frame.rows);
	}
	const auto header_len = static_cast<uint32_t>(frame.header.size());
	std::string payload;
	payload.reserve(sizeof(header_len) + frame.header.size() + arrow.size());
	payload.append(reinterpret_cast<const char *>(&header_len), sizeof(header_len));
	payload.append(frame.header);
	payload.append(arrow);
	size_t offset = 0;
	while (true) {
		const auto len = MinValue<size_t>(N6K_STREAM_FRAGMENT_BYTES, payload.size() - offset);
		const bool fin = offset + len == payload.size();
		send(PackStreamData(ns, link, slot.id, fin, payload.data() + offset, len));
		offset += len;
		if (fin) {
			break;
		}
	}
	if (slot.id == CONTROL_STREAM) {
		std::lock_guard<std::mutex> guard(lock);
		if (control_unanswered > 0) {
			control_unanswered--;
			if (control_unanswered == 0) {
				control_idle_ms.store(NowMs());
			}
		}
	}
	Touch();
	return CrossingIo::TAKEN;
}

void N6kLinkState::StreamClose(N6kLinkSlot &slot, optional_ptr<const ErrorData> error) {
	std::function<void()> hook;
	bool link_ended;
	{
		std::unique_lock<std::mutex> guard(lock);
		if (slot.closed) {
			return;
		}
		slot.closed = true;
		inbound_bytes -= slot.queued_bytes;
		slot.queued_bytes = 0;
		slot.inbound.clear();
		slot.partial.clear();
		if (slot.delivering_thread != std::this_thread::get_id()) {
			delivered.wait(guard, [&slot]() { return !slot.delivering; });
		}
		slot.receiver = nullptr;
		link_ended = ended;
		hook = on_close;
	}
	try {
		if (hook) {
			hook();
		}
		if (!link_ended) {
			send(PackStreamEnd(ns, link, slot.id, error));
		}
	} catch (...) { // NOLINT(bugprone-empty-catch): Close never throws, and a dead transport fails the link anyway
	}
}

std::string N6kLinkState::EncodeRows(N6kLinkSlot &slot, DataChunk &rows) {
	rows.Flatten();
	std::string out;
	if (!slot.encoder) {
		slot.send_codec = make_uniq<Connection>(db);
		auto types = rows.GetTypes();
		vector<string> names;
		for (idx_t c = 0; c < types.size(); c++) {
			names.push_back("c" + std::to_string(c));
		}
		slot.encoder = make_uniq<ArrowIpcStreamEncoder>(*slot.send_codec->context, types, names);
		out = slot.encoder->SchemaMessage();
	}
	out += slot.encoder->EncodeChunk(rows);
	return out;
}

void N6kLinkState::DeliverFrame(N6kLinkSlot &slot, std::string payload, size_t header_len, CrossingReceiver &receiver) {
	CrossingFrame frame;
	frame.header.assign(payload, sizeof(uint32_t), header_len);
	const auto arrow_at = sizeof(uint32_t) + header_len;
	if (payload.size() > arrow_at) {
		if (!slot.decoder) {
			slot.decoder = std::make_shared<StreamDecoder>(db, link, slot.id, receiver.Types());
		}
		const idx_t bytes = payload.capacity();
		if (undecoded && slot.decoder->Primed() && undecoded->TryReserve(bytes, undecoded_limit)) {
			receiver.DeliverRows(
			    frame.header, make_uniq<UndecodedRows>(slot.decoder, std::move(payload), arrow_at, undecoded, bytes));
			return;
		}
		frame.rows.Initialize(Allocator::DefaultAllocator(), receiver.Types());
		slot.decoder->Decode(payload, arrow_at, frame.rows);
	}
	receiver.Deliver(frame);
}

} // namespace n6k
} // namespace duckdb
