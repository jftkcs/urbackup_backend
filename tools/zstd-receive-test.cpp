// Local test plugin. The host supplies the server clock and mutexes.
#include "../Interface/Server.h"
#include "../urbackupcommon/CompressedPipeZstd.h"
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <initializer_list>
#include <stdexcept>
#include <thread>

IServer* Server = NULL;
class ICryptoFactory;
ICryptoFactory* crypto_fak = NULL; // Required by InternetServicePipe2, unused by this test.

namespace {
const std::string first = "first payload";
const std::string second("second\0payload", 14);

void require(bool ok, const char* message)
{
    if (!ok)
        throw std::runtime_error(message);
}

class ScriptedPipe : public IPipe
{
public:
    ScriptedPipe(std::initializer_list<std::string> chunks, int firstReadDelay = 0)
        : chunks(chunks), firstReadDelay(firstReadDelay) {}

    size_t Read(char* buffer, size_t capacity, int timeout) override
    {
        const size_t index = timeouts.size();
        require(index < chunks.size(), "unexpected backend read");
        const std::string& chunk = chunks[index];
        require(capacity > 0 && capacity >= chunk.size(), "invalid refill capacity");
        capacities.push_back(capacity);
        timeouts.push_back(timeout);
        if (index == 0 && firstReadDelay != 0)
        {
            require(timeout > 0, "expected a finite timeout");
            const int delay = firstReadDelay < 0 ? timeout : firstReadDelay;
            const int64 started = Server->getTimeMS();
            while (Server->getTimeMS() - started < delay)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (!chunk.empty())
            std::memcpy(buffer, chunk.data(), chunk.size());
        return chunk.size();
    }

    bool isReadable(int) override { ++readinessChecks; return getNumElements() != 0; }
    size_t getNumElements() override { return chunks.size() - timeouts.size(); }

    size_t Read(std::string*, int) override { throw std::runtime_error("unexpected string backend read"); }
    bool Write(const char*, size_t, int, bool) override { return false; }
    bool Write(const std::string&, int, bool) override { return false; }
    bool Flush(int) override { return false; }
    bool isWritable(int) override { return false; }
    bool hasError() override { return false; }
    void shutdown() override {}
    size_t getNumWaiters() override { return 0; }
    void addThrottler(IPipeThrottler*) override {}
    void addOutgoingThrottler(IPipeThrottler*) override {}
    void addIncomingThrottler(IPipeThrottler*) override {}
    _i64 getTransferedBytes() override { return 0; }
    void resetTransferedBytes() override {}
    void setUsageString(const std::string&) override {}
    bool setCompressionSettings(const SCompressionSettings&) override { return false; }
    bool setOption(SocketOption) override { return false; }

    std::vector<size_t> capacities;
    std::vector<int> timeouts;
    size_t readinessChecks = 0;

private:
    std::vector<std::string> chunks;
    int firstReadDelay;
};

// The fixtures fit into a single compressed output buffer.
std::string encode(ZSTD_CCtx* ctx, const std::string& data, ZSTD_EndDirective mode)
{
    char bytes[256];
    ZSTD_inBuffer in = {data.data(), data.size(), 0};
    ZSTD_outBuffer out = {bytes, sizeof(bytes), 0};
    const size_t rc = ZSTD_compressStream2(ctx, &out, &in, mode);
    require(rc == 0 && in.pos == in.size, "could not generate fixture");
    return std::string(bytes, out.pos);
}

template<typename Test>
void run(bool& ok, const char* label, Test test)
{
    try {
        test();
        std::printf("PASS  %s\n", label);
    } catch (const std::exception& e) {
        ok = false;
        std::printf("FAIL  %s (%s)\n", label, e.what());
    }
}

void rawBoundary(ScriptedPipe& pipe, size_t reads)
{
    CompressedPipeZstd receiver(&pipe, 1);
    char dst[128];
    size_t n = receiver.Read(dst, sizeof(dst), 5000);
    require(std::string(dst, n) == first, "wrong initial payload");
    n = receiver.Read(dst, sizeof(dst), 5000);
    require(std::string(dst, n) == second && !receiver.hasError(), "wrong second payload");
    require(pipe.timeouts.size() == reads, "wrong refill count");
}

void stringRead(const std::string& wire, const std::string& expected, bool startWithRawByte = false)
{
    ScriptedPipe pipe({wire});
    CompressedPipeZstd receiver(&pipe, 1);
    std::string prefix;
    if (startWithRawByte) {
        char byte;
        require(receiver.Read(&byte, 1, 0) == 1, "missing raw prefix");
        prefix += byte;
    }
    std::string dst(128, '?');
    const size_t n = receiver.Read(&dst, -1);
    require(n == expected.size() - prefix.size() && prefix + dst == expected,
        "wrong string length or bytes");
    require(!receiver.hasError() && pipe.timeouts.size() == 1, "unexpected pipe state");
    require(receiver.getUncompressedReceivedBytes() == static_cast<int64>(expected.size()),
        "wrong received-byte counter");
}
}

extern "C" __declspec(dllexport) void LoadActions(IServer* host)
{
    Server = host;
    try {
        std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> ctx(ZSTD_createCCtx(), ZSTD_freeCCtx);
        require(ctx != nullptr, "could not allocate compressor");
        const std::string open = encode(ctx.get(), first, ZSTD_e_flush);
        const std::string end = encode(ctx.get(), "", ZSTD_e_end);
        const std::string frame = encode(ctx.get(), second, ZSTD_e_end);
        const std::string empty = encode(ctx.get(), "", ZSTD_e_end);
        const std::string large(90000, 'z');
        const std::string largeOpen = encode(ctx.get(), large, ZSTD_e_flush);
        const std::string largeEnd = encode(ctx.get(), "", ZSTD_e_end);
        bool ok = true;
        run(ok, "single-frame control", [&] { stringRead(frame, second); });
        run(ok, "pre-sized string returns a 60 KiB frame in one read", [&] {
            const std::string payload(60 * 1024, 'p');
            const std::string wire = encode(ctx.get(), payload, ZSTD_e_end);
            for (bool splitHeader : {false, true}) {
                ScriptedPipe pipe = splitHeader
                    ? ScriptedPipe({wire.substr(0, 2), wire.substr(2)}) : ScriptedPipe({wire});
                CompressedPipeZstd receiver(&pipe, 1);
                std::string dst(64 * 1024, '?');
                const size_t n = receiver.Read(&dst, -1);
                require(n == payload.size() && dst == payload, "pre-sized read split or lost payload");
            }
        });
        run(ok, "raw, fully buffered", [&] {
            ScriptedPipe pipe({open, end + frame});
            rawBoundary(pipe, 2);
        });
        run(ok, "raw, split header", [&] {
            ScriptedPipe pipe({open, end + frame.substr(0, 2), frame.substr(2)});
            rawBoundary(pipe, 3);
        });
        run(ok, "string, two frames", [&] { stringRead(open + end + frame, first + second); });
        run(ok, "raw byte then string", [&] { stringRead(open + end + frame, first + second, true); });
        run(ok, "empty frames and terminator", [&] {
            stringRead(empty + open + end + empty + frame + empty, first + second);
        });
        run(ok, "pending output and string batching", [&] {
            ScriptedPipe pipe({largeOpen, largeEnd + frame});
            CompressedPipeZstd receiver(&pipe, 1);
            char byte;
            require(receiver.Read(&byte, 1, 0) == 1 && byte == large[0], "wrong raw byte");
            require(receiver.isReadable() && pipe.readinessChecks == 0, "pending output not ready");
            std::string dst;
            std::string combined(1, byte);
            for (int i = 0; i < 3; ++i) {
                const size_t n = receiver.Read(&dst, -1);
                require(n == (i < 2 ? 40960 : 8079) && dst.size() == n, "wrong batch size");
                require(pipe.timeouts.size() == 1, "backend read before draining output");
                combined += dst;
            }
            require(combined == large, "wrong pending output");
            require(receiver.Read(&dst, -1) == second.size() && dst == second, "wrong next frame");
        });
        run(ok, "zero-length raw and one nonblocking refill", [&] {
            ScriptedPipe pipe({frame.substr(0, 1), frame.substr(1, 1), frame.substr(2)});
            CompressedPipeZstd receiver(&pipe, 1);
            char dst[128];
            require(receiver.Read(nullptr, 0, -1) == 0 && pipe.timeouts.empty(), "zero read touched backend");
            require(receiver.Read(dst, sizeof(dst), 0) == 0 && pipe.timeouts.size() == 1,
                "raw read exceeded nonblocking refill budget");
            std::string str(128, '?');
            require(receiver.Read(&str, 0) == 0 && str.empty() && pipe.timeouts.size() == 2,
                "string read exceeded nonblocking refill budget");
            require(receiver.Read(&str, 0) == second.size() && str == second, "fragmented frame lost");
            require(pipe.timeouts == std::vector<int>({0, 0, 0}), "wrong nonblocking timeout");
        });
        run(ok, "blocking refill reuses exhausted storage", [&] {
            const std::string skip = std::string("\x50\x2a\x4d\x18\xe0\x03\0\0", 8) + std::string(992, '\0');
            ScriptedPipe pipe({skip, frame, ""});
            CompressedPipeZstd receiver(&pipe, 1);
            std::string dst;
            require(receiver.Read(&dst, -1) == second.size() && dst == second, "wrong payload after skippable frame");
            require(receiver.Read(&dst, -1) == 0 && dst.empty(), "backend EOF retried or left stale bytes");
            require(pipe.capacities == std::vector<size_t>({1000, 1000, 1000}), "exhausted storage not reused");
            require(pipe.timeouts == std::vector<int>({-1, -1, -1}), "wrong blocking timeout");
        });
        run(ok, "no-progress drain clears readiness", [&] {
            ScriptedPipe pipe({open, ""});
            CompressedPipeZstd receiver(&pipe, 1);
            std::string dst(first.size(), '?');
            require(receiver.Read(&dst[0], dst.size(), 0) == first.size() && dst == first, "wrong flushed payload");
            require(receiver.isReadable() && pipe.readinessChecks == 0, "drain attempt skipped");
            require(receiver.Read(&dst, 0) == 0 && dst.empty(), "drain returned unexpected data");
            require(!receiver.isReadable() && pipe.readinessChecks == 1, "readiness did not reach backend");
        });
        run(ok, "malformed input stops decode and refill", [&] {
            ScriptedPipe pipe({frame + std::string(16, '?')});
            CompressedPipeZstd receiver(&pipe, 1);
            std::string dst;
            require(receiver.Read(&dst, -1) == second.size() && dst == second, "valid prefix lost");
            require(receiver.hasError(), "decoder error not recorded");
            char byte;
            require(receiver.Read(&byte, 1, -1) == 0, "raw read after decoder error");
            require(receiver.Read(&dst, -1) == 0 && dst.empty(), "string read after decoder error");
        });
        run(ok, "one finite timeout budget across retries", [&] {
            ScriptedPipe pipe({frame.substr(0, 1), frame.substr(1, 1), frame.substr(2)}, 25);
            CompressedPipeZstd receiver(&pipe, 1);
            std::string dst;
            require(receiver.Read(&dst, 5000) == second.size() && dst == second, "finite read lost fragmented frame");
            require(pipe.timeouts.size() == 3, "wrong finite refill count");
            require(pipe.timeouts[1] <= pipe.timeouts[0] - 25, "elapsed time was not spent");
            int previous = 5000;
            for (int timeout : pipe.timeouts) {
                require(timeout > 0 && timeout <= previous, "finite timeout increased or expired");
                previous = timeout;
            }
        });
        run(ok, "expired timeout stops before another refill", [&] {
            for (bool stringRead : {false, true}) {
                ScriptedPipe pipe({frame.substr(0, 1)}, -1);
                CompressedPipeZstd receiver(&pipe, 1);
                char bytes[128];
                std::string dst(128, '?');
                if (stringRead)
                    require(receiver.Read(&dst, 250) == 0 && dst.empty(), "expired string read returned data");
                else
                    require(receiver.Read(bytes, sizeof(bytes), 250) == 0, "expired raw read returned data");
                require(pipe.timeouts.size() == 1, "wrong finite refill count");
            }
        });
        std::exit(ok ? 0 : 1);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "fixture error: %s\n", e.what());
        std::exit(2);
    }
}

extern "C" __declspec(dllexport) void UnloadActions() {}
