// Local test plugin. The host supplies the same memory pipe and locks as the server.
#include "../Interface/Server.h"
#include "../urbackupcommon/CompressedPipeZstd.h"
#include <cstdio>
#include <cstdlib>
#include <stdexcept>

IServer* Server = NULL;
class ICryptoFactory;
ICryptoFactory* crypto_fak = NULL; // Required by InternetServicePipe2, unused by this test.

namespace {
const std::string first = "first payload";
const std::string second("second\0payload", 14);

// Each fixture is tiny enough to flush or finish in one call.
std::string encode(ZSTD_CCtx* ctx, const std::string& data, ZSTD_EndDirective mode)
{
    char bytes[256];
    ZSTD_inBuffer in = {data.data(), data.size(), 0};
    ZSTD_outBuffer out = {bytes, sizeof(bytes), 0};
    const size_t rc = ZSTD_compressStream2(ctx, &out, &in, mode);
    if (rc != 0 || in.pos != in.size)
        throw std::runtime_error("could not generate fixture");
    return std::string(bytes, out.pos);
}

bool check(const char* label, bool ok, size_t count, IPipe* pipe)
{
    std::printf("%s  %s (returned %zu bytes, %zu queued chunks)\n",
        ok ? "PASS" : "FAIL", label, count, pipe->getNumElements());
    return ok;
}

bool rawBoundary(const std::string& open, const std::string& end,
                 const std::string& frame, size_t prefix)
{
    std::unique_ptr<IPipe> pipe(Server->createMemoryPipe());
    CompressedPipeZstd receiver(pipe.get(), 1);
    pipe->Write(open);
    pipe->Write(end + frame.substr(0, prefix));
    if (prefix < frame.size())
        pipe->Write(frame.substr(prefix));
    pipe->Write("sentinel");

    char dst[128];
    size_t n = receiver.Read(dst, sizeof(dst), 100);
    if (std::string(dst, n) != first)
        return check("initial flushed payload", false, n, pipe.get());
    n = receiver.Read(dst, sizeof(dst), 100);
    return check(prefix == frame.size() ? "raw, fully buffered" : "raw, split header",
        std::string(dst, n) == second && !receiver.hasError() && pipe->getNumElements() == 1,
        n, pipe.get());
}

bool stringRead(const std::string& wire, const std::string& expected, const char* label,
                bool startWithRawByte = false)
{
    std::unique_ptr<IPipe> pipe(Server->createMemoryPipe());
    CompressedPipeZstd receiver(pipe.get(), 1);
    pipe->Write(wire);
    std::string prefix;
    if (startWithRawByte) {
        char byte;
        if (receiver.Read(&byte, 1, 100) != 1)
            return check(label, false, 0, pipe.get());
        prefix += byte;
    }
    std::string dst(128, '?');
    const size_t n = receiver.Read(&dst, 100);
    return check(label, n == dst.size() && prefix + dst == expected && !receiver.hasError(),
        n, pipe.get());
}
}

extern "C" __declspec(dllexport) void LoadActions(IServer* host)
{
    Server = host;
    try {
        std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> ctx(ZSTD_createCCtx(), ZSTD_freeCCtx);
        if (!ctx)
            throw std::runtime_error("could not allocate compressor");
        const std::string open = encode(ctx.get(), first, ZSTD_e_flush);
        const std::string end = encode(ctx.get(), "", ZSTD_e_end);
        const std::string frame = encode(ctx.get(), second, ZSTD_e_end);
        bool ok = stringRead(frame, second, "single-frame control");
        ok = rawBoundary(open, end, frame, frame.size()) && ok;
        ok = rawBoundary(open, end, frame, 2) && ok;
        ok = stringRead(open + end + frame, first + second, "string, two frames") && ok;
        ok = stringRead(open + end + frame, first + second, "raw byte then string", true) && ok;
        std::exit(ok ? 0 : 1);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "fixture error: %s\n", e.what());
        std::exit(2);
    }
}

extern "C" __declspec(dllexport) void UnloadActions() {}
