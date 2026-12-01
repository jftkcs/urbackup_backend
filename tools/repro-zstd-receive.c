/*
 * Standalone model of the blocking char* receive loop at a frame boundary.
 * Linux: cc -Wall -Wextra -o /tmp/repro-zstd-receive tools/repro-zstd-receive.c -lzstd
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <zstd.h>

static void require(int condition, const char *message)
{
    if (!condition) {
        fprintf(stderr, "%s\n", message);
        exit(EXIT_FAILURE);
    }
}

static size_t decode(ZSTD_DCtx *ctx, ZSTD_inBuffer *input, ZSTD_outBuffer *output,
                     const char *label)
{
    size_t before = input->pos;
    output->pos = 0;
    size_t rc = ZSTD_decompressStream(ctx, output, input);
    printf("%s: input %zu -> %zu of %zu, output %zu, rc=%zu (%s)\n",
           label, before, input->pos, input->size, output->pos, rc,
           ZSTD_isError(rc) ? ZSTD_getErrorName(rc) : rc == 0 ? "frame complete" : "needs input");
    return rc;
}

static void run(int reset_position, const char *first, size_t first_size,
                const char *tail, size_t tail_size, const char *second, size_t second_size)
{
    ZSTD_DCtx *ctx = ZSTD_createDCtx();
    require(ctx != NULL, "could not create decompression context");
    char output_bytes[128];
    ZSTD_outBuffer output = {output_bytes, sizeof(output_bytes), 0};
    ZSTD_inBuffer input = {first, first_size, 0};
    size_t rc = decode(ctx, &input, &output, "read 1: first-frame data");
    require(!ZSTD_isError(rc) && rc != 0 && output.pos == 21 && input.pos == input.size,
            "expected first-frame output before its terminator");

    /* The next transport read coalesces the terminator and part of the next magic. */
    char buffered[128];
    const size_t next_prefix = 2;
    require(tail_size + second_size <= sizeof(buffered), "input fixture too large");
    require(second_size > next_prefix, "second frame too short");
    memcpy(buffered, tail, tail_size);
    memcpy(buffered + tail_size, second, next_prefix);
    input.src = buffered;
    input.size = tail_size + next_prefix;
    input.pos = 0;
    rc = decode(ctx, &input, &output, "read 2: terminator + next-frame prefix");
    require(rc == 0 && output.pos == 0 && input.pos == tail_size && input.pos < input.size,
            "expected zero output with partially consumed input at frame completion");

    memcpy(buffered + input.size, second + next_prefix, second_size - next_prefix);
    input.size += second_size - next_prefix;
    if (reset_position)
        input.pos = 0; /* ProcessToBuffer(..., false) after the blocking read retries. */
    rc = decode(ctx, &input, &output, reset_position ? "read 3: reset cursor" : "read 3: preserve cursor");
    if (reset_position) {
        require(ZSTD_isError(rc) && strcmp(ZSTD_getErrorName(rc), "Unknown frame descriptor") == 0,
                "expected the replayed terminator to produce Unknown frame descriptor");
    } else {
        require(rc == 0 && output.pos == 12 && memcmp(output_bytes, "second frame", 12) == 0,
                "expected intact second-frame output");
    }
    ZSTD_freeDCtx(ctx);
}

int main(void)
{
    const char first_text[] = "first frame, streamed";
    const char second_text[] = "second frame";
    char first[128], tail[128], second[128];
    ZSTD_CCtx *ctx = ZSTD_createCCtx();
    require(ctx != NULL, "could not create compression context");
    ZSTD_inBuffer in = {first_text, sizeof(first_text) - 1, 0};
    ZSTD_outBuffer first_out = {first, sizeof(first), 0};
    ZSTD_outBuffer tail_out = {tail, sizeof(tail), 0};
    require(ZSTD_compressStream2(ctx, &first_out, &in, ZSTD_e_flush) == 0,
            "could not flush first-frame data");
    require(ZSTD_compressStream2(ctx, &tail_out, &in, ZSTD_e_end) == 0 && tail_out.pos == 3,
            "expected a three-byte frame terminator");
    ZSTD_freeCCtx(ctx);
    size_t second_size = ZSTD_compress(second, sizeof(second), second_text, sizeof(second_text) - 1, 1);
    require(!ZSTD_isError(second_size), "could not generate second frame");

    printf("ZSTD %s\n", ZSTD_versionString());
    run(1, first, first_out.pos, tail, tail_out.pos, second, second_size);
    run(0, first, first_out.pos, tail, tail_out.pos, second, second_size);
    return EXIT_SUCCESS;
}
