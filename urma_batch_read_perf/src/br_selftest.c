// SPDX-License-Identifier: MIT
/*
 * br_selftest.c - unit tests of the helper code (no urma device needed):
 *   PRNG uniformity, value generator (randomness / uniqueness / no patterns),
 *   nearest-rank percentiles, latency buffer compaction, parsers.
 * Run: make selftest
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <inttypes.h>
#include <math.h>

#include "br_util.h"

static int g_failures;

#define CHECK(cond, ...)                                     \
    do {                                                     \
        if (!(cond)) {                                       \
            (void)fprintf(stderr, "FAIL %s:%d: ", __FILE__, __LINE__); \
            (void)fprintf(stderr, __VA_ARGS__);              \
            (void)fprintf(stderr, "\n");                     \
            g_failures++;                                    \
        }                                                    \
    } while (0)

static void test_rng(void)
{
    enum { BUCKETS = 64, N = 1000000 };
    static uint64_t hist[BUCKETS];
    br_rng_t r;
    uint64_t max = 0;
    uint64_t min = UINT64_MAX;
    int i;

    br_rng_seed(&r, 0x123456789abcdef0ull);
    for (i = 0; i < N; i++) {
        uint64_t v = br_rng_below(&r, BUCKETS);
        CHECK(v < BUCKETS, "br_rng_below returned %" PRIu64 " for n=%d", v, BUCKETS);
        hist[v]++;
    }
    for (i = 0; i < BUCKETS; i++) {
        if (hist[i] > max) {
            max = hist[i];
        }
        if (hist[i] < min) {
            min = hist[i];
        }
    }
    CHECK(max * 100 <= min * 115, "uniformity: min=%" PRIu64 " max=%" PRIu64, min, max);
    /* full 64-bit range must be used */
    {
        uint64_t or = 0;
        for (i = 0; i < 10000; i++) {
            or |= br_rng_next(&r);
        }
        CHECK(or == UINT64_MAX, "br_rng_next does not cover all 64 bits (or=0x%" PRIx64 ")", or);
    }
    /* deterministic seeding */
    {
        br_rng_t a;
        br_rng_t b;
        br_rng_seed(&a, 42);
        br_rng_seed(&b, 42);
        CHECK(br_rng_next(&a) == br_rng_next(&b), "same seed must give the same sequence");
    }
    (void)printf("rng: ok (bucket min/max = %" PRIu64 "/%" PRIu64 ")\n", min, max);
}

static void test_values(void)
{
    enum { NV = 2000, VS = 2048 };
    uint8_t *buf = (uint8_t *)malloc(VS);
    uint8_t *first = (uint8_t *)calloc(NV, VS);
    uint64_t bits = 0;
    uint64_t asc8 = 0;
    uint64_t longest_run = 0;
    uint32_t collisions = 0;
    uint64_t seed = 0xdeadbeefcafebabeull;
    uint32_t v;
    uint32_t i;

    for (v = 0; v < NV; v++) {
        uint64_t run = 1;
        uint8_t *val = first + (size_t)v * VS;
        br_value_fill(val, VS, seed, v);
        CHECK(br_value_check(val, VS, seed, v, buf) == 0, "value_check failed for vidx %u", v);
        for (i = 0; i < VS; i++) {
            uint8_t b = val[i];
            bits += (uint8_t)__builtin_popcount(b);
            if (i > 0) {
                run = (b == val[i - 1]) ? run + 1 : 1;
                if (run > longest_run) {
                    longest_run = run;
                }
            }
            /* 8 consecutive bytes each equal to the previous + 1: an obvious "counter" pattern */
            if (i >= 7) {
                bool ramp = true;
                int k;
                for (k = 1; k <= 7; k++) {
                    if (val[i - k] != (uint8_t)(b - k)) {
                        ramp = false;
                        break;
                    }
                }
                if (ramp) {
                    asc8++;
                }
            }
        }
        /* a corrupted copy must be rejected, the intact one must pass again */
        (void)memcpy(buf, val, VS);
        buf[VS / 2] ^= 0x5a;
        CHECK(br_value_check(buf, VS, seed, v, (void *)(first + (size_t)((v + 1) % NV) * VS)) != 0,
              "corrupted value %u accepted", v);
        br_value_fill(first + (size_t)((v + 1) % NV) * VS, VS, seed, (v + 1) % NV);
        CHECK(br_value_check(val, VS, seed, v, buf) == 0, "value_check failed on second pass for vidx %u", v);
    }
    /* collisions: compare the first 64 bytes of every pair */
    for (v = 0; v < NV; v++) {
        uint32_t w;
        for (w = v + 1; w < NV; w++) {
            if (memcmp(first + (size_t)v * VS, first + (size_t)w * VS, 64) == 0) {
                collisions++;
            }
        }
    }
    CHECK(collisions == 0, "%u value(s) share their first 64 bytes", collisions);
    {
        double frac = (double)bits / ((double)NV * VS * 8.0); /* set-bit ratio over all bits */
        CHECK(fabs(frac - 0.5) < 0.01, "bit density %.4f (expected 0.5 +- 0.01)", frac);
    }
    CHECK(longest_run <= 6, "longest run of equal bytes = %" PRIu64 " (random 2KB: P(>=7) per value ~ 0.8%%)",
          longest_run);
    CHECK(asc8 <= NV / 100, "8-byte +1 ramps found %" PRIu64 " in %u values", asc8, NV);
    (void)printf("values: ok (bit density %.4f, collisions %u, longest equal-byte run %" PRIu64 ", 8-byte ramps %" PRIu64
                 ")\n",
                 (double)bits / ((double)NV * VS), collisions, longest_run, asc8);
    free(buf);
    free(first);
}

static void test_percentile(void)
{
    uint64_t v[100];
    uint64_t w[7] = { 7, 1, 5, 3, 4, 2, 6 };
    uint64_t one = 9;
    int i;

    for (i = 0; i < 100; i++) {
        v[i] = (uint64_t)(100 - i); /* reverse order on purpose */
    }
    CHECK(br_percentile_ns(v, 100, 50) == 50, "p50 of 1..100");
    CHECK(br_percentile_ns(v, 100, 95) == 95, "p95 of 1..100");
    CHECK(br_percentile_ns(v, 100, 99) == 99, "p99 of 1..100");
    CHECK(br_percentile_ns(v, 100, 100) == 100, "p100 of 1..100");
    CHECK(br_percentile_ns(v, 100, 0) == 1, "p0 of 1..100");
    CHECK(br_percentile_ns(w, 7, 50) == 4, "p50 of 1..7 (nearest rank: ceil(3.5)=4)");
    CHECK(br_percentile_ns(w, 7, 95) == 7, "p95 of 1..7");
    CHECK(br_percentile_ns(&one, 1, 99) == 9, "single element");
    (void)printf("percentile: ok\n");
}

static void test_latbuf(void)
{
    br_latbuf_t b;
    br_lat_stat_t st;
    uint64_t i;

    /* exact: no compaction */
    CHECK(br_latbuf_init(&b, 100) == 0, "latbuf_init");
    for (i = 1; i <= 100; i++) {
        br_latbuf_add(&b, i * 1000);
    }
    CHECK(b.compactions == 0 && b.count == 100 && b.total == 100, "no compaction expected");
    CHECK(br_latbuf_summary(&b, 1, &st) == 0, "summary");
    CHECK(st.avg_ns == 50500.0, "avg %.1f", st.avg_ns);
    CHECK(st.p50_ns == 50000.0 && st.p95_ns == 95000.0 && st.p99_ns == 99000.0, "p50/p95/p99 %.0f %.0f %.0f", st.p50_ns,
          st.p95_ns, st.p99_ns);
    CHECK(st.min_ns == 1000 && st.max_ns == 100000, "min/max");
    br_latbuf_free(&b);

    /* compaction: 1e6 samples into a cap of 1000 */
    CHECK(br_latbuf_init(&b, 1000) == 0, "latbuf_init");
    for (i = 0; i < 1000000; i++) {
        br_latbuf_add(&b, i + 1); /* uniform 1..1e6 */
    }
    CHECK(b.compactions >= 1 && b.count <= 1000, "compaction count=%u count=%u", b.compactions, b.count);
    CHECK(b.total == 1000000, "total %" PRIu64, b.total);
    CHECK(br_latbuf_summary(&b, 1, &st) == 0, "summary");
    CHECK(fabs(st.avg_ns - 500000.5) < 1.0, "exact avg after compaction %.1f", st.avg_ns);
    CHECK(fabs(st.p95_ns - 950000.0) / 950000.0 < 0.03, "p95 after compaction %.0f", st.p95_ns);
    CHECK(fabs(st.p99_ns - 990000.0) / 990000.0 < 0.03, "p99 after compaction %.0f", st.p99_ns);
    CHECK(st.min_ns == 1 && st.max_ns == 1000000, "min/max after compaction");
    br_latbuf_free(&b);

    /* merged summary over several buffers */
    {
        br_latbuf_t bs[3];
        int k;
        for (k = 0; k < 3; k++) {
            CHECK(br_latbuf_init(&bs[k], 10) == 0, "latbuf_init");
            br_latbuf_add(&bs[k], (uint64_t)(k + 1) * 10);
        }
        CHECK(br_latbuf_summary(bs, 3, &st) == 0 && st.n == 3 && st.avg_ns == 20.0 && st.p50_ns == 20.0 &&
                  st.p95_ns == 30.0 && st.min_ns == 10 && st.max_ns == 30,
              "merged summary n=%" PRIu64 " avg=%.1f p50=%.0f", st.n, st.avg_ns, st.p50_ns);
        for (k = 0; k < 3; k++) {
            br_latbuf_free(&bs[k]);
        }
    }
    (void)printf("latency buffer: ok\n");
}

static void test_parsers(void)
{
    int cpus[16];
    uint64_t sz;

    CHECK(br_parse_cpulist("0-3,8,32-35", cpus, 16) == 9 && cpus[0] == 0 && cpus[3] == 3 && cpus[4] == 8 && cpus[5] == 32 &&
              cpus[8] == 35,
          "cpulist");
    CHECK(br_parse_cpulist("0-3", cpus, 2) <= 0, "cpulist overflow must fail");
    CHECK(br_parse_size("2048", &sz) == 0 && sz == 2048, "size 2048");
    CHECK(br_parse_size("2M", &sz) == 0 && sz == 2 * BR_MB, "size 2M");
    CHECK(br_parse_size("1G", &sz) == 0 && sz == BR_GB, "size 1G");
    CHECK(br_parse_huge_mode("thp") == BR_HUGE_THP && br_parse_huge_mode("1g") == BR_HUGE_1G &&
              br_parse_huge_mode("none") == BR_HUGE_NONE,
          "huge mode");
    (void)printf("parsers: ok\n");
}

int main(void)
{
    g_br_log_level = BR_LOG_ERR;
    test_rng();
    test_values();
    test_percentile();
    test_latbuf();
    test_parsers();
    if (g_failures != 0) {
        (void)fprintf(stderr, "SELFTEST FAILED: %d check(s)\n", g_failures);
        return 1;
    }
    (void)printf("selftest: all passed\n");
    return 0;
}
