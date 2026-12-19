// C++ Catch2 tests for E2 compact integer widths, sign extension, and Float zero.

#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "e2/E2Reader.h"

using namespace Alteryx::OpenYXDB::e2;

namespace {

std::vector<uint8_t> SnappyLiteral(const std::vector<uint8_t>& data) {
    std::vector<uint8_t> out;
    size_t rem = data.size();
    while (rem >= 0x80) {
        out.push_back(static_cast<uint8_t>((rem & 0x7F) | 0x80));
        rem >>= 7;
    }
    out.push_back(static_cast<uint8_t>(rem));

    REQUIRE(!data.empty());
    size_t n_minus_1 = data.size() - 1;
    if (data.size() <= 60) {
        out.push_back(static_cast<uint8_t>(n_minus_1 << 2));
    } else {
        REQUIRE(n_minus_1 <= 0xFFFF);
        if (n_minus_1 <= 0xFF) {
            out.push_back(static_cast<uint8_t>(60 << 2));
            out.push_back(static_cast<uint8_t>(n_minus_1));
        } else {
            out.push_back(static_cast<uint8_t>(61 << 2));
            out.push_back(static_cast<uint8_t>(n_minus_1 & 0xFF));
            out.push_back(static_cast<uint8_t>((n_minus_1 >> 8) & 0xFF));
        }
    }
    out.insert(out.end(), data.begin(), data.end());
    return out;
}

void AppendU32LE(std::vector<uint8_t>& buf, uint32_t v) {
    buf.push_back(static_cast<uint8_t>(v & 0xFF));
    buf.push_back(static_cast<uint8_t>((v >> 8) & 0xFF));
    buf.push_back(static_cast<uint8_t>((v >> 16) & 0xFF));
    buf.push_back(static_cast<uint8_t>((v >> 24) & 0xFF));
}

void AppendU64LE(std::vector<uint8_t>& buf, uint64_t v) {
    for (int i = 0; i < 8; ++i) {
        buf.push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xFF));
    }
}

struct TempE2File {
    std::filesystem::path path;

    TempE2File(const std::string& name,
               const std::vector<std::pair<std::string, std::string>>& fields,
               const std::vector<uint8_t>& record) {
        static std::atomic<uint64_t> counter{0};
        path = std::filesystem::temp_directory_path() /
               ("openyxdb_test_" + name + "_" +
                std::to_string(counter.fetch_add(1, std::memory_order_relaxed)) + ".yxdb");
        std::string xml = "<MetaInfo><RecordInfo>";
        for (const auto& [fname, ftype] : fields) {
            xml += "<Field name=\"" + fname + "\" type=\"" + ftype + "\" size=\"64\"/>";
        }
        xml += "</RecordInfo></MetaInfo>";

        std::vector<uint8_t> header(100, 0);
        std::memcpy(header.data(), kE2MagicString, E2_MAGIC_PREFIX_LEN);
        std::vector<uint8_t> file_id_le;
        AppendU32LE(file_id_le, 0x00440208u);
        std::memcpy(header.data() + 64, file_id_le.data(), 4);
        std::vector<uint8_t> meta_sz_le;
        AppendU32LE(meta_sz_le, static_cast<uint32_t>(xml.size()));
        std::memcpy(header.data() + 96, meta_sz_le.data(), 4);

        std::vector<uint8_t> block;
        AppendU32LE(block, 0);
        AppendU32LE(block, 1);
        AppendU32LE(block, static_cast<uint32_t>(record.size()));
        block.insert(block.end(), record.begin(), record.end());

        std::vector<uint8_t> compressed;
        compressed.push_back(0x0A);
        auto lit = SnappyLiteral(block);
        compressed.insert(compressed.end(), lit.begin(), lit.end());

        std::vector<uint8_t> file_bytes;
        file_bytes.insert(file_bytes.end(), header.begin(), header.end());
        file_bytes.insert(file_bytes.end(), xml.begin(), xml.end());
        file_bytes.push_back(0x02);
        AppendU32LE(file_bytes, static_cast<uint32_t>(compressed.size()));
        file_bytes.insert(file_bytes.end(), compressed.begin(), compressed.end());
        file_bytes.push_back(0x00);
        const char trailer[4] = {'Y', 'X', 'E', '2'};
        file_bytes.insert(file_bytes.end(), trailer, trailer + 4);

        std::ofstream out(path, std::ios::binary);
        out.write(reinterpret_cast<const char*>(file_bytes.data()),
                  static_cast<std::streamsize>(file_bytes.size()));
        REQUIRE(out.good());
    }

    ~TempE2File() {
        std::error_code ec;
        std::filesystem::remove(path, ec);
    }
};

}  // namespace

TEST_CASE("E2Reader decodes mixed Int32 widths in one record", "[e2][reader]") {
    TempE2File file("mixed_int32",
                    {{"annual", "Int32"}, {"weekly", "Int32"}},
                    {0x09, 0xC0, 0xCD, 0x17, 0x00, 0x08, 0x30, 0x75});

    E2Reader reader(file.path.string());
    std::vector<std::vector<E2Cell>> cols;
    reader.ReadAllColumns(cols);
    REQUIRE(cols.size() == 2);
    REQUIRE(cols[0].size() == 1);
    REQUIRE(cols[0][0].kind == E2Cell::Kind::Int64);
    REQUIRE(cols[0][0].integer == 1560000);
    REQUIRE(cols[1][0].kind == E2Cell::Kind::Int64);
    REQUIRE(cols[1][0].integer == 30000);
}

TEST_CASE("E2Reader sign-extends 2-, 4-, and 8-byte integers and keeps 1-byte unsigned", "[e2][reader]") {
    int64_t neg8 = -10000000000LL;
    uint64_t neg8_bits = 0;
    std::memcpy(&neg8_bits, &neg8, sizeof(neg8_bits));
    int32_t min32 = std::numeric_limits<int32_t>::min();
    uint32_t min32_bits = 0;
    std::memcpy(&min32_bits, &min32, sizeof(min32_bits));
    int64_t min64 = std::numeric_limits<int64_t>::min();
    uint64_t min64_bits = 0;
    std::memcpy(&min64_bits, &min64, sizeof(min64_bits));
    std::vector<uint8_t> rec = {
        0x07, 0xC8,                                     // Byte: 200 (unsigned)
        0x07, 0xFF,                                     // Int16: 255 (unsigned 1-byte)
        0x08, 0xCA, 0xFF,                               // Int16: -54 (signed 2-byte)
        0x08, 0xCA, 0xFF,                               // Int32: -54 (sign-extended)
        0x08, 0x00, 0x80,                               // Int64: -32768 (sign-extended)
        0x09, 0x1C, 0xDC, 0x00, 0x00,                   // Int64: 56348 (4-byte signed)
        0x09, 0xB0, 0x3C, 0xFF, 0xFF,                   // Int32: -50000 (4-byte signed)
        0x0A,
    };
    AppendU64LE(rec, neg8_bits);
    rec.push_back(0x09);
    AppendU32LE(rec, min32_bits);
    rec.push_back(0x0A);
    AppendU64LE(rec, min64_bits);
    TempE2File file("signed_widths",
                    {{"b", "Byte"},
                     {"u16", "Int16"},
                     {"n16", "Int16"},
                     {"n32_2", "Int32"},
                     {"n64_2", "Int64"},
                     {"p64_4", "Int64"},
                     {"n32_4", "Int32"},
                     {"n64_8", "Int64"},
                     {"min32", "Int32"},
                     {"min64", "Int64"}},
                    rec);

    E2Reader reader(file.path.string());
    std::vector<std::vector<E2Cell>> cols;
    reader.ReadAllColumns(cols);
    REQUIRE(cols.size() == 10);
    REQUIRE(cols[0][0].integer == 200);
    REQUIRE(cols[1][0].integer == 255);
    REQUIRE(cols[2][0].integer == -54);
    REQUIRE(cols[3][0].integer == -54);
    REQUIRE(cols[4][0].integer == -32768);
    REQUIRE(cols[5][0].integer == 56348);
    REQUIRE(cols[6][0].integer == -50000);
    REQUIRE(cols[7][0].integer == -10000000000LL);
    REQUIRE(cols[8][0].integer == min32);
    REQUIRE(cols[9][0].integer == min64);
}

TEST_CASE("E2Reader rejects integer prefixes wider than field type and truncated payloads", "[e2][reader]") {
    TempE2File byte_too_wide("byte_wide", {{"v", "Byte"}}, {0x08, 0x01, 0x00});
    E2Reader r1(byte_too_wide.path.string());
    std::vector<std::vector<E2Cell>> cols;
    REQUIRE_THROWS_AS(r1.ReadAllColumns(cols), E2FormatError);

    TempE2File i16_too_wide("i16_wide", {{"v", "Int16"}}, {0x09, 0x01, 0x00, 0x00, 0x00});
    E2Reader r2(i16_too_wide.path.string());
    REQUIRE_THROWS_AS(r2.ReadAllColumns(cols), E2FormatError);

    TempE2File i32_too_wide("i32_wide", {{"v", "Int32"}}, {0x0A, 1, 0, 0, 0, 0, 0, 0, 0});
    E2Reader r3(i32_too_wide.path.string());
    REQUIRE_THROWS_AS(r3.ReadAllColumns(cols), E2FormatError);

    TempE2File i64_bad("i64_bad", {{"v", "Int64"}}, {0x0B, 1, 2, 3, 4});
    E2Reader r4(i64_bad.path.string());
    REQUIRE_THROWS_AS(r4.ReadAllColumns(cols), E2FormatError);

    // Former 3-byte 0x09 and 4-byte 0x0A lengths must now fail as truncated.
    TempE2File trunc_09("trunc_09", {{"v", "Int32"}}, {0x09, 1, 2, 3});
    E2Reader r5(trunc_09.path.string());
    REQUIRE_THROWS_AS(r5.ReadAllColumns(cols), E2FormatError);

    TempE2File trunc_0a("trunc_0a", {{"v", "Int64"}}, {0x0A, 1, 2, 3, 4});
    E2Reader r6(trunc_0a.path.string());
    REQUIRE_THROWS_AS(r6.ReadAllColumns(cols), E2FormatError);
}

TEST_CASE("E2Reader decodes Float zero 0x06, null 0x4B, rejects old Float prefixes, and needs no date flag", "[e2][reader]") {
    float one_half = 1.5f;
    uint32_t fbits = 0;
    std::memcpy(&fbits, &one_half, sizeof(fbits));
    std::vector<uint8_t> rec = {
        0x09, 0x41, 0x9A, 0x01, 0x00,  // Int32: 105025 (ends in 0x00)
        0x0D, 0x7A, 0xA6, 0x00,        // Date: 2016-09-05
        0x06,                          // Float: 0.0
        0x4B,                          // Float: null
        0x0B,
    };
    AppendU32LE(rec, fbits);
    TempE2File file("float_and_date",
                    {{"id", "Int32"}, {"d", "Date"}, {"z", "Float"}, {"n", "Float"}, {"f", "Float"}},
                    rec);

    E2Reader reader(file.path.string());
    std::vector<std::vector<E2Cell>> cols;
    reader.ReadAllColumns(cols);
    REQUIRE(cols.size() == 5);
    REQUIRE(cols[0][0].integer == 105025);
    REQUIRE(cols[1][0].text == "2016-09-05");
    REQUIRE(cols[2][0].real == 0.0);
    REQUIRE(cols[3][0].kind == E2Cell::Kind::Null);
    REQUIRE(cols[4][0].real == 1.5);

    for (uint8_t bad : {uint8_t{0x07}, uint8_t{0x08}, uint8_t{0x09}, uint8_t{0x0A}, uint8_t{0x0C}}) {
        TempE2File bad_float("bad_float_" + std::to_string(bad),
                             {{"f", "Float"}}, {bad, 0, 0, 0, 0});
        E2Reader rf(bad_float.path.string());
        REQUIRE_THROWS_AS(rf.ReadAllColumns(cols), E2FormatError);
    }

    TempE2File trunc_float("trunc_float", {{"f", "Float"}}, {0x0B, 1, 2, 3});
    E2Reader rtf(trunc_float.path.string());
    REQUIRE_THROWS_AS(rtf.ReadAllColumns(cols), E2FormatError);
}
