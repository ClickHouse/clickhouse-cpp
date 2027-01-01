#include "bignum.h"

#include "clickhouse/base/bignum_string.h"
#include "clickhouse/exceptions.h"

#include <array>

using clickhouse::internal::bignum::string::limb_arr_to_str;
using clickhouse::internal::bignum::string::limb_arr_str_len;
using clickhouse::internal::bignum::string::str_to_limb_arr;
using clickhouse::internal::bignum::string::SignMode;
using clickhouse::internal::bignum::string::StatusCode;
using clickhouse::ValidationError;

namespace {

template <size_t W>
std::string Int64LimbsToStr(const std::array<uint64_t, W>& limbs, SignMode mode) {
    std::array<uint32_t, W * 2> limbs_32;
    for (size_t i = 0; i < W; ++i) {
        limbs_32[2 * i] = static_cast<uint32_t>(limbs[i]);
        limbs_32[2 * i + 1] = static_cast<uint32_t>(limbs[i] >> 32);
    }
    constexpr size_t buffer_size = limb_arr_str_len(limbs_32.size());
    static_assert(buffer_size > 0);
    std::array<char, buffer_size> buffer{0};
    char * str = limb_arr_to_str(limbs_32.data(), limbs_32.size(), mode, buffer.data(), buffer.size());
    return str;
}

template <size_t W>
std::array<uint64_t, W> StringToInt64Limbs(std::string_view str, SignMode mode) {
    std::array<uint32_t, W * 2> limbs{0};
    auto res = str_to_limb_arr(str.data(), str.size(), mode, limbs.data(), limbs.size());
    switch (res) {
        case StatusCode::OK:
            break;
        case StatusCode::TOO_LARGE:
            throw ValidationError("string \"" + std::string(str) + "\" is too big for "
                                  + std::to_string(W * 64) + "-bit integer");
        case StatusCode::BAD_ARGUMENT:
        case StatusCode::BAD_STRING:
            throw ValidationError("cannot convert string \"" + std::string(str) + "\" to "
                                  + std::to_string(W * 64) + "-bit integer");
    }
    std::array<uint64_t, W> result;
    for (size_t i = 0; i < W; ++i) {
        result[i] = limbs[2 * i] | (uint64_t{limbs[2 * i + 1]} << 32);
    }
    return result;
}

} // anonymous namespace

namespace clickhouse {

std::string Bignum::Int128ToString(const Int128 x)
{
    std::array<uint64_t, 2> limbs{Bignum::Int128Low64(x), (uint64_t)(Bignum::Int128High64(x))};
    return Int64LimbsToStr(limbs, SignMode::SIGNED);
}

std::string Bignum::UInt128ToString(const UInt128 x)
{
    std::array<uint64_t, 2> limbs{Bignum::UInt128Low64(x), Bignum::UInt128High64(x)};
    return Int64LimbsToStr(limbs, SignMode::UNSIGNED);
}

Int128 Bignum::StringToInt128(std::string_view str) {
    auto ret = StringToInt64Limbs<2>(str, SignMode::SIGNED);
    return MakeInt128((int64_t)ret[1], ret[0]);
}

UInt128 Bignum::StringToUInt128(std::string_view str) {
    auto ret = StringToInt64Limbs<2>(str, SignMode::UNSIGNED);
    return MakeUInt128(ret[1], ret[0]);
}

Int256 Bignum::StringToInt256(std::string_view str) {
    return Int256(StringToInt64Limbs<4>(str, SignMode::SIGNED));
}

UInt256 Bignum::StringToUInt256(std::string_view str) {
    return UInt256(StringToInt64Limbs<4>(str, SignMode::UNSIGNED));
}

std::string Bignum::Int256ToString(const Int256& value) {
    return Int64LimbsToStr(value.limbs, SignMode::SIGNED);
}

std::string Bignum::UInt256ToString(const UInt256& value) {
    return Int64LimbsToStr(value.limbs, SignMode::UNSIGNED);
}

std::ostream& operator<<(std::ostream& os, const Int256& value) {
    return os << Bignum::Int256ToString(value);
}

std::ostream& operator<<(std::ostream& os, const UInt256& value) {
    return os << Bignum::UInt256ToString(value);
}

} // namespace clickhouse

#if !CH_USE_ABSEIL_FOR_BIGNUM

namespace clickhouse {

std::ostream& operator<<(std::ostream& os, Int128 v)
{
    os << Bignum::Int128ToString(v);
    return os;
}

std::ostream& operator<<(std::ostream& os, UInt128 v)
{
    os << Bignum::UInt128ToString(v);
    return os;
}

}

#endif
