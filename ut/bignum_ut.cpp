#include "bignum_samples.h"
#include <clickhouse/exceptions.h>
#include <clickhouse/types/bignum.h>
#include <gtest/gtest.h>

#include <limits>
#include <vector>

using clickhouse::Bignum;
using clickhouse::Int128;
using clickhouse::UInt128;
using clickhouse::Int256;
using clickhouse::UInt256;
using clickhouse::ValidationError;

// These tests exercise the comparison operators for the wide integer types. Both are provided
// natively by Abseil and by the fallback implementation in bignum.h, so the tests are expected
// to pass in either mode.

// hi * 2^64 + lo
static Int128 I(int64_t hi, uint64_t lo) { return Bignum::MakeInt128(hi, lo); }
static UInt128 U(uint64_t hi, uint64_t lo) { return Bignum::MakeUInt128(hi, lo); }

TEST(BignumCompare, UInt128Equality) {
    EXPECT_TRUE(U(0, 0) == U(0, 0));
    EXPECT_TRUE(U(1, 2) == U(1, 2));
    EXPECT_FALSE(U(1, 2) == U(1, 3));
    EXPECT_FALSE(U(1, 2) == U(2, 2));

    EXPECT_TRUE(U(1, 2) != U(1, 3));
    EXPECT_FALSE(U(1, 2) != U(1, 2));
}

TEST(BignumCompare, UInt128OrderingLowLimb) {
    // Same high limb, ordering decided by the low limb.
    EXPECT_TRUE(U(5, 1) < U(5, 2));
    EXPECT_FALSE(U(5, 2) < U(5, 1));
    EXPECT_FALSE(U(5, 2) < U(5, 2));
}

TEST(BignumCompare, UInt128OrderingHighLimb) {
    // High limb dominates the comparison, even when the low limb would suggest otherwise.
    EXPECT_TRUE(U(1, 0xFFFFFFFFFFFFFFFFULL) < U(2, 0));
    EXPECT_FALSE(U(2, 0) < U(1, 0xFFFFFFFFFFFFFFFFULL));
}

TEST(BignumCompare, UInt128IsUnsigned) {
    // The high limb must be treated as unsigned: a value with the top bit set is
    // the largest, not the smallest.
    const UInt128 big = U(0x8000000000000000ULL, 0);
    EXPECT_TRUE(U(1, 0) < big);
    EXPECT_TRUE(U(0, 0) < big);
}

TEST(BignumCompare, UInt128DerivedOperators) {
    const UInt128 a = U(1, 1);
    const UInt128 b = U(1, 2);

    EXPECT_TRUE(b > a);
    EXPECT_FALSE(a > b);

    EXPECT_TRUE(a <= b);
    EXPECT_TRUE(a <= a);
    EXPECT_FALSE(b <= a);

    EXPECT_TRUE(b >= a);
    EXPECT_TRUE(b >= b);
    EXPECT_FALSE(a >= b);
}

TEST(BignumCompare, UInt128Limits) {
    const UInt128 min = std::numeric_limits<UInt128>::min();
    const UInt128 max = std::numeric_limits<UInt128>::max();

    EXPECT_EQ(min, U(0, 0));
    EXPECT_EQ(max, U(0xFFFFFFFFFFFFFFFFULL, 0xFFFFFFFFFFFFFFFFULL));
    EXPECT_TRUE(min < max);
    EXPECT_TRUE(min <= U(1, 0));
    EXPECT_TRUE(U(1, 0) < max);
}

TEST(BignumCompare, Int128Equality) {
    EXPECT_TRUE(I(0, 0) == I(0, 0));
    EXPECT_TRUE(I(-1, 7) == I(-1, 7));
    EXPECT_FALSE(I(-1, 7) == I(-1, 8));
    EXPECT_TRUE(I(-1, 7) != I(0, 7));
}

TEST(BignumCompare, Int128OrderingLowLimb) {
    // Same (positive) high limb, ordering decided by the unsigned low limb.
    EXPECT_TRUE(I(5, 1) < I(5, 2));
    EXPECT_FALSE(I(5, 2) < I(5, 1));
}

TEST(BignumCompare, Int128IsSigned) {
    // Negative values must compare less than positive ones. A naive unsigned
    // comparison of the high limb would get this wrong.
    const Int128 neg = I(-1, 0);   // -2^64
    const Int128 pos = I(0, 1);    // 1
    EXPECT_TRUE(neg < pos);
    EXPECT_FALSE(pos < neg);

    EXPECT_TRUE(Int128(-1) < Int128(0));
    EXPECT_TRUE(Int128(-1) < Int128(1));
    EXPECT_TRUE(Int128(-2) < Int128(-1));
}

TEST(BignumCompare, Int128NegativeLowLimb) {
    // Among two negative values the unsigned low limb still breaks the tie.
    EXPECT_TRUE(Int128(-2) < Int128(-1));
    EXPECT_TRUE(I(-1, 1) < I(-1, 2));
    EXPECT_FALSE(I(-1, 2) < I(-1, 1));
}

TEST(BignumCompare, Int128DerivedOperators) {
    const Int128 a = I(-1, 0);
    const Int128 b = I(1, 0);

    EXPECT_TRUE(b > a);
    EXPECT_FALSE(a > b);

    EXPECT_TRUE(a <= b);
    EXPECT_TRUE(a <= a);
    EXPECT_FALSE(b <= a);

    EXPECT_TRUE(b >= a);
    EXPECT_TRUE(b >= b);
    EXPECT_FALSE(a >= b);
}

TEST(BignumCompare, Int128Limits) {
    const Int128 min = std::numeric_limits<Int128>::min();
    const Int128 max = std::numeric_limits<Int128>::max();

    EXPECT_EQ(min, I(static_cast<int64_t>(0x8000000000000000ULL), 0));
    EXPECT_EQ(max, I(0x7FFFFFFFFFFFFFFFLL, 0xFFFFFFFFFFFFFFFFULL));

    EXPECT_TRUE(min < max);
    EXPECT_TRUE(min < Int128(0));
    EXPECT_TRUE(Int128(0) < max);
    EXPECT_TRUE(min <= min);
    EXPECT_TRUE(max >= max);
}

#if CH_CPP_HAS_INT128

using i128 = __int128;
using u128 = unsigned __int128;

constexpr u128 u128_max = ~u128{0};                                                  
constexpr i128 i128_max = static_cast<i128>(u128_max >> 1);                          
constexpr i128 i128_min = -i128_max - 1;                                                

TEST(BignumCompare, Int128CastToNative) {

    struct TestSample {
        std::string str;
        i128 expect;
    };

    std::vector<TestSample> samples {
        {"0", 0},
        {"-1", -1},
        {"1", 1},
        {"99999999999999999999999999999999999999",   (i128)10000000000000000000UL * 10000000000000000000UL - 1},
        {"-99999999999999999999999999999999999999", -(i128)10000000000000000000UL * 10000000000000000000UL + 1},
        {"170141183460469231731687303715884105727", i128_max},
        {"-170141183460469231731687303715884105728", i128_min},
    };

    for (size_t i = 0; i < samples.size(); ++i) {
        auto x = Bignum::StringToInt128(samples[i].str);
        EXPECT_TRUE(static_cast<i128>(x) == samples[i].expect);
    }
}

TEST(BignumCompare, UInt128CastToNative) {

    struct TestSample {
        std::string str;
        u128 expect;
    };

    std::vector<TestSample> samples {
        {"0", 0},
        {"1", 1},
        {"99999999999999999999999999999999999999",   (i128)10000000000000000000UL * 10000000000000000000UL - 1},
        {"170141183460469231731687303715884105727", (u128)i128_max},
        {"340282366920938463463374607431768211455", u128_max},
    };

    for (size_t i = 0; i < samples.size(); ++i) {
        auto x = Bignum::StringToUInt128(samples[i].str);
        EXPECT_TRUE(static_cast<u128>(x) == samples[i].expect);
    }
}
#endif

TEST(BignumCompare, Int256) {
    static_assert(std::numeric_limits<Int256>::is_signed);
    static_assert(!std::numeric_limits<UInt256>::is_signed);
    static_assert(std::numeric_limits<Int256>::digits10 == 76);
    static_assert(std::numeric_limits<UInt256>::digits10 == 77);
    static_assert(!std::numeric_limits<Int256>::has_infinity);
    const auto min = std::numeric_limits<Int256>::min();
    const auto max = std::numeric_limits<Int256>::max();
    EXPECT_LT(min, Int256{-1});
    EXPECT_LT(Int256{-1}, Int256{0});
    EXPECT_GT(max, Int256{UINT64_MAX});
    EXPECT_LT(UInt256({UINT64_MAX, 0, 0, 0}), UInt256({0, 1, 0, 0}));
    EXPECT_GT(std::numeric_limits<UInt256>::max(), UInt256(max.limbs));
}

TEST(BignumString, Int256PublicApi) {
    EXPECT_EQ(std::numeric_limits<Int256>::min(), Bignum::StringToInt256(INT256_MIX_STR));
    EXPECT_EQ(std::numeric_limits<Int256>::max(), Bignum::StringToInt256(INT256_MAX_STR));
    EXPECT_EQ(std::numeric_limits<UInt256>::max(), Bignum::StringToUInt256(UINT256_MAX_STR));
    EXPECT_EQ(INT256_MIX_STR, Bignum::Int256ToString(std::numeric_limits<Int256>::min()));
    EXPECT_EQ(UINT256_MAX_STR, Bignum::UInt256ToString(std::numeric_limits<UInt256>::max()));
    EXPECT_EQ("-1", Bignum::Int256ToString(Int256{-1}));
    EXPECT_EQ("0", Bignum::UInt256ToString(UInt256{}));

    const UInt256 high_bit({0, 0, 1, 0});
    EXPECT_EQ(high_bit, Bignum::StringToUInt256("340282366920938463463374607431768211456"));
    EXPECT_THROW(Bignum::StringToUInt256("-1"), ValidationError);
    EXPECT_THROW(Bignum::StringToInt256("1.5"), ValidationError);
    EXPECT_THROW(Bignum::StringToInt256(UINT256_MAX_STR), ValidationError);
    EXPECT_THROW(Bignum::StringToInt256(INT256_MIX_STR "0"), ValidationError);
    EXPECT_THROW(Bignum::StringToUInt256(UINT256_MAX_STR "0"), ValidationError);
}
