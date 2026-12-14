#include <clickhouse/columns/bool.h>
#include <clickhouse/columns/date.h>
#include <clickhouse/columns/factory.h>
#include <clickhouse/columns/json.h>
#include <clickhouse/columns/lowcardinality.h>
#include <clickhouse/columns/numeric.h>
#include <clickhouse/columns/string.h>
#include <clickhouse/columns/tuple.h>
#include <gtest/gtest.h>

#include <fstream>
#include <string>
#include <tuple>

namespace {
using namespace clickhouse;
}

TEST(CreateColumnByType, CreateSimpleAggregateFunction) {
    auto col = CreateColumnByType("SimpleAggregateFunction(funt, Int32)");

    ASSERT_EQ("Int32", col->Type()->GetName());
    ASSERT_EQ(Type::Int32, col->Type()->GetCode());
    ASSERT_NE(nullptr, col->As<ColumnInt32>());
}

// SimpleAggregateFunction is transparent on the wire: the created column must
// match its value (inner) type. The inner type may itself be a wrapper such as
// LowCardinality, Nullable, Array or Map, which previously produced a nullptr
// because only terminal inner types were handled (issue #540).
class CreateColumnBySimpleAggregateFunctionType
    : public ::testing::TestWithParam<std::tuple<const char* /*type*/, const char* /*expected inner type name*/>>
{};

TEST_P(CreateColumnBySimpleAggregateFunctionType, CreateColumnByType) {
    const auto & [type_name, expected_inner_name] = GetParam();
    const auto col = CreateColumnByType(type_name);
    ASSERT_NE(nullptr, col) << "CreateColumnByType returned nullptr for " << type_name;
    EXPECT_EQ(expected_inner_name, col->GetType().GetName());
}

INSTANTIATE_TEST_SUITE_P(InnerType, CreateColumnBySimpleAggregateFunctionType, ::testing::Values(
    // Terminal inner type — handled before the fix; must stay unchanged.
    std::make_tuple("SimpleAggregateFunction(sum, UInt64)", "UInt64"),
    // Non-terminal (wrapper) inner types — returned nullptr before the fix.
    std::make_tuple("SimpleAggregateFunction(anyLast, LowCardinality(String))", "LowCardinality(String)"),
    std::make_tuple("SimpleAggregateFunction(anyLast, Nullable(String))", "Nullable(String)"),
    std::make_tuple("SimpleAggregateFunction(groupArrayArray, Array(UInt64))", "Array(UInt64)"),
    std::make_tuple("SimpleAggregateFunction(sumMap, Map(String, UInt64))", "Map(String, UInt64)"),
    std::make_tuple("SimpleAggregateFunction(anyLast, Enum8('a' = 1, 'b' = 2))", "Enum8('a' = 1, 'b' = 2)"),
    std::make_tuple("SimpleAggregateFunction(anyLast, Tuple(UInt64, String))", "Tuple(UInt64, String)")
));

// The server accepts type aliases (BIGINT, TEXT, ...) and the case-insensitive type names in any letter case
// (see system.data_type_families), so a column can be made from the type name of the table's own DDL.
class CreateColumnByTypeNameAlias
    : public ::testing::TestWithParam<std::tuple<const char* /*type*/, const char* /*expected type name*/>>
{};

TEST_P(CreateColumnByTypeNameAlias, CreateColumnByType) {
    const auto & [type_name, expected_name] = GetParam();
    const auto col = CreateColumnByType(type_name);
    ASSERT_NE(nullptr, col) << "CreateColumnByType returned nullptr for " << type_name;
    EXPECT_EQ(expected_name, col->GetType().GetName());
}

INSTANTIATE_TEST_SUITE_P(Alias, CreateColumnByTypeNameAlias, ::testing::Values(
    std::make_tuple("BIGINT", "Int64"),
    std::make_tuple("bigint", "Int64"),
    std::make_tuple("TEXT", "String"),
    std::make_tuple("VARCHAR(255)", "String"),
    std::make_tuple("varchar(255)", "String"),
    std::make_tuple("DOUBLE PRECISION", "Float64"),
    std::make_tuple("double precision", "Float64"),
    std::make_tuple("DOUBLE", "Float64"),
    std::make_tuple("FLOAT", "Float32"),
    std::make_tuple("INET4", "IPv4"),
    std::make_tuple("INET6", "IPv6"),
    std::make_tuple("TIMESTAMP", "DateTime"),
    std::make_tuple("INT", "Int32"),
    std::make_tuple("TINYINT", "Int8"),
    std::make_tuple("BINARY(4)", "FixedString(4)"),
    std::make_tuple("DEC(9, 2)", "Decimal(9,2)"),
    std::make_tuple("NUMERIC(18, 4)", "Decimal(18,4)"),
    std::make_tuple("CHARACTER LARGE OBJECT", "String"),
    std::make_tuple("NATIONAL CHARACTER LARGE OBJECT", "String"),
    std::make_tuple("national char varying", "String")
));

INSTANTIATE_TEST_SUITE_P(SignedUnsigned, CreateColumnByTypeNameAlias, ::testing::Values(
    // SIGNED and UNSIGNED are aliases of their own and the last word of 14 multi-word aliases.
    std::make_tuple("SIGNED", "Int64"),
    std::make_tuple("UNSIGNED", "UInt64"),
    std::make_tuple("INT SIGNED", "Int32"),
    std::make_tuple("INT UNSIGNED", "UInt32"),
    std::make_tuple("int unsigned", "UInt32"),
    std::make_tuple("INT1 UNSIGNED", "UInt8"),
    std::make_tuple("TINYINT UNSIGNED", "UInt8"),
    std::make_tuple("TINYINT SIGNED", "Int8"),
    std::make_tuple("SMALLINT UNSIGNED", "UInt16"),
    std::make_tuple("SMALLINT SIGNED", "Int16"),
    std::make_tuple("MEDIUMINT UNSIGNED", "UInt32"),
    std::make_tuple("INTEGER UNSIGNED", "UInt32"),
    std::make_tuple("BIGINT UNSIGNED", "UInt64"),
    std::make_tuple("BIGINT SIGNED", "Int64"),
    // A MySQL display width may come before SIGNED or UNSIGNED.
    std::make_tuple("INT(11) UNSIGNED", "UInt32"),
    std::make_tuple("tinyint(1) unsigned", "UInt8"),
    std::make_tuple("BIGINT(20) SIGNED", "Int64")
));

INSTANTIATE_TEST_SUITE_P(LetterCase, CreateColumnByTypeNameAlias, ::testing::Values(
    std::make_tuple("datetime", "DateTime"),
    std::make_tuple("DATETIME", "DateTime"),
    std::make_tuple("datetime('UTC')", "DateTime('UTC')"),
    std::make_tuple("DATETIME64(3, 'UTC')", "DateTime64(3, 'UTC')"),
    std::make_tuple("date", "Date"),
    std::make_tuple("DATE", "Date"),
    std::make_tuple("date32", "Date32"),
    std::make_tuple("decimal(9, 2)", "Decimal(9,2)"),
    std::make_tuple("DECIMAL32(2)", "Decimal(9,2)"),
    std::make_tuple("decimal64(2)", "Decimal(18,2)"),
    std::make_tuple("Decimal128(2)", "Decimal(38,2)"),
    std::make_tuple("json", "JSON"),
    std::make_tuple("time", "Time"),
    std::make_tuple("TIME64(3)", "Time64(3)"),
    std::make_tuple("ARRAY(Int8)", "Array(Int8)"),
    std::make_tuple("array(array(INT))", "Array(Array(Int32))"),
    std::make_tuple("MAP(String, Int8)", "Map(String, Int8)"),
    std::make_tuple("ENUM8('a' = 1)", "Enum8('a' = 1)"),
    std::make_tuple("enum16('a' = 1)", "Enum16('a' = 1)")
));

INSTANTIATE_TEST_SUITE_P(Nested, CreateColumnByTypeNameAlias, ::testing::Values(
    std::make_tuple("Nullable(BIGINT)", "Nullable(Int64)"),
    std::make_tuple("Nullable(INT UNSIGNED)", "Nullable(UInt32)"),
    std::make_tuple("Array(TEXT)", "Array(String)"),
    std::make_tuple("Map(TEXT, BIGINT)", "Map(String, Int64)"),
    std::make_tuple("LowCardinality(TEXT)", "LowCardinality(String)"),
    std::make_tuple("Tuple(BIGINT, TEXT)", "Tuple(Int64, String)"),
    std::make_tuple("Tuple(a INT UNSIGNED, b DOUBLE PRECISION)", "Tuple(a UInt32, b Float64)"),
    std::make_tuple("Tuple(bigint BIGINT, text TEXT)", "Tuple(bigint Int64, text String)"),
    // A quoted field name is not the first word of a multi-word alias.
    std::make_tuple("Tuple(`int` UNSIGNED)", "Tuple(int UInt64)"),
    std::make_tuple("Tuple(`INT` SIGNED, `bigint` UNSIGNED)", "Tuple(INT Int64, bigint UInt64)"),
    std::make_tuple("Tuple(a INT(11) UNSIGNED, b TEXT)", "Tuple(a UInt32, b String)")
));

TEST(CreateColumnByType, TypeNameAliasUnknownNames) {
    // The server rejects these: only some type families are case-insensitive.
    for (const char* name : {"int64", "INT64", "string", "STRING", "uuid", "ipv4", "float64", "fixedstring(3)",
                             "NULLABLE(Int8)", "nullable(Int8)", "TUPLE(Int8)", "LOWCARDINALITY(String)",
                             "DOUBLE PRECISION PRECISION", "BINARY LARGE", "NATIONAL"}) {
        EXPECT_EQ(nullptr, CreateColumnByType(name)) << name;
    }
}

TEST(CreateColumnByType, BoolAlias) {
    for (const char* name : {"BOOLEAN", "boolean", "BOOL", "bool", "Bool"}) {
        const auto col = CreateColumnByType(name);
        ASSERT_NE(nullptr, col) << name;
#if CH_MAP_BOOL_TO_UINT8
        EXPECT_EQ(Type::UInt8, col->GetType().GetCode()) << name;
#else
        EXPECT_EQ(Type::Bool, col->GetType().GetCode()) << name;
#endif
    }
}

TEST(CreateColumnByType, UnmatchedBrackets) {
    // When type string has unmatched brackets, CreateColumnByType must return nullptr.
    ASSERT_EQ(nullptr, CreateColumnByType("FixedString(10"));
    ASSERT_EQ(nullptr, CreateColumnByType("Nullable(FixedString(10000"));
    ASSERT_EQ(nullptr, CreateColumnByType("Nullable(FixedString(10000)"));
    ASSERT_EQ(nullptr, CreateColumnByType("LowCardinality(Nullable(FixedString(10000"));
    ASSERT_EQ(nullptr, CreateColumnByType("LowCardinality(Nullable(FixedString(10000)"));
    ASSERT_EQ(nullptr, CreateColumnByType("LowCardinality(Nullable(FixedString(10000))"));
    ASSERT_EQ(nullptr, CreateColumnByType("Array(LowCardinality(Nullable(FixedString(10000"));
    ASSERT_EQ(nullptr, CreateColumnByType("Array(LowCardinality(Nullable(FixedString(10000)"));
    ASSERT_EQ(nullptr, CreateColumnByType("Array(LowCardinality(Nullable(FixedString(10000))"));
    ASSERT_EQ(nullptr, CreateColumnByType("Array(LowCardinality(Nullable(FixedString(10000)))"));
}

TEST(CreateColumnByType, UnsupportedNestedType) {
    // A wrapper over a type the factory cannot create must not be built around a null nested column.
    for (const char* type_name : {
             "Nullable(5)",
             "Nullable(DateTime64)",
             "Array(Nullable(5))",
             "Array(Null)",
             "Array(DateTime64)",
             "Array(5)",
             "Array(Time64)",
         }) {
        EXPECT_EQ(nullptr, CreateColumnByType(type_name)) << type_name;
    }

    EXPECT_THROW(CreateColumnByType("LowCardinality(Nullable(5))"), UnimplementedError);
    EXPECT_THROW(CreateColumnByType("LowCardinality(Nullable(DateTime64))"), UnimplementedError);

    for (const char* type_name : {
             "Nullable(UInt8)",
             "Array(String)",
             "LowCardinality(Nullable(String))",
             "Array(Nullable(DateTime64(3)))",
         }) {
        const auto col = CreateColumnByType(type_name);
        ASSERT_NE(nullptr, col) << type_name;
        EXPECT_EQ(type_name, col->GetType().GetName());
    }
}

TEST(CreateColumnByType, FixedStringSize) {
    const auto col = CreateColumnByType("FixedString(16)");
    ASSERT_NE(nullptr, col);
    EXPECT_EQ(16u, col->As<ColumnFixedString>()->FixedSize());

    EXPECT_THROW(CreateColumnByType("FixedString(0)"), ValidationError);
    EXPECT_THROW(CreateColumnByType("FixedString(-1)"), ValidationError);
    EXPECT_THROW(CreateColumnByType("Nullable(FixedString(0))"), ValidationError);
    EXPECT_THROW(CreateColumnByType("LowCardinality(FixedString(0))"), ValidationError);
}

TEST(CreateColumnByType, FixedStringSizeLimit) {
    const auto col = CreateColumnByType("FixedString(16777215)");
    ASSERT_NE(nullptr, col);
    EXPECT_EQ(16777215u, col->As<ColumnFixedString>()->FixedSize());

    EXPECT_THROW(CreateColumnByType("FixedString(16777216)"), ValidationError);
}

TEST(CreateColumnByType, LowCardinalityFixedStringSizeLimit) {
    CreateColumnByTypeSettings wrapped;
    wrapped.low_cardinality_as_wrapped_column = true;

    const std::pair<CreateColumnByTypeSettings, std::string> cases[] = {
        {CreateColumnByTypeSettings{}, "LowCardinality(FixedString(16777215))"},
        {wrapped, "FixedString(16777215)"},
    };
    for (const auto& [settings, expected_type] : cases) {
        SCOPED_TRACE(expected_type);
        const auto col = CreateColumnByType("LowCardinality(FixedString(16777215))", settings);
        ASSERT_NE(nullptr, col);
        EXPECT_EQ(expected_type, col->GetType().GetName());

        EXPECT_THROW(CreateColumnByType("LowCardinality(FixedString(16777216))", settings), ValidationError);
    }
    EXPECT_THROW(CreateColumnByType("LowCardinality(Nullable(FixedString(16777216)))"), ValidationError);
}

TEST(CreateColumnByType, MalformedFixedStringSize) {
    // Repeated on purpose: a failed parse must not leave a cached AST behind.
    for (int i = 0; i < 2; ++i) {
        SCOPED_TRACE(i);
        EXPECT_EQ(nullptr, CreateColumnByType("FixedString(-)"));
        EXPECT_EQ(nullptr, CreateColumnByType("FixedString(99999999999999999999)"));
    }
}

TEST(CreateColumnByType, LowCardinalityAsWrappedColumn) {
    CreateColumnByTypeSettings create_column_settings;
    create_column_settings.low_cardinality_as_wrapped_column = true;

    ASSERT_EQ(Type::String, CreateColumnByType("LowCardinality(String)", create_column_settings)->GetType().GetCode());
    ASSERT_EQ(Type::String, CreateColumnByType("LowCardinality(String)", create_column_settings)->As<ColumnString>()->GetType().GetCode());

    ASSERT_EQ(Type::FixedString, CreateColumnByType("LowCardinality(FixedString(10000))", create_column_settings)->GetType().GetCode());
    ASSERT_EQ(Type::FixedString, CreateColumnByType("LowCardinality(FixedString(10000))", create_column_settings)->As<ColumnFixedString>()->GetType().GetCode());
}

TEST(CreateColumnByType, LowCardinalityGeneralInnerTypes) {
    // LowCardinality used to be supported only over String/FixedString. The
    // factory now builds a generic ColumnLowCardinality for any fixed-size inner
    // type.
    for (const auto* type_name : {
             "LowCardinality(Int8)",
             "LowCardinality(Int64)",
             "LowCardinality(UInt64)",
             "LowCardinality(Float64)",
             "LowCardinality(Date)",
             "LowCardinality(DateTime)",
             "LowCardinality(Nullable(Int64))",
             "LowCardinality(Nullable(Float64))",
         }) {
        auto col = CreateColumnByType(type_name);
        ASSERT_NE(nullptr, col) << type_name;
        ASSERT_EQ(Type::LowCardinality, col->GetType().GetCode()) << type_name;
        ASSERT_NE(nullptr, col->As<ColumnLowCardinality>()) << type_name;
        EXPECT_EQ(std::string{type_name}, col->GetType().GetName()) << type_name;
    }
}

#if defined(__linux__)
namespace {
long PeakRssKiB() {
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line)) {
        if (line.rfind("VmHWM:", 0) == 0) {
            return std::stol(line.substr(6));
        }
    }
    return -1;
}

bool ResetPeakRss() {
    std::ofstream clear_refs("/proc/self/clear_refs");
    clear_refs << "5";
    clear_refs.close();
    return !clear_refs.fail();
}
}  // namespace
#endif

TEST(CreateColumnByType, NestedLowCardinalityDoesNotCopyAst) {
#if !defined(__linux__)
    GTEST_SKIP() << "peak RSS is read from /proc/self/status";
#else
    // Each LowCardinality level used to copy its whole subtree, so peak memory
    // grew with depth * width (about 220 MiB here) instead of width.
    const size_t depth = 200;
    const size_t width = 8000;
    std::string type_name;
    for (size_t i = 0; i < depth; ++i) {
        type_name += "LowCardinality(Nullable(";
    }
    type_name += "Tuple(UInt8";
    for (size_t i = 1; i < width; ++i) {
        type_name += ", UInt8";
    }
    type_name += ")";
    type_name.append(2 * depth, ')');

    if (!ResetPeakRss() || PeakRssKiB() < 0) {
        GTEST_SKIP() << "cannot reset or read peak RSS";
    }
    const long before = PeakRssKiB();
    // Whether this type is supported is not the subject; only the memory used
    // while building or rejecting it is.
    try {
        CreateColumnByType(type_name);
    } catch (const std::exception&) {
    }
    EXPECT_LT(PeakRssKiB() - before, 16 * 1024);
#endif
}

TEST(CreateColumnByType, LowCardinality) {
    // In the default (non-wrapped) mode, LowCardinality(String)/LowCardinality(FixedString) map to
    // the base ColumnLowCardinality (like Array/Nullable/Tuple/Map do), and the strongly-typed
    // ColumnLowCardinalityT<...> view is obtained on demand via the wrapping As<>.
    {
        auto col = CreateColumnByType("LowCardinality(String)");
        ASSERT_NE(nullptr, col);
        EXPECT_EQ("LowCardinality(String)", col->GetType().GetName());
        // Concrete type is the base ColumnLowCardinality, not ColumnLowCardinalityT<...>.
        EXPECT_NE(nullptr, col->As<ColumnLowCardinality>());
        // The wrapping As<> yields the strongly-typed view.
        EXPECT_NE(nullptr, col->As<ColumnLowCardinalityT<ColumnString>>());
    }
    {
        auto col = CreateColumnByType("LowCardinality(FixedString(10000))");
        ASSERT_NE(nullptr, col);
        EXPECT_EQ("LowCardinality(FixedString(10000))", col->GetType().GetName());
        EXPECT_NE(nullptr, col->As<ColumnLowCardinality>());
        EXPECT_NE(nullptr, col->As<ColumnLowCardinalityT<ColumnFixedString>>());
    }
}

TEST(CreateColumnByType, LowCardinalityNullable) {
    // The factory builds LowCardinality(Nullable(String)) as a base ColumnLowCardinality whose
    // dictionary is a base ColumnNullable (not a typed ColumnNullableT<ColumnString>). The wrapping
    // As<> must still produce the strongly-typed view by wrapping that base dictionary into the
    // typed one, sharing its underlying storage.
    using TypedLC = ColumnLowCardinalityT<ColumnNullableT<ColumnString>>;

    auto col = CreateColumnByType("LowCardinality(Nullable(String))");
    ASSERT_NE(nullptr, col);
    EXPECT_EQ("LowCardinality(Nullable(String))", col->GetType().GetName());
    EXPECT_NE(nullptr, col->As<ColumnLowCardinality>());

    auto typed = col->As<TypedLC>();
    ASSERT_NE(nullptr, typed);

    // Appends through the typed view are visible via the base handle (shared storage), and the
    // typed accessors round-trip both real values and nulls.
    typed->Append(std::string("abc"));
    typed->Append(std::nullopt);
    typed->Append(std::string("abc"));

    EXPECT_EQ(3u, typed->Size());
    EXPECT_EQ(3u, col->Size());
    EXPECT_EQ(std::optional<std::string>("abc"), typed->At(0));
    EXPECT_EQ(std::nullopt, typed->At(1));
    EXPECT_EQ(std::optional<std::string>("abc"), typed->At(2));

    // A second independent wrap of the same base column observes the same shared data.
    auto typed2 = col->As<TypedLC>();
    ASSERT_NE(nullptr, typed2);
    EXPECT_EQ(3u, typed2->Size());
    EXPECT_EQ(std::optional<std::string>("abc"), typed2->At(0));
    EXPECT_EQ(std::nullopt, typed2->At(1));

    // A dictionary whose nested type does not match must still be rejected.
    EXPECT_EQ(nullptr, col->As<ColumnLowCardinalityT<ColumnNullableT<ColumnFixedString>>>());
}

TEST(CreateColumnByType, DateTime) {
    ASSERT_NE(nullptr, CreateColumnByType("DateTime"));
    ASSERT_NE(nullptr, CreateColumnByType("DateTime('Europe/Moscow')"));

    ASSERT_EQ(CreateColumnByType("DateTime('UTC')")->As<ColumnDateTime>()->Timezone(), "UTC");
    ASSERT_EQ(CreateColumnByType("DateTime64(3, 'UTC')")->As<ColumnDateTime64>()->Timezone(), "UTC");
    ASSERT_EQ(CreateColumnByType("DateTime('Etc/Can\\'t')")->As<ColumnDateTime>()->Timezone(), "Etc/Can't");
    ASSERT_EQ(CreateColumnByType("DateTime64(3, 'A\\\\B')")->As<ColumnDateTime64>()->Timezone(), "A\\B");
}

TEST(CreateColumnByType, EnumEscapedNames) {
    const std::vector<Type::EnumItem> enum_items = {{"can't", 1}, {"a\\b", 2}, {"a,b=(c)", 3}, {"", 4}};
    auto col                                     = CreateColumnByType("Enum8('can\\'t' = 1, 'a\\\\b' = 2, 'a,b=(c)' = 3, '' = 4)");
    ASSERT_NE(nullptr, col);
    ASSERT_TRUE(col->Type()->IsEqual(Type::CreateEnum8(enum_items)));
}

// Round-trip: build a Type from raw values, render it via GetName() (escape),
// re-parse the rendered name via CreateColumnByType (unescape) and verify the
// raw values survive the render->parse cycle. Uses only escape symbols that are
// currently implemented.

TEST(CreateColumnByType, RoundTrip_Enum) {
    const std::vector<Type::EnumItem> enum_items = {{"can't", 1}, {"a\\b", 2}, {"tab\there", 3}, {"line\nbreak", 4}};
    auto type = Type::CreateEnum8(enum_items);

    auto col = CreateColumnByType(type->GetName());
    ASSERT_NE(nullptr, col);
    EXPECT_TRUE(col->Type()->IsEqual(type));

    const auto* enum_type = col->Type()->As<EnumType>();
    ASSERT_NE(nullptr, enum_type);
    EXPECT_EQ(enum_type->GetEnumName(1), "can't");
    EXPECT_EQ(enum_type->GetEnumValue("a\\b"), 2);
    EXPECT_EQ(enum_type->GetEnumName(3), "tab\there");
    EXPECT_EQ(enum_type->GetEnumValue("line\nbreak"), 4);
}

TEST(CreateColumnByType, RoundTrip_DateTime) {
    auto type = Type::CreateDateTime("Etc/Can't");

    auto col = CreateColumnByType(type->GetName());
    ASSERT_NE(nullptr, col);
    EXPECT_EQ(col->As<ColumnDateTime>()->Timezone(), "Etc/Can't");
}

TEST(CreateColumnByType, RoundTrip_DateTime64) {
    auto type = Type::CreateDateTime64(3, "A\\B");

    auto col = CreateColumnByType(type->GetName());
    ASSERT_NE(nullptr, col);
    EXPECT_EQ(col->As<ColumnDateTime64>()->Timezone(), "A\\B");
}

TEST(CreateColumnByType, RoundTrip_Tuple) {
    const std::vector<std::string> item_names = {"a`b", "c.d"};
    auto type = Type::CreateTuple({Type::CreateSimple<uint8_t>(), Type::CreateString()}, item_names);

    auto col = CreateColumnByType(type->GetName());
    ASSERT_NE(nullptr, col);

    const auto* tuple_type = col->Type()->As<TupleType>();
    ASSERT_NE(nullptr, tuple_type);
    EXPECT_EQ(tuple_type->GetItemNames(), item_names);
}

TEST(CreateColumnByType, AggregateFunction) {
    EXPECT_EQ(nullptr, CreateColumnByType("AggregateFunction(argMax, Int32, DateTime64(3))"));
    EXPECT_EQ(nullptr, CreateColumnByType("AggregateFunction(argMax, FIxedString(10), DateTime64(3, 'UTC'))"));
}


class CreateColumnByTypeWithName : public ::testing::TestWithParam<const char* /*Column Type String*/>
{};

TEST(CreateColumnByType, Bool) {
    const auto col = CreateColumnByType("Bool");
    ASSERT_NE(nullptr, col);
#if CH_MAP_BOOL_TO_UINT8
    EXPECT_EQ(col->GetType().GetName(), "UInt8");
    EXPECT_EQ(col->GetType().GetCode(), Type::UInt8);
    EXPECT_NE(nullptr, col->As<ColumnUInt8>());
#else
    EXPECT_EQ(col->GetType().GetName(), "Bool");
    EXPECT_EQ(col->GetType().GetCode(), Type::Bool);
    EXPECT_NE(nullptr, col->As<ColumnBool>());
#endif
}

TEST_P(CreateColumnByTypeWithName, CreateColumnByType)
{
    const auto col = CreateColumnByType(GetParam());
    ASSERT_NE(nullptr, col);
    EXPECT_EQ(col->GetType().GetName(), GetParam());
}

INSTANTIATE_TEST_SUITE_P(Basic, CreateColumnByTypeWithName, ::testing::Values(
    "Int8", "Int16", "Int32", "Int64",
    "UInt8", "UInt16", "UInt32", "UInt64",
    "String", "Date", "DateTime",
    "UUID", "Int128", "UInt128"
));
#if !CH_MAP_BOOL_TO_UINT8
INSTANTIATE_TEST_SUITE_P(BasicBool, CreateColumnByTypeWithName, ::testing::Values("Bool"));
#endif

INSTANTIATE_TEST_SUITE_P(Parametrized, CreateColumnByTypeWithName,
                         ::testing::Values("FixedString(1)", "FixedString(10000)", "DateTime('UTC')", "DateTime64(3, 'UTC')",
                                           "Decimal(9,3)", "Decimal(18,3)", "Enum8('ONE' = 1, 'TWO' = 2)",
                                           "Enum16('ONE' = 1, 'TWO' = 2, 'THREE' = 3, 'FOUR' = 4)"));

INSTANTIATE_TEST_SUITE_P(Nested, CreateColumnByTypeWithName, ::testing::Values(
    "Nullable(FixedString(10000))",
    "LowCardinality(String)",
    "LowCardinality(FixedString(10000))",
    "Nullable(LowCardinality(FixedString(10000)))",
    "Array(Nullable(LowCardinality(FixedString(10000))))",
    "Array(Enum8('ONE' = 1, 'TWO' = 2))"
));
