#include "type_parser.h"

#include "clickhouse/exceptions.h"
#include "clickhouse/base/platform.h" // for _win_

#include <algorithm>
#include <cmath>
#include <map>
#include <mutex>
#include <array>
#include <unordered_map>
#include <unordered_set>

#if defined _win_
#include <string.h>
#else
#include <strings.h>
#endif

#include <charconv>

namespace clickhouse {

bool TypeAst::operator==(const TypeAst & other) const {
    return meta == other.meta
        && code == other.code
        && name == other.name
        && element_name == other.element_name
        && value == other.value
        && value_string == other.value_string
        && std::equal(elements.begin(), elements.end(), other.elements.begin(), other.elements.end());
}

// Current servers reject column types nested deeper than 499 levels. The column
// factory and TypeAst destruction recurse once per level, so the limit also
// bounds their stack use. Kept internal: this is a hardening detail, not part of
// the installed API.
static constexpr size_t kMaxNestingDepth = 512;

static const std::unordered_map<std::string, Type::Code> kTypeCode = {
    { "Void",        Type::Void },
    { "Int8",        Type::Int8 },
    { "Int16",       Type::Int16 },
    { "Int32",       Type::Int32 },
    { "Int64",       Type::Int64 },
#if CH_MAP_BOOL_TO_UINT8
    { "Bool",        Type::UInt8 },
#else
    { "Bool",        Type::Bool },
#endif
    { "UInt8",       Type::UInt8 },
    { "UInt16",      Type::UInt16 },
    { "UInt32",      Type::UInt32 },
    { "UInt64",      Type::UInt64 },
    { "Float32",     Type::Float32 },
    { "Float64",     Type::Float64 },
    { "String",      Type::String },
    { "FixedString", Type::FixedString },
    { "DateTime",    Type::DateTime },
    { "DateTime64",  Type::DateTime64 },
    { "Date",        Type::Date },
    { "Date32",      Type::Date32 },
    { "Array",       Type::Array },
    { "Nullable",    Type::Nullable },
    { "Tuple",       Type::Tuple },
    { "Enum8",       Type::Enum8 },
    { "Enum16",      Type::Enum16 },
    { "UUID",        Type::UUID },
    { "IPv4",        Type::IPv4 },
    { "IPv6",        Type::IPv6 },
    { "Int128",      Type::Int128 },
    { "UInt128",     Type::UInt128 },
    { "Decimal",     Type::Decimal },
    { "Decimal32",   Type::Decimal32 },
    { "Decimal64",   Type::Decimal64 },
    { "Decimal128",  Type::Decimal128 },
    { "LowCardinality", Type::LowCardinality },
    { "Map",         Type::Map },
    { "Point",       Type::Point },
    { "Ring",        Type::Ring },
    { "Polygon",     Type::Polygon },
    { "MultiPolygon", Type::MultiPolygon },
    { "Time",        Type::Time },
    { "Time64",      Type::Time64 },
    { "JSON",        Type::JSON },
};

// Type names that the server reads in any letter case: the families with
// system.data_type_families.case_insensitive = 1, and Array, Map, Enum8 and Enum16. Keys are lower case.
static const std::unordered_map<std::string, std::string> kCaseInsensitiveTypeName = {
    { "bool",       "Bool" },
    { "datetime",   "DateTime" },
    { "datetime64", "DateTime64" },
    { "date",       "Date" },
    { "date32",     "Date32" },
    { "decimal",    "Decimal" },
    { "decimal32",  "Decimal32" },
    { "decimal64",  "Decimal64" },
    { "decimal128", "Decimal128" },
    { "json",       "JSON" },
    { "time",       "Time" },
    { "time64",     "Time64" },
    { "array",      "Array" },
    { "map",        "Map" },
    { "enum8",      "Enum8" },
    { "enum16",     "Enum16" },
};

// Type aliases of the server (system.data_type_families.alias_to), also in any letter case.
// Keys are upper case, words are separated by one space.
static const std::unordered_map<std::string, std::string> kTypeAlias = {
    { "BOOLEAN",                         "Bool" },
    { "TIMESTAMP",                       "DateTime" },
    { "DEC",                             "Decimal" },
    { "FIXED",                           "Decimal" },
    { "NUMERIC",                         "Decimal" },
    { "BINARY",                          "FixedString" },
    { "FLOAT",                           "Float32" },
    { "REAL",                            "Float32" },
    { "SINGLE",                          "Float32" },
    { "DOUBLE",                          "Float64" },
    { "DOUBLE PRECISION",                "Float64" },
    { "INET4",                           "IPv4" },
    { "INET6",                           "IPv6" },
    { "BYTE",                            "Int8" },
    { "INT1",                            "Int8" },
    { "INT1 SIGNED",                     "Int8" },
    { "TINYINT",                         "Int8" },
    { "TINYINT SIGNED",                  "Int8" },
    { "SMALLINT",                        "Int16" },
    { "SMALLINT SIGNED",                 "Int16" },
    { "INT",                             "Int32" },
    { "INT SIGNED",                      "Int32" },
    { "INTEGER",                         "Int32" },
    { "INTEGER SIGNED",                  "Int32" },
    { "MEDIUMINT",                       "Int32" },
    { "MEDIUMINT SIGNED",                "Int32" },
    { "BIGINT",                          "Int64" },
    { "BIGINT SIGNED",                   "Int64" },
    { "SIGNED",                          "Int64" },
    { "INT1 UNSIGNED",                   "UInt8" },
    { "TINYINT UNSIGNED",                "UInt8" },
    { "SMALLINT UNSIGNED",               "UInt16" },
    { "YEAR",                            "UInt16" },
    { "INT UNSIGNED",                    "UInt32" },
    { "INTEGER UNSIGNED",                "UInt32" },
    { "MEDIUMINT UNSIGNED",              "UInt32" },
    { "BIGINT UNSIGNED",                 "UInt64" },
    { "BIT",                             "UInt64" },
    { "SET",                             "UInt64" },
    { "UNSIGNED",                        "UInt64" },
    { "BINARY LARGE OBJECT",             "String" },
    { "BINARY VARYING",                  "String" },
    { "BLOB",                            "String" },
    { "BYTEA",                           "String" },
    { "CHAR",                            "String" },
    { "CHAR LARGE OBJECT",               "String" },
    { "CHAR VARYING",                    "String" },
    { "CHARACTER",                       "String" },
    { "CHARACTER LARGE OBJECT",          "String" },
    { "CHARACTER VARYING",               "String" },
    { "CLOB",                            "String" },
    { "LONGBLOB",                        "String" },
    { "LONGTEXT",                        "String" },
    { "MEDIUMBLOB",                      "String" },
    { "MEDIUMTEXT",                      "String" },
    { "NATIONAL CHAR",                   "String" },
    { "NATIONAL CHAR VARYING",           "String" },
    { "NATIONAL CHARACTER",              "String" },
    { "NATIONAL CHARACTER LARGE OBJECT", "String" },
    { "NATIONAL CHARACTER VARYING",      "String" },
    { "NCHAR",                           "String" },
    { "NCHAR LARGE OBJECT",              "String" },
    { "NCHAR VARYING",                   "String" },
    { "NVARCHAR",                        "String" },
    { "TEXT",                            "String" },
    { "TINYBLOB",                        "String" },
    { "TINYTEXT",                        "String" },
    { "VARBINARY",                       "String" },
    { "VARCHAR",                         "String" },
    { "VARCHAR2",                        "String" },
};

// Every proper prefix (in words) of a multi-word alias, upper case: "NATIONAL", "NATIONAL CHARACTER", ...
static const std::unordered_set<std::string> kMultiWordAliasPrefix = [] {
    std::unordered_set<std::string> prefixes;
    for (const auto& [alias, canonical] : kTypeAlias) {
        for (size_t pos = alias.find(' '); pos != std::string::npos; pos = alias.find(' ', pos + 1))
            prefixes.insert(alias.substr(0, pos));
    }
    return prefixes;
}();

static constexpr auto kUnescapeMap = [](){
    std::array<char, 256> m{};
    // std::fill or m.fill are not yet constant expressions in C++17
    for (auto& x : m) x = (char)-1;
    m['0'] = '\0';
    m['\\'] = '\\';
    m['b'] = '\b';
    m['f'] = '\f';
    m['n'] = '\n';
    m['r'] = '\r';
    m['t'] = '\t';
    return m;
}();

template <typename L, typename R>
inline int CompateStringsCaseInsensitive(const L& left, const R& right) {
    int64_t size_diff = left.size() - right.size();
    if (size_diff != 0)
        return size_diff > 0 ? 1 : -1;

#if defined _win_
    return _strnicmp(left.data(), right.data(), left.size());
#else
    return strncasecmp(left.data(), right.data(), left.size());
#endif
}

static std::string ToAsciiLower(const StringView& str) {
    std::string out(str.data(), str.size());
    for (auto& c : out) {
        if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
    }
    return out;
}

static std::string ToAsciiUpper(const StringView& str) {
    std::string out(str.data(), str.size());
    for (auto& c : out) {
        if (c >= 'a' && c <= 'z') c = static_cast<char>(c - 'a' + 'A');
    }
    return out;
}

// Name of the type that the server makes from `name`: the canonical name, an alias or the same name in
// another letter case. Returns `name` itself when it is not a known type name.
static std::string GetCanonicalTypeName(const std::string& name) {
    if (kTypeCode.count(name))
        return name;

    const auto alias = kTypeAlias.find(ToAsciiUpper(name));
    if (alias != kTypeAlias.end())
        return alias->second;

    const auto lower = kCaseInsensitiveTypeName.find(ToAsciiLower(name));
    if (lower != kCaseInsensitiveTypeName.end())
        return lower->second;

    return name;
}

// True if `first` and `second` are the first words of a multi-word alias, e.g. "INT" and "UNSIGNED".
static bool IsMultiWordAliasPart(const std::string& first, const StringView& second) {
    return kMultiWordAliasPrefix.count(ToAsciiUpper(first) + " " + ToAsciiUpper(second)) != 0
        || kTypeAlias.count(ToAsciiUpper(first) + " " + ToAsciiUpper(second)) != 0;
}

static Type::Code GetTypeCode(const std::string& name) {
    auto it = kTypeCode.find(GetCanonicalTypeName(name));
    if (it != kTypeCode.end()) {
        return it->second;
    }

    return Type::Void;
}

static TypeAst::Meta GetTypeMeta(const std::string& type_name) {
    const std::string name = GetCanonicalTypeName(type_name);

    if (name == "Array") {
        return TypeAst::Array;
    }

    if (name == "Null") {
        return TypeAst::Null;
    }

    if (name == "Nullable") {
        return TypeAst::Nullable;
    }

    if (name == "Tuple") {
        return TypeAst::Tuple;
    }

    if (name == "Enum8" || name == "Enum16") {
        return TypeAst::Enum;
    }

    if (name == "LowCardinality") {
        return TypeAst::LowCardinality;
    }

    if (name == "SimpleAggregateFunction") {
        return TypeAst::SimpleAggregateFunction;
    }

    if (name == "Map") {
        return TypeAst::Map;
    }

    return TypeAst::Terminal;
}

bool ValidateAST(const TypeAst& ast) {
    // Void terminal that is not actually "void" produced when unknown type is encountered.
    if (ast.meta == TypeAst::Terminal
            && ast.code == Type::Void
            && CompateStringsCaseInsensitive(ast.name, std::string_view("void")) != 0)
        //throw UnimplementedError("Unsupported type: " + ast.name);
        return false;

    return true;
}


TypeParser::TypeParser(const StringView& name)
    : cur_(name.data())
    , end_(name.data() + name.size())
    , type_(nullptr)
{
}

TypeParser::~TypeParser() = default;

bool TypeParser::Parse(TypeAst* type) {
    type_ = type;
    open_elements_.push(type_);

    size_t processed_tokens = 0;
    Token::Type previous_token = Token::Invalid;
    do {
        const Token & token = NextToken();
        switch (token.type) {
            case Token::QuotedString:
            {
                type_->meta = TypeAst::Terminal;
                if (token.value.length() < 1)
                    type_->value_string = {};
                else
                    type_->value_string = token.value.substr(1, token.value.length() - 2).to_string();
                type_->code = Type::String;
                break;
            }
            case Token::QuotedIdentifier:
            case Token::Name:
                if (!type_->name.empty() && token.type == Token::Name
                        && (previous_token == Token::Name || previous_token == Token::RPar)
                        && IsMultiWordAliasPart(type_->name, token.value)) {
                    // A word of an alias with several words, e.g. "UNSIGNED" in "INT UNSIGNED",
                    // also after a MySQL display width, as in "INT(11) UNSIGNED".
                    // A quoted identifier is a field name, never the start of an alias.
                    type_->name += ' ';
                    type_->name += token.value.to_string();
                } else {
                    if (!type_->name.empty()) {
                        // A second Name token on the same element means the
                        // previous one was a field name in a named-tuple element
                        // (e.g. "a" in "Tuple(a Int32, …)").
                        type_->element_name = std::move(type_->name);
                    }
                    type_->name = token.value.to_string();
                }
                type_->meta = GetTypeMeta(type_->name);
                type_->code = GetTypeCode(type_->name);
                break;
            case Token::Number: {
                type_->meta = TypeAst::Number;
                const char* last     = token.value.data() + token.value.size();
                const auto [ptr, ec] = std::from_chars(token.value.data(), last, type_->value);
                if (ec != std::errc() || ptr != last) return false;
                break;
            }
            case Token::String:
                type_->meta = TypeAst::String;
                type_->value_string = std::string(token.value);
                break;
            case Token::LPar:
                if (open_elements_.size() > kMaxNestingDepth) return false;
                type_->elements.emplace_back(TypeAst());
                open_elements_.push(type_);
                type_ = &type_->elements.back();
                break;
            case Token::RPar:
                if (open_elements_.size() < 2) return false;
                type_ = open_elements_.top();
                open_elements_.pop();
                break;
            case Token::Assign:
            case Token::Comma:
                if (open_elements_.size() < 2) return false;
                type_ = open_elements_.top();
                open_elements_.pop();
                type_->elements.emplace_back(TypeAst());
                open_elements_.push(type_);
                type_ = &type_->elements.back();
                break;
            case Token::EOS:
            {
                // Ubalanced braces, brackets, etc is an error.
                if (open_elements_.size() != 1)
                    return false;

                // Empty input string, no tokens produced
                if (processed_tokens == 0)
                    return false;

                return ValidateAST(*type);
            }
            case Token::Invalid:
                return false;
        }
        previous_token = token.type;
        ++processed_tokens;
    } while (true);
}

TypeParser::Token TypeParser::NextToken() {
    for (; cur_ < end_; ++cur_) {
        switch (*cur_) {
            case ' ':
            case '\n':
            case '\t':
            case '\0':
                continue;
            case '=':
                return Token{Token::Assign, StringView(cur_++, 1)};
            case '(':
                return Token{Token::LPar, StringView(cur_++, 1)};
            case ')':
                return Token{Token::RPar, StringView(cur_++, 1)};
            case ',':
                return Token{Token::Comma, StringView(cur_++, 1)};
            case '\'':
            {
                scratch_.clear();
                scratch_ += *(cur_++); // quotes must be included
                for (; end_ - cur_  > 1; ++cur_) {
                    if (*cur_ == '\\' && end_ - cur_ > 1 && kUnescapeMap[(uint8_t)*(cur_ + 1)] != (char)-1) {
                        scratch_ += kUnescapeMap[(uint8_t)*(cur_ + 1)];
                        ++cur_;
                    }
                    else if (*cur_ == '\\' && end_ - cur_ > 1 && *(cur_ + 1) == '\'') {
                        scratch_ += '\'';
                        ++cur_;
                    }
                    else if ('\'' == *cur_) {
                        scratch_ += *(cur_++);
                        return Token{Token::QuotedString, StringView(scratch_)};
                    }
                    else {
                        scratch_ += *cur_;
                    }
                }
                return Token{Token::QuotedString, StringView(scratch_)};
            }
            case '"':
            case '`':
            {
                const auto quote = *cur_;
                ++cur_;
                // Two escape forms are recognised, both quote-specific (e.g.
                // inside a backtick-quoted identifier only backtick escapes
                // apply; a doubled double-quote is treated as two literals):
                //   \q  – backslash followed by the opening quote character
                //   qq  – two consecutive opening quote characters
                scratch_.clear();
                for (; cur_ < end_; ++cur_) {
                    if (*cur_ == '\\' && cur_ + 1 < end_ && *(cur_ + 1) == quote) {
                        scratch_ += quote;
                        ++cur_;
                    } else if (*cur_ == quote) {
                        if (cur_ + 1 < end_ && *(cur_ + 1) == quote) {
                            scratch_ += quote;
                            ++cur_;
                        } else {
                            ++cur_;
                            return Token{Token::QuotedIdentifier, StringView{scratch_}};
                        }
                    } else {
                        scratch_ += *cur_;
                    }
                }
                return Token{Token::Invalid, StringView()};
            }

            default: {
                const char* st = cur_;

                if (*cur_ == '\'') {
                    for (st = ++cur_; cur_ < end_; ++cur_) {
                        if (*cur_ == '\'') {
                            return Token{Token::String, StringView(st, cur_++ - st)};
                        }
                    }

                    return Token{Token::Invalid, StringView()};
                }

                if (isalpha(*cur_) || *cur_ == '_') {
                    for (; cur_ < end_; ++cur_) {
                        if (!isalpha(*cur_) && !isdigit(*cur_) && *cur_ != '_') {
                            break;
                        }
                    }

                    return Token{Token::Name, StringView(st, cur_)};
                }

                if (isdigit(*cur_) || *cur_ == '-') {
                    for (++cur_; cur_ < end_; ++cur_) {
                        if (!isdigit(*cur_)) {
                            break;
                        }
                    }

                    return Token{Token::Number, StringView(st, cur_)};
                }

                return Token{Token::Invalid, StringView()};
            }
        }
    }

    return Token{Token::EOS, StringView()};
}


const TypeAst* ParseTypeName(const std::string& type_name) {
    // Cache for type_name.
    // Usually we won't have too many type names in the cache, so do not try to
    // limit cache size.
    static std::map<std::string, TypeAst> ast_cache;
    static std::mutex lock;

    std::lock_guard<std::mutex> guard(lock);
    auto it = ast_cache.find(type_name);
    if (it != ast_cache.end()) {
        return &it->second;
    }

    TypeAst ast;
    if (!TypeParser(type_name).Parse(&ast)) {
        return nullptr;
    }
    return &ast_cache.emplace(type_name, std::move(ast)).first->second;
}

}
