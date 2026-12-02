#include <xapian.h>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

extern "C" {
struct mx_slice {
    const char* data;
    size_t length;
};

using mx_output = void (*)(void*, const char*, size_t);
}

namespace {
struct WildcardTooBroad {};
struct UnsupportedNgramWildcard {};

constexpr unsigned prefix_flags =
    Xapian::QueryParser::FLAG_CJK_NGRAM | Xapian::QueryParser::FLAG_WILDCARD;

std::string get(mx_slice input) {
    if (input.length != 0 && input.data == nullptr) throw std::invalid_argument("null input");
    return input.length == 0 ? std::string() : std::string(input.data, input.length);
}

void emit(mx_output output, void* context, const std::string& value) {
    output(context, value.data(), value.size());
}

template <class Operation>
int guarded(mx_output error, void* context, Operation operation) noexcept {
    try {
        operation();
        return 0;
    } catch (const Xapian::DatabaseModifiedError&) {
        return 2;
    } catch (const Xapian::QueryParserError&) {
        return 3;
    } catch (const WildcardTooBroad&) {
        return 4;
    } catch (const UnsupportedNgramWildcard&) {
        return 5;
    } catch (const Xapian::Error& failure) {
        error(context, failure.get_type(), std::char_traits<char>::length(failure.get_type()));
        return 1;
    } catch (const std::exception&) {
        emit(error, context, "native operation failed");
        return 1;
    } catch (...) {
        emit(error, context, "unknown native error");
        return 1;
    }
}

void validate_ngram_wildcards(std::string_view body) {
    Xapian::QueryParser probe;
    bool quoted = false;
    unsigned previous = 0;
    for (Xapian::Utf8Iterator it(body.data(), body.size()), end; it != end; ++it) {
        const auto ch = *it;
        if (ch == '"' || ch == 0x201c || ch == 0x201d) {
            quoted = !quoted;
        } else if (ch == '*' && !quoted && previous >= 128 &&
                   Xapian::Unicode::is_wordchar(previous)) {
            // Let the linked Xapian version determine which scripts use n-grams.
            std::string term;
            Xapian::Unicode::append_utf8(term, previous);
            term += '*';
            if (probe.parse_query(term, prefix_flags).get_type() != Xapian::Query::OP_WILDCARD) {
                throw UnsupportedNgramWildcard{};
            }
        }
        previous = ch;
    }
}

Xapian::Query expand_wildcards(const Xapian::Database& db,
                              const Xapian::Query& query, size_t& remaining, bool& changed) {
    if (query.get_type() == Xapian::Query::OP_WILDCARD) {
        changed = true;
        // Xapian exposes the parser's normalized prefix in the wildcard leaf
        // description. Check its format before using it as a dictionary key.
        constexpr std::string_view head = "Query(WILDCARD SYNONYM ";
        const auto description = query.get_description();
        if (description.compare(0, head.size(), head) != 0 ||
            description.size() <= head.size() + 1 || description.back() != ')') {
            throw std::runtime_error("unexpected Xapian wildcard leaf");
        }
        const auto prefix = description.substr(head.size(), description.size() - head.size() - 1);
        std::vector<Xapian::Query> terms;
        for (auto term = db.allterms_begin(prefix); term != db.allterms_end(prefix); ++term) {
            if (remaining == 0) throw WildcardTooBroad{};
            --remaining;
            terms.emplace_back(*term);
        }
        return Xapian::Query(Xapian::Query::OP_SYNONYM, terms.begin(), terms.end());
    }

    const auto count = query.get_num_subqueries();
    if (count == 0) return query;
    std::vector<Xapian::Query> children;
    children.reserve(count);
    bool children_changed = false;
    for (size_t i = 0; i < count; ++i) {
        children.push_back(expand_wildcards(db, query.get_subquery(i), remaining, children_changed));
    }
    if (!children_changed) return query;
    changed = true;
    switch (query.get_type()) {
        case Xapian::Query::OP_AND:
        case Xapian::Query::OP_OR:
        case Xapian::Query::OP_AND_NOT:
        case Xapian::Query::OP_XOR:
            return Xapian::Query(query.get_type(), children.begin(), children.end());
        default:
            throw Xapian::QueryParserError("wildcards require standalone body terms");
    }
}
}

extern "C" {
int mx_open(mx_slice path, int mode, void** out, mx_output error, void* context) noexcept {
    return guarded(error, context, [&] {
        if (mode == 0) {
            *out = new Xapian::Database(get(path));
        } else {
            const int flags = mode == 1 ? Xapian::DB_OPEN : Xapian::DB_CREATE;
            *out = new Xapian::WritableDatabase(get(path), flags);
        }
    });
}

void mx_close(void* db, bool writable) noexcept {
    if (writable) {
        delete static_cast<Xapian::WritableDatabase*>(db);
    } else {
        delete static_cast<Xapian::Database*>(db);
    }
}

int mx_transaction(void* db, int action, mx_output error, void* context) noexcept {
    return guarded(error, context, [&] {
        auto& writer = *static_cast<Xapian::WritableDatabase*>(db);
        if (action == 0) writer.begin_transaction(true);
        if (action == 1) writer.commit_transaction();
        if (action == 2) writer.cancel_transaction();
    });
}

int mx_set_metadata(void* db, mx_slice key, mx_slice value, mx_output error, void* context) noexcept {
    return guarded(error, context, [&] {
        static_cast<Xapian::WritableDatabase*>(db)->set_metadata(get(key), get(value));
    });
}

int mx_read(void* db, bool writable, mx_slice key, uint64_t* revision, uint64_t* count,
            mx_output output, void* result, mx_output error, void* context) noexcept {
    return guarded(error, context, [&] {
        const auto& reader = writable ? *static_cast<Xapian::WritableDatabase*>(db)
                                      : *static_cast<Xapian::Database*>(db);
        *revision = reader.get_revision();
        *count = reader.get_doccount();
        emit(output, result, reader.get_metadata(get(key)));
    });
}

int mx_term_count(void* db, mx_slice term, uint64_t* count,
                  mx_output error, void* context) noexcept {
    return guarded(error, context, [&] {
        *count = static_cast<Xapian::Database*>(db)->get_termfreq(get(term));
    });
}

int mx_mutate(void* db, const mx_slice* terms, size_t count, mx_slice sort,
              mx_slice body, mx_slice data, mx_output error, void* context) noexcept {
    return guarded(error, context, [&] {
        auto& writer = *static_cast<Xapian::WritableDatabase*>(db);
        if (count == 0 || terms == nullptr) throw std::invalid_argument("missing document key");
        const auto unique_term = get(terms[0]);
        if (count == 1) {
            writer.delete_document(unique_term);
            return;
        }
        Xapian::Document doc;
        for (size_t i = 0; i < count; ++i) doc.add_boolean_term(get(terms[i]));
        doc.add_value(0, get(sort));
        doc.set_data(get(data));
        Xapian::TermGenerator generator;
        generator.set_document(doc);
        generator.set_flags(Xapian::TermGenerator::FLAG_CJK_NGRAM);
        generator.index_text(get(body));
        writer.replace_document(unique_term, doc);
    });
}

int mx_prepare_query(void* db, mx_slice text, size_t max_expansion, void** out,
                     mx_output error, void* context) noexcept {
    return guarded(error, context, [&] {
        const auto& reader = *static_cast<Xapian::Database*>(db);
        Xapian::QueryParser parser;
        parser.set_database(reader);
        parser.set_default_op(Xapian::Query::OP_AND);
        const auto body = get(text);
        const bool has_asterisk = body.find('*') != std::string::npos;
        if (has_asterisk) validate_ngram_wildcards(body);
        auto query = parser.parse_query(body,
            Xapian::QueryParser::FLAG_PHRASE | Xapian::QueryParser::FLAG_BOOLEAN |
            Xapian::QueryParser::FLAG_BOOLEAN_ANY_CASE | prefix_flags);
        if (out != nullptr) {
            if (has_asterisk) {
                bool changed = false;
                query = expand_wildcards(reader, query, max_expansion, changed);
            }
            *out = new Xapian::Query(std::move(query));
        }
    });
}

void mx_close_query(void* query) noexcept {
    delete static_cast<Xapian::Query*>(query);
}

int mx_term_documents(void* db, mx_slice term, mx_slice kind, uint32_t after,
                      uint32_t limit, uint32_t* last, mx_output output, void* result,
                      mx_output error, void* context) noexcept {
    return guarded(error, context, [&] {
        const auto& reader = *static_cast<Xapian::Database*>(db);
        auto posting = reader.postlist_begin(get(term));
        const auto end = reader.postlist_end(get(term));
        auto required = reader.postlist_begin(get(kind));
        const auto required_end = reader.postlist_end(get(kind));
        *last = after;
        if (after == UINT32_MAX || posting == end || required == required_end) return;
        posting.skip_to(after + 1);
        for (uint32_t count = 0; posting != end && count < limit; ++posting) {
            const auto id = *posting;
            required.skip_to(id);
            if (required == required_end) break;
            if (*required != id) continue;
            emit(output, result, reader.get_document(id).get_data());
            *last = id;
            ++count;
        }
    });
}

int mx_query(void* db, const void* prepared, const mx_slice* terms, size_t term_count,
             mx_slice lower, mx_slice upper, int order, uint32_t offset, uint32_t limit,
             mx_output output, void* result, mx_output error, void* context) noexcept {
    return guarded(error, context, [&] {
        const auto& reader = *static_cast<Xapian::Database*>(db);
        Xapian::Query query = prepared == nullptr
            ? Xapian::Query::MatchAll : *static_cast<const Xapian::Query*>(prepared);
        for (size_t i = 0; i < term_count; ++i) {
            query = Xapian::Query(Xapian::Query::OP_FILTER, query, Xapian::Query(get(terms[i])));
        }
        if (lower.length != 0) {
            query = Xapian::Query(Xapian::Query::OP_FILTER, query,
                Xapian::Query(Xapian::Query::OP_VALUE_GE, 0, get(lower)));
        }
        if (upper.length != 0) {
            query = Xapian::Query(Xapian::Query::OP_FILTER, query,
                Xapian::Query(Xapian::Query::OP_VALUE_LE, 0, get(upper)));
        }
        Xapian::Enquire search(reader);
        search.set_query(query);
        search.set_sort_by_value(0, order == 1);
        const auto matches = search.get_mset(offset, limit);
        for (auto doc = matches.begin(); doc != matches.end(); ++doc) {
            emit(output, result, doc.get_document().get_data());
        }
    });
}
}
