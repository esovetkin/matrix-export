#include <xapian.h>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <stdexcept>
#include <string>

extern "C" {
struct mx_slice {
    const char* data;
    size_t length;
};

using mx_output = void (*)(void*, const char*, size_t);
}

namespace {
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
        emit(error, context, "invalid search syntax");
        return 1;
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

int mx_query(void* db, mx_slice text, const mx_slice* terms, size_t term_count,
             mx_slice lower, mx_slice upper, int order, uint32_t offset, uint32_t limit,
             mx_output output, void* result, mx_output error, void* context) noexcept {
    return guarded(error, context, [&] {
        const auto& reader = *static_cast<Xapian::Database*>(db);
        Xapian::Query query = Xapian::Query::MatchAll;
        if (text.length != 0) {
            Xapian::QueryParser parser;
            parser.set_database(reader);
            parser.set_default_op(Xapian::Query::OP_AND);
            query = parser.parse_query(get(text),
                Xapian::QueryParser::FLAG_PHRASE | Xapian::QueryParser::FLAG_BOOLEAN |
                Xapian::QueryParser::FLAG_CJK_NGRAM);
        }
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
        if (order == 0) search.set_sort_by_value(0, false);
        if (order == 1) search.set_sort_by_value(0, true);
        if (order == 2) search.set_sort_by_relevance_then_value(0, false);
        const auto matches = search.get_mset(offset, limit);
        for (auto doc = matches.begin(); doc != matches.end(); ++doc) {
            emit(output, result, doc.get_document().get_data());
        }
    });
}
}
