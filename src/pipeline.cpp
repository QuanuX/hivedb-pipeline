// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#include <algorithm>
#include <charconv>
#include <hivedb/arrow.hpp>
#include <hivedb/closed_snapshot.hpp>
#include <hivedb/pipeline.hpp>
#include <iostream>
#include <span>
#include <utility>

namespace hivedb::pipeline {
namespace {
using namespace std::string_literals;
using U = std::uint64_t;
using Text = std::string_view;

void require(bool ok, const char *why, Errc code = Errc::invalid_input) {
  if (!ok)
    throw Error(code, why);
}
U number(Text in) {
  U n = 0;
  const auto [p, ec] = std::from_chars(in.begin(), in.end(), n);
  require(ec == std::errc{} && p == in.end(), "invalid unsigned number");
  return n;
}
std::string scalar(Sink &db, const std::string &sql) {
  auto rows = db.sql(sql);
  require(rows.size() == 1 && rows[0].size() == 1, "invalid destination result",
          Errc::conflict);
  return rows[0][0];
}
constexpr auto events = "hivedb_pipe_v1.events";
constexpr auto heads = "hivedb_pipe_v1.heads";
constexpr auto fields =
    "arrival_seq BIGINT NOT NULL, ingress_ns BIGINT NOT NULL,"
    " exchange_ns BIGINT, kind SMALLINT NOT NULL, tick_value BIGINT, payload ";
constexpr auto cols =
    "arrival_seq,ingress_ns,exchange_ns,kind,tick_value,payload";

void prepare(Sink &db) {
  const bool pg = db.engine() == Engine::postgres;
  if (pg)
    db.sql("SET LOCAL search_path = pg_catalog,pg_temp");
  db.sql("CREATE SCHEMA IF NOT EXISTS hivedb_pipe_v1");
  db.sql("CREATE TABLE IF NOT EXISTS "s + heads +
         "(capture VARCHAR PRIMARY KEY, generation BIGINT NOT NULL, root "
         "VARCHAR NOT NULL,"
         " last_seq BIGINT NOT NULL, form VARCHAR NOT NULL)");
  if (pg)
    db.sql("LOCK TABLE hivedb_pipe_v1.heads IN SHARE ROW EXCLUSIVE MODE");
  const auto layout = std::string(fields) + (pg ? "BYTEA" : "BLOB");
  db.sql(
      "CREATE TABLE IF NOT EXISTS "s + events + "(capture VARCHAR NOT NULL," +
      layout +
      ", PRIMARY KEY(capture,arrival_seq), CHECK(arrival_seq>0),"
      " CHECK((kind=0 AND tick_value IS NOT NULL AND exchange_ns IS NOT NULL "
      "AND payload IS NULL)"
      " OR (kind IN (1,2) AND tick_value IS NULL AND payload IS NOT NULL)))");
  db.sql("CREATE TEMP TABLE hive_pipe_stage(" + layout + ")");
}

// All literal values come exclusively from typed integers, fixed tags or
// canonical hexadecimal digests. No path, connection setting or payload is SQL.
struct Capture {
  const Snapshot &s;
  const RecordSnapshot *records;
  std::string key, form;
  U count;
  Capture(const Snapshot &snapshot, const RecordSnapshot *r)
      : s(snapshot), records(r),
        key("'" + std::to_string(s.stream()) + ":" + std::to_string(s.epoch()) +
            ":" + std::to_string(s.file_id()) + "'"),
        form(r ? "records" : "ticks"), count(r ? r->size() : s.rows().size()) {}
  U checkpoint(Sink &db) const {
    auto rows = db.sql("SELECT generation,root,last_seq,form FROM "s + heads +
                       " WHERE capture=" + key);
    U last = 0;
    if (!rows.empty()) {
      require(rows.size() == 1 && rows[0].size() == 4, "invalid checkpoint",
              Errc::conflict);
      const auto &r = rows[0];
      const auto gen = number(r[0]);
      last = number(r[2]);
      require(r[3] == form && gen > 0 && gen <= s.receipts().size() &&
                  last <= count,
              "wrong capture type or source behind checkpoint", Errc::conflict);
      const auto &receipt = s.receipts()[gen - 1];
      require(receipt.generation == gen && r[1] == hex(receipt.root),
              "checkpoint is not a verified ancestor", Errc::conflict);
      auto actual = receipt.last_seq;
      if (records) {
        const auto logical = records->resolve(receipt.request_id);
        require(logical.has_value(), "missing record receipt", Errc::corrupt);
        actual = logical->last_seq;
      }
      require(actual == last, "checkpoint range mismatch", Errc::conflict);
    }
    auto range = db.sql("SELECT count(*),coalesce(max(arrival_seq),0) FROM "s +
                        events + " WHERE capture=" + key);
    require(range.size() == 1 && range[0].size() == 2 &&
                number(range[0][0]) == last && number(range[0][1]) == last,
            "destination sequence mismatch", Errc::conflict);
    return last;
  }
};

// Stage only the suffix on a normal sync. Prefix verification also stages
// the prior rows so the destination can compare them before its checkpoint moves.
U stage_rows(Sink &db, const Capture &c, const Options &opt, U skip) {
  U delivered = skip, batches = 0;
  std::vector<Event> buffer;
  buffer.reserve(opt.batch_rows);
  db.begin_rows();
  auto push = [&](const Event &e) {
    if (e.seq <= skip)
      return;
    require(e.seq == delivered + 1, "non-contiguous source", Errc::corrupt);
    buffer.push_back(e);
    ++delivered;
  };
  auto flush = [&] {
    if (buffer.empty())
      return;
    db.stage(buffer);
    ++batches;
    buffer.clear();
  };
  if (c.records) {
    columnar::for_each_batch(
        *c.records,
        [&](const auto &batch) {
          columnar::for_each_record(*batch, [&](U i, const Record &r) {
            push({i,
                  r.ingress_ns,
                  r.exchange_ns,
                  static_cast<std::uint16_t>(r.kind),
                  {},
                  r.payload});
          });
          // Payload views borrow storage from this Arrow batch.
          flush();
        },
        opt.batch_rows, opt.batch_bytes);
  } else {
    auto rest = c.s.rows().subspan(static_cast<std::size_t>(skip));
    while (!rest.empty()) {
      const auto n = std::min(rest.size(), opt.batch_rows);
      auto batch = columnar::to_arrow(rest.first(n));
      for (const auto &row : columnar::from_arrow(*batch))
        push({row.arrival_seq,
              row.ingress_ns,
              row.exchange_ns,
              0,
              row.value,
              {}});
      flush();
      rest = rest.subspan(n);
    }
  }
  db.end_rows();
  require(delivered == c.count &&
              number(scalar(db, "SELECT count(*) FROM hive_pipe_stage")) ==
                  c.count - skip,
          "incomplete destination batch", Errc::conflict);
  return batches;
}

Report transfer(Sink &db, const Capture &c, const Options &opt) {
  const auto &s = c.s;
  require(s.version() == 2 && !s.degraded() && s.generation() > 0 &&
              s.receipts().size() == s.generation(),
          "expected a nonempty D02 capture");
  const auto filter = " WHERE capture=" + c.key;
  db.sql("BEGIN");
  try {
    prepare(db);
    const auto last = c.checkpoint(db);
    const auto skip = opt.verify_prefix ? 0 : last;
    const auto batches = stage_rows(db, c, opt, skip);
    const auto bound = std::to_string(last);
    if (opt.verify_prefix && last) {
      auto diff = "SELECT count(*) FROM (SELECT "s + cols +
                  " FROM hive_pipe_stage WHERE arrival_seq<=" + bound +
                  " EXCEPT SELECT " + cols + " FROM " + events + filter +
                  ") AS mismatch";
      require(scalar(db, diff) == "0", "destination prefix changed",
              Errc::conflict);
    }
    // Publish events and their head in the same transaction. A retry after an
    // uncertain commit can then distinguish a new suffix from an existing one.
    if (last < c.count) {
      db.sql("INSERT INTO "s + events + " SELECT " + c.key + "," + cols +
             " FROM hive_pipe_stage WHERE arrival_seq>" + bound +
             " ORDER BY arrival_seq");
      require(number(scalar(db, "SELECT count(*) FROM "s + events + filter)) ==
                  c.count,
              "incomplete destination", Errc::conflict);
      if (last)
        db.sql("DELETE FROM "s + heads + filter);
      db.sql("INSERT INTO "s + heads + " VALUES (" + c.key + "," +
             std::to_string(s.generation()) + ",'" + hex(s.root()) + "'," +
             std::to_string(c.count) + ",'" + c.form + "')");
    }
    db.sql("DROP TABLE hive_pipe_stage");
    try {
      db.sql("COMMIT");
    } catch (...) {
      throw Error(Errc::outcome_unknown,
                  "commit response missing or failed; reconcile with identical "
                  "source pins");
    }
    return {c.count, c.count - last, batches, s.root()};
  } catch (...) {
    db.abort();
    throw;
  }
}
} // namespace

Report sync(Sink &db, const std::filesystem::path &path, const Options &opt) {
  require(opt.file_id && opt.batch_rows && opt.batch_rows <= max_batch_rows &&
              opt.batch_bytes >= 56 &&
              opt.batch_bytes <= max_record_batch_bytes,
          "invalid transfer limits");
  OpenOptions pins;
  pins.expected_file_id = opt.file_id;
  pins.expected_root = opt.root;
  if (std::filesystem::is_directory(path)) {
    const auto verified =
        plugins::open_closed_snapshot(path / "manifest.hive", pins);
    RecordSnapshot records(path, pins);
    return transfer(db, Capture(verified, &records), opt);
  }
  const auto snapshot = plugins::open_closed_snapshot(path, pins);
  const auto rows = snapshot.rows();
  require(rows.empty() || rows.front().ingress_ns != 0x3152445245564948 ||
              rows.size() != 2 * snapshot.generation(),
          "supply the record directory instead of the manifest");
  return transfer(db, Capture(snapshot, nullptr), opt);
}

int cli(int argc, char **argv, Engine engine, Connect connect) try {
  bool duck = engine == Engine::duckdb;
  int start = duck ? 5 : 4;
  if (argc < start) {
    std::cerr << (duck ? "hive-duckdb SOURCE FILE_ID ROOT DB_PATH"
                       : "hive-postgres SOURCE FILE_ID ROOT")
              << " [--verify-prefix] [--batch-rows N] [--batch-bytes N]\n";
    return 2;
  }
  Options opt{number(argv[2]), parse_digest(argv[3])};
  std::span<char *> args(argv + start, static_cast<std::size_t>(argc - start));
  while (!args.empty()) {
    const Text flag = args.front();
    args = args.subspan(1);
    if (flag == "--verify-prefix") {
      opt.verify_prefix = true;
      continue;
    }
    require((flag == "--batch-rows" || flag == "--batch-bytes") && !args.empty(),
            "unknown or incomplete option");
    const auto limit = number(args.front());
    require(std::in_range<std::size_t>(limit), "transfer limit out of range");
    auto &target = flag == "--batch-rows" ? opt.batch_rows : opt.batch_bytes;
    target = static_cast<std::size_t>(limit);
    args = args.subspan(1);
  }
  auto db = connect(duck ? argv[4] : "");
  auto result = sync(*db, argv[1], opt);
  std::cout << "through=" << result.through << " inserted=" << result.inserted
            << " batches=" << result.batches << " root=" << hex(result.root)
            << '\n';
  return 0;
} catch (const std::exception &error) {
  std::cerr << "HiveDB pipeline: " << error.what() << '\n';
  return 1;
}
} // namespace hivedb::pipeline
