// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <hivedb/reader.hpp>
#include <memory>

namespace hivedb::pipeline {
enum class Engine { postgres, duckdb };
using Results = std::vector<std::vector<std::string>>;
struct Event {
  std::uint64_t seq;
  std::int64_t ingress;
  std::optional<std::int64_t> exchange;
  std::uint16_t kind; // 0 tick, 1 FIX, 2 sparse
  std::optional<std::int64_t> value;
  std::string_view payload;
};

// One exclusive connection per sink. A transfer borrows event data only
// during stage(). Its synchronous return is the backpressure boundary.
class Sink {
public:
  virtual ~Sink() = default;
  virtual Engine engine() const noexcept = 0;
  virtual Results sql(const std::string &statement) = 0;
  virtual void begin_rows() = 0;
  virtual void stage(std::span<const Event> batch) = 0;
  virtual void end_rows() = 0;
  virtual void abort() noexcept = 0;
};
struct Options {
  std::uint64_t file_id;
  Digest root;
  std::size_t batch_rows = 8192;
  std::size_t batch_bytes = 16 * 1024 * 1024;
  bool verify_prefix = false;
};
struct Report {
  std::uint64_t through, inserted, batches;
  Digest root;
};
// Exact D02 captures. Commit checkpoint and events in one transaction.
// Use a fresh connection after an uncertain commit, with the original pins.
[[nodiscard]] Report sync(Sink &, const std::filesystem::path &,
                          const Options &);
using Connect = std::unique_ptr<Sink> (*)(const std::filesystem::path &);
int cli(int argc, char **argv, Engine, Connect);
} // namespace hivedb::pipeline
