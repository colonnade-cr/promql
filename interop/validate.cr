require "file_utils"
require "json"
require "../src/colonnade-promql"

# Self-contained external validation suite for colonnade-promql:
# Validates Colonnade::PromQL::Parser against Rust promql-parser 0.11 across
# 63 valid & intentionally invalid PromQL queries (0 parse ok/fail mismatches,
# 0 AST kind mismatches).
#
# Run from shards/colonnade-promql:
#   crystal run -Dexecution_context interop/validate.cr

RS_DIR = File.join(__DIR__, "rs")
RS_BIN = File.join(RS_DIR, "target", "release", "promql_interop_rs")

def run_cmd(cmd : String, args : Array(String), chdir : String? = nil) : {Int32, String, String}
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run(cmd, args, output: out_io, error: err_io, chdir: chdir)
  {status.exit_code, out_io.to_s, err_io.to_s}
end

def ensure_rust_helper! : String
  needs_build = !File.exists?(RS_BIN)
  unless needs_build
    bin_mtime = File.info(RS_BIN).modification_time
    [File.join(RS_DIR, "Cargo.toml"), File.join(RS_DIR, "src", "main.rs")].each do |src|
      if File.exists?(src) && File.info(src).modification_time > bin_mtime
        needs_build = true
        break
      end
    end
  end

  if needs_build
    puts "  · Building Rust validator (cargo build --release in #{RS_DIR})..."
    STDOUT.flush
    code, out_s, err_s = run_cmd("cargo", ["build", "--release"], chdir: RS_DIR)
    raise "cargo build --release failed (exit=#{code}):\n#{err_s}\n#{out_s}" unless code == 0
  end
  RS_BIN
end

def crystal_promql_expr_kind(expr : Colonnade::PromQL::Expr) : String
  case expr
  when Colonnade::PromQL::AggregateExpr  then "aggregate"
  when Colonnade::PromQL::UnaryExpr      then "unary"
  when Colonnade::PromQL::BinaryExpr     then "binary"
  when Colonnade::PromQL::SubqueryExpr   then "subquery"
  when Colonnade::PromQL::NumberLit      then "number"
  when Colonnade::PromQL::StringLit      then "string"
  when Colonnade::PromQL::VectorSelector then "vector_selector"
  when Colonnade::PromQL::MatrixSelector then "matrix_selector"
  when Colonnade::PromQL::CallExpr       then "call"
  else                                        "unknown"
  end
end

puts "========================================================================"
puts "colonnade-promql External Interop Validation vs. Rust promql-parser 0.11"
puts "========================================================================"

t0 = Time.instant
work_dir = File.tempname("colonnade_promql_interop")
Dir.mkdir_p(work_dir)

begin
  rust_bin = ensure_rust_helper!

  queries = [
    # Selectors & matchers
    %(up),
    %(http_requests_total{job="api",method="GET"}),
    %(http_requests_total{status!="200",path=~"/api/v[12]/.*",env!~"dev|staging"}),
    %({__name__=~"http_.*",job="gateway"}),
    %(node_cpu_seconds_total{mode="idle",cpu="0"}),
    # Range vectors & time modifiers (offset / @)
    %(http_requests_total[5m]),
    %(http_requests_total{job="api"}[1h30m]),
    %(http_requests_total offset 5m),
    %(http_requests_total offset -5m),
    %(http_requests_total{job="api"}[5m] offset 10m),
    %(http_requests_total @ 1700000000),
    %(http_requests_total @ start()),
    %(http_requests_total @ end()),
    %(http_requests_total[5m] @ 1700000000 offset 2m),
    # Subqueries
    %(rate(http_requests_total[5m])[30m:1m]),
    %(max_over_time(rate(http_requests_total[1m])[10m:30s])),
    %(avg_over_time(up[1h:5m] offset 5m)),
    %(rate(http_requests_total[5m])[1h:]),
    # Range & instant functions
    %(rate(http_requests_total{job="api"}[5m])),
    %(irate(http_requests_total[2m])),
    %(increase(http_requests_total[1h])),
    %(delta(cpu_temp_celsius[15m])),
    %(deriv(disk_free_bytes[1h])),
    %(avg_over_time(node_load1[5m])),
    %(quantile_over_time(0.95, request_duration_seconds[10m])),
    %(histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket[5m])))),
    %(histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket[5m])) by (le, service))),
    %(clamp(node_memory_usage, 0, 100)),
    %(round(avg(node_load1), 0.1)),
    %(absent(up{job="missing"})),
    %(time()),
    # Aggregations
    %(sum(http_requests_total)),
    %(sum by (job, instance) (http_requests_total)),
    %(sum(http_requests_total) by (job, instance)),
    %(avg without (instance, pod) (http_requests_total)),
    %(min by (region) (latency_ms)),
    %(max without (host) (latency_ms)),
    %(count by (service) (up)),
    %(stddev(latency_ms)),
    %(stdvar(latency_ms)),
    %(topk(5, rate(http_requests_total[5m]))),
    %(bottomk(3, node_memory_free_bytes)),
    %(quantile(0.9, request_latency_seconds)),
    # Binary ops, comparisons, vector matching (on / ignoring / group_left / group_right / bool)
    %(http_errors_total / http_requests_total),
    %(rate(http_errors_total[5m]) / rate(http_requests_total[5m]) * 100),
    %(http_requests_total + 10 - 2 * 3 ^ 2),
    %(http_requests_total > 100),
    %(http_requests_total == bool 0),
    %(method_code:http_errors:rate5m / ignoring(code) group_left method:http_requests:rate5m),
    %(http_requests_total * on(instance) group_left(role) node_role_info),
    %(node_role_info * on(instance) group_right(job) http_requests_total),
    %(up{job="a"} and up{job="b"}),
    %(up{job="a"} or up{job="b"}),
    %(up{job="a"} unless up{job="b"}),
    # Literals & unary
    %(42.5),
    %(-http_requests_total),
    %(Inf),
    %(NaN),
    # 5 intentionally invalid queries
    %|sum(|,
    %|http_requests_total{job=}|,
    %|rate(http_requests_total[5x])|,
    %|1 + * 2|,
    %|http_requests_total[5m][10m]|,
  ]

  raise "Expected 63 PromQL corpus queries, got #{queries.size}" unless queries.size == 63

  queries_path = File.join(work_dir, "promql_queries.json")
  File.write(queries_path, queries.to_json)

  code, out_s, err_s = run_cmd(rust_bin, [queries_path])
  raise "promql_interop_rs failed (exit=#{code}): #{err_s}" unless code == 0

  rust_results = JSON.parse(out_s).as_a
  raise "Rust result count mismatch: expected #{queries.size}, got #{rust_results.size}" unless rust_results.size == queries.size

  parse_mismatches = [] of String
  kind_mismatches = [] of String
  valid_count = 0
  invalid_count = 0

  rust_results.each_with_index do |r, idx|
    q = r["query"].as_s
    rust_ok = r["ok"].as_bool
    rust_kind = r["expr_kind"]?.try(&.as_s?)
    rust_err = r["error"]?.try(&.as_s?)

    crystal_ok = false
    crystal_kind : String? = nil
    crystal_err : String? = nil
    begin
      ast = Colonnade::PromQL::Parser.parse(q)
      crystal_ok = true
      crystal_kind = crystal_promql_expr_kind(ast)
    rescue ex
      crystal_ok = false
      crystal_err = ex.message
    end

    if rust_ok
      valid_count += 1
    else
      invalid_count += 1
    end

    if crystal_ok != rust_ok
      parse_mismatches << "[##{idx}] #{q.inspect}: rust_ok=#{rust_ok} (#{rust_kind || rust_err}) vs crystal_ok=#{crystal_ok} (#{crystal_kind || crystal_err})"
    elsif rust_ok && crystal_kind != rust_kind
      kind_mismatches << "[##{idx}] #{q.inspect}: rust_kind=#{rust_kind.inspect} vs crystal_kind=#{crystal_kind.inspect}"
    end
  end

  puts "  · Evaluated #{queries.size} PromQL queries (Rust valid=#{valid_count}, invalid=#{invalid_count})"
  puts "  · Parse ok/fail mismatches: #{parse_mismatches.size}; AST kind mismatches: #{kind_mismatches.size}"
  parse_mismatches.each { |m| puts "  · PARSE MISMATCH: #{m}" }
  kind_mismatches.each { |m| puts "  · KIND MISMATCH: #{m}" }

  if !parse_mismatches.empty? || !kind_mismatches.empty?
    raise "PromQL parity mismatches: #{parse_mismatches.size} parse mismatch(es), #{kind_mismatches.size} AST kind mismatch(es)"
  end

  elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
  puts "=> PASS colonnade-promql (#{queries.size} queries, 0 mismatches, #{elapsed_ms}ms)"
rescue ex
  puts "=> FAIL colonnade-promql: #{ex.class}: #{ex.message}"
  exit 1
ensure
  FileUtils.rm_rf(work_dir)
end
