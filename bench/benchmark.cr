require "json"
require "../src/querious-promql"

private struct BenchResult
  include JSON::Serializable

  getter name : String
  getter iterations : Int32
  getter min_ms : Float64
  getter median_ms : Float64
  getter p95_ms : Float64
  getter ops_per_sec : Float64
  getter items_per_sec : Float64
  getter unit : String

  def initialize(
    @name : String,
    @iterations : Int32,
    @min_ms : Float64,
    @median_ms : Float64,
    @p95_ms : Float64,
    @ops_per_sec : Float64,
    @items_per_sec : Float64,
    @unit : String,
  )
  end
end

private struct BenchReport
  include JSON::Serializable

  getter shard : String
  getter benchmarks : Array(BenchResult)

  def initialize(@shard : String, @benchmarks : Array(BenchResult))
  end
end

private def run_bench(
  name : String,
  items_per_iter : Int64,
  unit : String,
  warmup : Int32 = 2,
  iterations : Int32 = 10,
  &block : -> Nil
) : BenchResult
  warmup.times { block.call }

  samples = Array(Float64).new(iterations)
  iterations.times do
    t0 = Time.instant
    block.call
    samples << (Time.instant - t0).total_milliseconds
  end

  samples.sort!
  min_ms = samples.first
  median_ms = if samples.size.odd?
                samples[samples.size // 2]
              else
                (samples[samples.size // 2 - 1] + samples[samples.size // 2]) / 2.0
              end
  p95_idx = ((samples.size - 1) * 0.95).ceil.to_i
  p95_ms = samples[Math.min(p95_idx, samples.size - 1)]

  ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
  items_per_sec = items_per_iter.to_f64 * ops_per_sec

  BenchResult.new(
    name: name,
    iterations: iterations,
    min_ms: min_ms.round(3),
    median_ms: median_ms.round(3),
    p95_ms: p95_ms.round(3),
    ops_per_sec: ops_per_sec.round(1),
    items_per_sec: items_per_sec.round(1),
    unit: unit,
  )
end

private def print_report(report : BenchReport, json_mode : Bool) : Nil
  if json_mode
    puts report.to_json
    return
  end

  puts "=== #{report.shard} benchmarks ==="
  puts "%-34s %5s %10s %10s %10s %14s %s" % {"benchmark", "iters", "min(ms)", "med(ms)", "p95(ms)", "throughput", "unit"}
  puts "-" * 96
  report.benchmarks.each do |b|
    puts "%-34s %5d %10.3f %10.3f %10.3f %14.1f %s" % {
      b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit,
    }
  end
end

json_mode = ARGV.includes?("--json")
results = [] of BenchResult
sink = 0_i64
pool = Querious::Columnar::MemoryPool.new

# 1. PromQL parser throughput (10k complex queries)
queries = [
  %{sum by (service, region) (rate(http_requests_total{env="prod",status!~"5.."}[5m])) * 60},
  %{histogram_quantile(0.95, sum by (le, service) (rate(http_request_duration_seconds_bucket[5m])))},
  %{topk(5, avg_over_time(cpu_usage{cluster=~"prod-.*"}[15m]) / 100)},
  %{max_over_time(rate(errors_total[1m])[10m:30s]) > 0.05},
]

results << run_bench("promql_parse_4k_queries", 4_000_i64, "queries/s", warmup: 2, iterations: 10) do
  1_000.times do
    queries.each do |q|
      ast = Querious::PromQL::Parser.parse(q)
      sink &+= ast.object_id.to_i64
    end
  end
end

# Build 10k datapoints (50 series x 200 timestamps)
metrics_schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("time_unix_nano", Querious::Columnar::DataType.int64, nullable: false),
  Querious::Columnar::Field.new("service_name", Querious::Columnar::DataType.utf8_view, nullable: false),
  Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
  Querious::Columnar::Field.new("value", Querious::Columnar::DataType.float64, nullable: false),
  Querious::Columnar::Field.new("attributes_json", Querious::Columnar::DataType.utf8_view, nullable: false),
  Querious::Columnar::Field.new("tenant_id", Querious::Columnar::DataType.utf8_view, nullable: false),
])

base_ns = 1_700_000_000_000_000_000_i64
services = ["api", "checkout", "payments", "auth", "search"]
ts_arr = Array(Int64).new(10_000)
svc_arr = Array(String).new(10_000)
name_arr = Array(String).new(10_000)
val_arr = Array(Float64).new(10_000)
attr_arr = Array(String).new(10_000)
tid_arr = Array(String).new(10_000)

50.times do |s_idx|
  svc = services[s_idx % services.size]
  inst = "inst-#{s_idx // services.size}"
  attrs = %({"service":"#{svc}","instance":"#{inst}","env":"prod"})
  200.times do |t_idx|
    ts_arr << base_ns + t_idx.to_i64 * 20_000_000_000_i64
    svc_arr << svc
    name_arr << "http_requests_total"
    val_arr << (t_idx * (10 + (s_idx % 7))).to_f64
    attr_arr << attrs
    tid_arr << "acme"
  end
end

session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
batch = Querious::Columnar::RecordBatch.new(
  metrics_schema,
  [
    Querious::Columnar::Int64Array.from_values(ts_arr, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(svc_arr, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(name_arr, pool: pool),
    Querious::Columnar::Float64Array.from_values(val_arr, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(attr_arr, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(tid_arr, pool: pool),
  ] of Querious::Columnar::ColumnArray,
)
tbl = session.register_batches("otel_metrics", metrics_schema, [batch])

begin
  engine = Querious::PromQL::Engine.new(session)
  planner = Querious::PromQL::LogicalPlanner.new(session)
  start_sec = (base_ns // 1_000_000_000_i64 + 300_i64).to_f64
  end_sec = start_sec + 3600.0

  # 2. PromQL Engine query_range over 1h (10k datapoints, 61 steps)
  results << run_bench("engine_query_range_rate_10k", 10_000_i64, "points/s", warmup: 2, iterations: 10) do
    res = engine.query_range(%{sum by (service) (rate(http_requests_total{env="prod"}[5m]))}, start_sec, end_sec, 60.0, tenant_id: "acme")
    sink &+= res.sum(&.values.size).to_i64
  end

  # 3. LogicalPlanner + Optimizer + Session#collect over 1h (10k datapoints, pushed-down Aggregate)
  results << run_bench("logical_planner_range_agg_10k", 10_000_i64, "points/s", warmup: 2, iterations: 10) do
    plan = planner.plan_range(%{sum by (service) (rate(http_requests_total{env="prod"}[5m]))}, start_sec, end_sec, 60.0, tenant_id: "acme")
    batches = session.collect(plan)
    begin
      batches.each { |b| sink &+= b.row_count.to_i64 }
    ensure
      batches.each(&.release)
    end
  end
ensure
  tbl.release
end

raise "unreachable" if sink == -1_i64
print_report(BenchReport.new("querious-promql", results), json_mode)
