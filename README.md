# colonnade-promql

Pure-Crystal **PromQL** parser, relational `LogicalPlanner` / `ExecutionPlan`, vectorized $O(S + T)$ sliding-window evaluator, and Prometheus/Grafana HTTP API handler for the [Colonnade](https://github.com/colonnade-cr/colonnade) query engine ecosystem.

## Features

- **Full PromQL Parser (`Colonnade::PromQL::Parser`):** Vector & matrix selectors (`=`, `!=`, `=~`, `!~`), subqueries (`[range:step]`), `offset` and `@` modifiers, range & instant functions (`rate`, `irate`, `increase`, `delta`, `avg_over_time`, `histogram_quantile`, `predict_linear`, `absent`, math/clamp/sort), aggregations (`sum`, `avg`, `min`, `max`, `count`, `stddev`, `stdvar`, `topk`, `bottomk`, `quantile`, `group` with `by`/`without`), binary arithmetic/comparisons (`bool`, `on`/`ignoring`, `group_left`/`group_right`), and set operators (`and`/`or`/`unless`).
- **Schema-Agnostic (`MetricTableSchema`):** Defaults to OpenTelemetry `otel_metrics` columns while supporting any custom metric table schema (custom column names, direct label columns, and second/millisecond/microsecond/nanosecond timestamps).
- **Relational `LogicalPlanner`:** Compiles PromQL queries into genuine `Colonnade::LogicalPlan` / `ExecutionPlan` trees (`TableScan` + `Filter` + `Projection` + pushed-down `Aggregate` / `Sort` / `Limit` + `PromEvalExec`) compatible with `LogicalPlan#explain`, `Colonnade::LogicalOptimizer`, and `Session#collect`.
- **Direct Execution (`Engine`) & Prometheus/Grafana HTTP API (`HttpApiHandler`):** Evaluates instant and range queries directly (`Engine#query_instant`, `Engine#query_range`) and provides a drop-in HTTP handler for `/api/v1/query`, `/api/v1/query_range`, `/api/v1/labels`, `/api/v1/label/:name/values`, `/api/v1/series`, and `/api/v1/metadata`.

## Architecture / Built On

`colonnade-promql` wraps the standalone [`Qard/promql.cr`](https://github.com/Qard/promql.cr) shard for PromQL lexing, parsing, duration parsing, and AST nodes (`Parser`, `Expr`, `VectorSelector`, `MatrixSelector`, `SubqueryExpr`, `CallExpr`, `AggregateExpr`, `BinaryExpr`, `Matcher`, etc., re-exported as `::PromQL::*` aliases under `Colonnade::PromQL`). On top of `promql.cr`, `colonnade-promql` adds the Colonnade execution stack:

- `Colonnade::PromQL::MetricTableSchema` & `Colonnade::PromQL::SeriesIndex` — schema-agnostic table mapping and optional inverted series index abstraction
- `Colonnade::PromQL::Evaluator` & `Colonnade::PromQL::Engine` — single-scan selector prefetching and $O(S + T)$ sliding-window instant/range evaluation with tenant isolation
- `Colonnade::PromQL::LogicalPlanner`, `PromEvalPlan`, & `PromEvalExec` — compiles PromQL into optimizable `Colonnade::LogicalPlan` / `ExecutionPlan` trees
- `Colonnade::PromQL::HttpApiHandler` — Prometheus/Grafana `/api/v1/*` HTTP endpoint handler

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade-promql:
    github: colonnade-cr/promql
    branch: main
```

No external native libraries beyond `colonnade-engine` prerequisites are required.

## Usage

```crystal
require "colonnade-promql"

# 1. Create a Colonnade session and register an `otel_metrics` table
schema = Arrow::Schema.new([
  Arrow::Field.new("time_unix_nano", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("service_name", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("value", Arrow::DataType.float64, nullable: false),
  Arrow::Field.new("attributes_json", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("tenant_id", Arrow::DataType.utf8_view, nullable: false),
])

base_sec = 1_700_000_000_i64
base_ns = base_sec * 1_000_000_000_i64
eval_time_sec = (base_sec + 60_i64).to_f64

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([base_ns, base_ns + 60_000_000_000_i64]),
  Arrow::Utf8ViewArray.from_values(["api", "api"]),
  Arrow::Utf8ViewArray.from_values(["http_requests_total", "http_requests_total"]),
  Arrow::Float64Array.from_values([100.0, 220.0]),
  Arrow::Utf8ViewArray.from_values([%({"env":"prod"}), %({"env":"prod"})]),
  Arrow::Utf8ViewArray.from_values(["acme", "acme"]),
] of Arrow::ColumnArray)

session = Colonnade::Session.new
table = session.register_batches("otel_metrics", schema, [batch])

begin
  # 2. Compile and execute a PromQL query through Colonnade's relational planner
  planner = Colonnade::PromQL::LogicalPlanner.new(session)
  plan = planner.plan(%{sum by (service_name) (rate(http_requests_total[5m])) * 60}, eval_time_sec)
  puts plan.explain

  batches = session.collect(plan)
  begin
    batches.each { |b| puts "rows=#{b.row_count}" }
  ensure
    batches.each(&.release)
  end
ensure
  table.release
end
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT
