# querious-promql

Pure-Crystal **PromQL** parser, relational `LogicalPlanner` / `ExecutionPlan`, vectorized $O(S + T)$ sliding-window evaluator, and Prometheus/Grafana HTTP API handler for the [Querious](https://github.com/querious-cr/querious) query engine ecosystem.

## Features

- **Full PromQL Parser (`Querious::PromQL::Parser`)**: Vector & matrix selectors (`=`, `!=`, `=~`, `!~`), subqueries (`[range:step]`), `offset` and `@` modifiers, range & instant functions (`rate`, `irate`, `increase`, `delta`, `avg_over_time`, `histogram_quantile`, `predict_linear`, `absent`, math/clamp/sort), aggregations (`sum`, `avg`, `min`, `max`, `count`, `stddev`, `stdvar`, `topk`, `bottomk`, `quantile`, `group` with `by`/`without`), binary arithmetic/comparisons (`bool`, `on`/`ignoring`, `group_left`/`group_right`), and set operators (`and`/`or`/`unless`).
- **Schema-Agnostic (`MetricTableSchema`)**: Defaults to OpenTelemetry `otel_metrics` columns while supporting any custom metric table schema (custom column names, direct label columns, and second/millisecond/microsecond/nanosecond timestamps).
- **Relational `LogicalPlanner`**: Compiles PromQL queries into genuine `Querious::LogicalPlan` / `ExecutionPlan` trees (`TableScan` + `Filter` + `Projection` + pushed-down `Aggregate` / `Sort` / `Limit` + `PromEvalExec`) compatible with `LogicalPlan#explain`, `Querious::LogicalOptimizer`, and `Session#collect`.
- **Prometheus/Grafana HTTP API (`HttpApiHandler`)**: Drop-in handler for `/api/v1/query`, `/api/v1/query_range`, `/api/v1/labels`, `/api/v1/label/:name/values`, `/api/v1/series`, and `/api/v1/metadata`.

## Usage

```crystal
require "querious-promql"

planner = Querious::PromQL::LogicalPlanner.new(session)
plan = planner.plan(%{sum by (service_name) (rate(http_requests_total[5m])) * 60}, eval_time_sec)
puts plan.explain

batches = session.collect(plan)
begin
  batches.each { |b| puts b.row_count }
ensure
  batches.each(&.release)
end
```

## License

MIT
