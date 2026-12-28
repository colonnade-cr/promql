require "./spec_helper"

private OTEL_METRICS_SCHEMA = Arrow::Schema.new([
  Arrow::Field.new("time_unix_nano", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("service_name", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("value", Arrow::DataType.float64, nullable: false),
  Arrow::Field.new("attributes_json", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("tenant_id", Arrow::DataType.utf8_view, nullable: false),
])

private CUSTOM_METRICS_SCHEMA = Arrow::Schema.new([
  Arrow::Field.new("ts_ms", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("sensor", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("reading", Arrow::DataType.float64, nullable: false),
  Arrow::Field.new("tags", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("org_id", Arrow::DataType.utf8_view, nullable: false),
])

private def build_otel_metrics_batch(
  rows : Array({Int64, String, String, Float64, String, String}),
  pool : Arrow::MemoryPool,
) : Arrow::RecordBatch
  cols = [
    Arrow::Int64Array.from_values(rows.map(&.[0]), pool: pool),
    Arrow::Utf8ViewArray.from_values(rows.map(&.[1]), pool: pool),
    Arrow::Utf8ViewArray.from_values(rows.map(&.[2]), pool: pool),
    Arrow::Float64Array.from_values(rows.map(&.[3]), pool: pool),
    Arrow::Utf8ViewArray.from_values(rows.map(&.[4]), pool: pool),
    Arrow::Utf8ViewArray.from_values(rows.map(&.[5]), pool: pool),
  ] of Arrow::ColumnArray
  Arrow::RecordBatch.new(OTEL_METRICS_SCHEMA, cols)
end

private def build_custom_metrics_batch(
  rows : Array({Int64, String, Float64, String, String, String}),
  pool : Arrow::MemoryPool,
) : Arrow::RecordBatch
  cols = [
    Arrow::Int64Array.from_values(rows.map(&.[0]), pool: pool),
    Arrow::Utf8ViewArray.from_values(rows.map(&.[1]), pool: pool),
    Arrow::Float64Array.from_values(rows.map(&.[2]), pool: pool),
    Arrow::Utf8ViewArray.from_values(rows.map(&.[3]), pool: pool),
    Arrow::Utf8ViewArray.from_values(rows.map(&.[4]), pool: pool),
    Arrow::Utf8ViewArray.from_values(rows.map(&.[5]), pool: pool),
  ] of Arrow::ColumnArray
  Arrow::RecordBatch.new(CUSTOM_METRICS_SCHEMA, cols)
end

private def collect_prom_rows(
  session : Colonnade::Session,
  plan : Colonnade::LogicalPlan,
) : Array({Int64, String, Float64})
  batches = session.collect(plan)
  out = [] of {Int64, String, Float64}
  begin
    batches.each do |b|
      ts_col = b["timestamp"].as(Arrow::Int64Array)
      lbl_col = b["labels"].as(Arrow::Utf8ViewArray)
      val_col = b["value"].as(Arrow::Float64Array)
      if sel = b.selection
        ptr = sel.indices_ptr
        sel.length.times do |k|
          r = ptr[k].to_i32
          out << {ts_col.raw_value(r), String.new(lbl_col.raw_bytes(r)), val_col.raw_value(r)}
        end
      else
        b.physical_row_count.times do |r|
          out << {ts_col.raw_value(r), String.new(lbl_col.raw_bytes(r)), val_col.raw_value(r)}
        end
      end
    end
  ensure
    batches.each(&.release)
  end
  out
end

private def call_promql_http(
  handler : Colonnade::PromQL::HttpApiHandler,
  resource : String,
  tenant_id : String? = nil,
  method : String = "GET",
  body : String? = nil,
  content_type : String? = nil,
) : {HTTP::Status, JSON::Any}
  io = IO::Memory.new
  headers = HTTP::Headers.new
  headers["Content-Type"] = content_type if content_type
  req = HTTP::Request.new(method, resource, headers: headers, body: body)
  res = HTTP::Server::Response.new(io)
  handled = handler.handle?(req, res, tenant_id: tenant_id)
  handled.should be_true
  res.close
  parsed_res = HTTP::Client::Response.from_io(IO::Memory.new(io.to_s))
  {parsed_res.status, JSON.parse(parsed_res.body)}
end

describe Colonnade::PromQL do
  describe "Parser & Durations" do
    it "parses PromQL duration literals and signed offsets" do
      Colonnade::PromQL.parse_duration_ns("500ms").should eq(500_000_000_i64)
      Colonnade::PromQL.parse_duration_ns("30s").should eq(30_000_000_000_i64)
      Colonnade::PromQL.parse_duration_ns("1h30m").should eq(5_400_000_000_000_i64)
      Colonnade::PromQL.parse_signed_duration_ns("-2m").should eq(-120_000_000_000_i64)
      Colonnade::PromQL.parse_signed_duration_ns("0s").should eq(0_i64)

      expect_raises(Colonnade::PromQL::ParseError) { Colonnade::PromQL.parse_duration_ns("") }
      expect_raises(Colonnade::PromQL::ParseError) { Colonnade::PromQL.parse_duration_ns("5x") }
    end

    it "parses selectors, matchers, range vectors, subqueries, aggregations, and binary ops" do
      sel = Colonnade::PromQL::Parser.parse(%{http_requests_total{service="api",status!~"5.."} offset 1m @ 1700000100})
      sel.should be_a(Colonnade::PromQL::VectorSelector)
      vs = sel.as(Colonnade::PromQL::VectorSelector)
      vs.metric_name.should eq("http_requests_total")
      vs.matchers.size.should eq(2)
      vs.offset_ns.should eq(60_000_000_000_i64)
      vs.at_modifier.kind.should eq(Colonnade::PromQL::AtModifierKind::Timestamp)

      agg = Colonnade::PromQL::Parser.parse(%{sum by (service) (rate(http_requests_total[5m])) * 60})
      agg.should be_a(Colonnade::PromQL::BinaryExpr)
      bin = agg.as(Colonnade::PromQL::BinaryExpr)
      bin.op.should eq("*")
      bin.lhs.should be_a(Colonnade::PromQL::AggregateExpr)

      sub = Colonnade::PromQL::Parser.parse(%{max_over_time(rate(m[1m])[5m:30s])})
      sub.should be_a(Colonnade::PromQL::CallExpr)
      sub.as(Colonnade::PromQL::CallExpr).args[0].should be_a(Colonnade::PromQL::SubqueryExpr)

      sub_default = Colonnade::PromQL.parse(%{max_over_time(rate(m[1m])[5m:])})
      sub_default.should be_a(Colonnade::PromQL::CallExpr)
      sub_default_arg = sub_default.as(Colonnade::PromQL::CallExpr).args[0].as(Colonnade::PromQL::SubqueryExpr)
      sub_default_arg.step_ns.should be_nil

      # Unary negation / plus & numeric literal folding (matching promql-parser)
      neg_vec = Colonnade::PromQL::Parser.parse("-http_requests_total")
      neg_vec.should be_a(Colonnade::PromQL::UnaryExpr)
      neg_vec.as(Colonnade::PromQL::UnaryExpr).op.should eq("-")
      neg_vec.as(Colonnade::PromQL::UnaryExpr).expr.should be_a(Colonnade::PromQL::VectorSelector)

      pos_vec = Colonnade::PromQL::Parser.parse("+http_requests_total")
      pos_vec.should be_a(Colonnade::PromQL::VectorSelector)

      neg_num = Colonnade::PromQL::Parser.parse("-42.5")
      neg_num.should be_a(Colonnade::PromQL::NumberLit)
      neg_num.as(Colonnade::PromQL::NumberLit).value.should eq(-42.5)

      neg_pow = Colonnade::PromQL::Parser.parse("-a ^ b")
      neg_pow.should be_a(Colonnade::PromQL::UnaryExpr)
      neg_pow.as(Colonnade::PromQL::UnaryExpr).expr.should be_a(Colonnade::PromQL::BinaryExpr)

      # String literals & label_replace / label_join function arguments
      str_lit = Colonnade::PromQL::Parser.parse(%("hello\\nworld"))
      str_lit.should be_a(Colonnade::PromQL::StringLit)
      str_lit.as(Colonnade::PromQL::StringLit).value.should eq("hello\nworld")

      lr = Colonnade::PromQL::Parser.parse(%(label_replace(up, "host", "$1", "instance", "(.*):.*")))
      lr.should be_a(Colonnade::PromQL::CallExpr)
      lr_call = lr.as(Colonnade::PromQL::CallExpr)
      lr_call.func.should eq("label_replace")
      lr_call.args.size.should eq(5)
      lr_call.args[1].as(Colonnade::PromQL::StringLit).value.should eq("host")
      lr_call.args[4].as(Colonnade::PromQL::StringLit).value.should eq("(.*):.*")

      expect_raises(Colonnade::PromQL::ParseError) { Colonnade::PromQL::Parser.parse("sum(") }
      expect_raises(Colonnade::PromQL::ParseError) { Colonnade::PromQL::Parser.parse("a b") }
      expect_raises(Colonnade::PromQL::ParseError) { Colonnade::PromQL::Parser.parse(%("unterminated)) }
    end
  end

  describe Colonnade::PromQL::Engine do
    it "evaluates instant & range queries on default OTel schema with tenant isolation" do
      with_checked_pool do |pool|
        base_s = 1_700_000_000_i64
        base_ns = base_s * 1_000_000_000_i64
        rows = [
          {base_ns, "api", "http_requests_total", 100.0, %({"env":"prod","instance":"a"}), "acme"},
          {base_ns + 60_000_000_000_i64, "api", "http_requests_total", 220.0, %({"env":"prod","instance":"a"}), "acme"},
          {base_ns, "api", "http_requests_total", 50.0, %({"env":"prod","instance":"b"}), "acme"},
          {base_ns + 60_000_000_000_i64, "api", "http_requests_total", 110.0, %({"env":"prod","instance":"b"}), "acme"},
          {base_ns + 60_000_000_000_i64, "api", "http_requests_total", 9999.0, %({"env":"prod","instance":"a"}), "other"},
        ]

        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        batch = build_otel_metrics_batch(rows, pool)
        tbl = session.register_batches("otel_metrics", OTEL_METRICS_SCHEMA, [batch])
        begin
          engine = Colonnade::PromQL::Engine.new(session)
          eval_t = (base_s + 60_i64).to_f64

          rate_samples = engine.query_instant(%{sum by (service_name) (rate(http_requests_total{env="prod"}[5m]))}, eval_t, tenant_id: "acme")
          rate_samples.size.should eq(1)
          rate_samples[0].labels["service_name"].should eq("api")
          # (120/60) + (60/60) = 3.0 req/s
          rate_samples[0].value.should be_close(3.0, 1e-6)

          range_res = engine.query_range("http_requests_total", base_s.to_f64, eval_t, 60.0, tenant_id: "acme")
          range_res.size.should eq(2)
          range_res.each { |rs| rs.values.size.should eq(2) }

          # Subquery with omitted step ([5m:]) defaults to DEFAULT_SUBQUERY_STEP_NS (60s)
          sub_res = engine.query_instant(%{max_over_time(http_requests_total{instance="a"}[2m:])}, eval_t, tenant_id: "acme")
          sub_res.size.should eq(1)
          sub_res[0].value.should be_close(220.0, 1e-6)

          # Unary negation drops __name__ and negates sample values
          neg_res = engine.query_instant(%(-http_requests_total{instance="a"}), eval_t, tenant_id: "acme")
          neg_res.size.should eq(1)
          neg_res[0].value.should be_close(-220.0, 1e-6)
          neg_res[0].labels.has_key?("__name__").should be_false

          # label_replace & label_join with StringLit arguments
          lr_res = engine.query_instant(
            %(label_replace(http_requests_total{instance="a"}, "node", "host-$1", "instance", "(.*)")),
            eval_t,
            tenant_id: "acme",
          )
          lr_res.size.should eq(1)
          lr_res[0].labels["node"].should eq("host-a")
          lr_res[0].value.should be_close(220.0, 1e-6)

          lj_res = engine.query_instant(
            %(label_join(http_requests_total{instance="a"}, "full", "-", "service_name", "env", "instance")),
            eval_t,
            tenant_id: "acme",
          )
          lj_res.size.should eq(1)
          lj_res[0].labels["full"].should eq("api-prod-a")

          engine.label_names(tenant_id: "acme").should contain("env")
          engine.label_values("instance", tenant_id: "acme").should eq(["a", "b"])
          engine.series([%{http_requests_total{instance="a"}}], tenant_id: "acme").size.should eq(1)
          engine.metadata(tenant_id: "acme").keys.should eq(["http_requests_total"])
        ensure
          tbl.release
        end
      end
    end

    it "evaluates queries against a custom MetricTableSchema with millisecond timestamps and direct label columns" do
      with_checked_pool do |pool|
        base_s = 1_700_000_000_i64
        base_ms = base_s * 1_000_i64
        rows = [
          {base_ms, "cpu_temp", 40.0, %({"rack":"r1"}), "us-east", "org1"},
          {base_ms + 30_000_i64, "cpu_temp", 50.0, %({"rack":"r1"}), "us-east", "org1"},
          {base_ms + 60_000_i64, "cpu_temp", 60.0, %({"rack":"r1"}), "us-east", "org1"},
          {base_ms + 60_000_i64, "cpu_temp", 80.0, %({"rack":"r2"}), "eu-west", "org1"},
          {base_ms + 60_000_i64, "cpu_temp", 99.0, %({"rack":"r9"}), "us-east", "org2"},
        ]

        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        batch = build_custom_metrics_batch(rows, pool)
        tbl = session.register_batches("sensor_readings", CUSTOM_METRICS_SCHEMA, [batch])
        begin
          schema = Colonnade::PromQL::MetricTableSchema.new(
            table_name: "sensor_readings",
            metric_name_column: "sensor",
            timestamp_column: "ts_ms",
            value_column: "reading",
            attributes_column: "tags",
            tenant_id_column: "org_id",
            label_columns: ["region"],
            timestamp_unit: Arrow::TimeUnit::Millisecond,
          )
          engine = Colonnade::PromQL::Engine.new(session, table_schema: schema)
          eval_t = (base_s + 60_i64).to_f64

          avg_res = engine.query_instant(%{avg_over_time(cpu_temp{region="us-east"}[5m])}, eval_t, tenant_id: "org1")
          avg_res.size.should eq(1)
          avg_res[0].value.should be_close(50.0, 1e-6)
          avg_res[0].labels["region"].should eq("us-east")
          avg_res[0].labels["rack"].should eq("r1")

          by_region = engine.query_instant("max by (region) (cpu_temp)", eval_t, tenant_id: "org1")
          by_region.size.should eq(2)
          by_map = by_region.to_h { |s| {s.labels["region"], s.value} }
          by_map["us-east"].should be_close(60.0, 1e-6)
          by_map["eu-west"].should be_close(80.0, 1e-6)
        ensure
          tbl.release
        end
      end
    end
  end

  describe Colonnade::PromQL::LogicalPlanner do
    it "compiles PromQL to Colonnade LogicalPlan trees with EXPLAIN, Optimizer, and Session#collect on OTel schema" do
      with_checked_pool do |pool|
        base_s = 1_700_000_000_i64
        base_ns = base_s * 1_000_000_000_i64
        eval_t = (base_s + 60_i64).to_f64

        rows = [
          # Counter series for rate / increase / irate
          {base_ns, "api", "http_requests_total", 100.0, %({"instance":"a"}), "acme"},
          {base_ns + 30_000_000_000_i64, "api", "http_requests_total", 130.0, %({"instance":"a"}), "acme"},
          {base_ns + 60_000_000_000_i64, "api", "http_requests_total", 220.0, %({"instance":"a"}), "acme"},
          {base_ns, "web", "http_requests_total", 50.0, %({"instance":"b"}), "acme"},
          {base_ns + 60_000_000_000_i64, "web", "http_requests_total", 110.0, %({"instance":"b"}), "acme"},
          # Gauge series for *_over_time, aggregations, topk/bottomk, binary ops
          {base_ns, "api", "cpu_usage", 20.0, %({"host":"h1"}), "acme"},
          {base_ns + 30_000_000_000_i64, "api", "cpu_usage", 40.0, %({"host":"h1"}), "acme"},
          {base_ns + 60_000_000_000_i64, "api", "cpu_usage", 60.0, %({"host":"h1"}), "acme"},
          {base_ns + 60_000_000_000_i64, "api", "cpu_usage", 80.0, %({"host":"h2"}), "acme"},
          {base_ns + 60_000_000_000_i64, "web", "cpu_usage", 30.0, %({"host":"h3"}), "acme"},
          # Histogram buckets for histogram_quantile
          {base_ns + 60_000_000_000_i64, "api", "latency_bucket", 5.0, %({"le":"0.1"}), "acme"},
          {base_ns + 60_000_000_000_i64, "api", "latency_bucket", 10.0, %({"le":"0.5"}), "acme"},
          {base_ns + 60_000_000_000_i64, "api", "latency_bucket", 10.0, %({"le":"+Inf"}), "acme"},
        ]

        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        batch = build_otel_metrics_batch(rows, pool)
        tbl = session.register_batches("otel_metrics", OTEL_METRICS_SCHEMA, [batch])
        begin
          planner = Colonnade::PromQL::LogicalPlanner.new(session)

          # 1. Pushable aggregation + scalar arithmetic: verify EXPLAIN shows Projection -> Aggregate -> PromEval -> Filter -> TableScan
          agg_plan = planner.plan(%{sum by (service_name) (rate(http_requests_total[5m])) * 60}, eval_t, tenant_id: "acme")
          explain_txt = agg_plan.explain
          explain_txt.should contain("Projection:")
          explain_txt.should contain("Aggregate:")
          explain_txt.should contain("PromEval:")
          explain_txt.should contain("Filter:")
          explain_txt.should contain("TableScan: otel_metrics")

          # Optimizer works cleanly on the plan!
          opt_plan = session.optimize(agg_plan)
          opt_plan.explain.should contain("TableScan: otel_metrics")

          res = collect_prom_rows(session, agg_plan)
          res.size.should eq(2)
          by_lbl = res.to_h { |(_, lbl, v)| {JSON.parse(lbl)["service_name"].as_s, v} }
          by_lbl["api"].should be_close(120.0, 1e-6) # 2.0/s * 60
          by_lbl["web"].should be_close(60.0, 1e-6)  # 1.0/s * 60

          # 2. Matrix range functions: increase, irate, avg/sum/min/max/count_over_time
          inc_rows = collect_prom_rows(session, planner.plan(%{increase(http_requests_total{service_name="api"}[5m])}, eval_t, tenant_id: "acme"))
          inc_rows.size.should eq(1)
          inc_rows[0][2].should be_close(120.0, 1e-6)

          irate_rows = collect_prom_rows(session, planner.plan(%{irate(http_requests_total{service_name="api"}[5m])}, eval_t, tenant_id: "acme"))
          irate_rows.size.should eq(1)
          irate_rows[0][2].should be_close(3.0, 1e-6) # (220 - 130) / 30s

          avg_ot = collect_prom_rows(session, planner.plan(%{avg_over_time(cpu_usage{host="h1"}[5m])}, eval_t, tenant_id: "acme"))
          avg_ot[0][2].should be_close(40.0, 1e-6)

          sum_ot = collect_prom_rows(session, planner.plan(%{sum_over_time(cpu_usage{host="h1"}[5m])}, eval_t, tenant_id: "acme"))
          sum_ot[0][2].should be_close(120.0, 1e-6)

          min_ot = collect_prom_rows(session, planner.plan(%{min_over_time(cpu_usage{host="h1"}[5m])}, eval_t, tenant_id: "acme"))
          min_ot[0][2].should be_close(20.0, 1e-6)

          max_ot = collect_prom_rows(session, planner.plan(%{max_over_time(cpu_usage{host="h1"}[5m])}, eval_t, tenant_id: "acme"))
          max_ot[0][2].should be_close(60.0, 1e-6)

          cnt_ot = collect_prom_rows(session, planner.plan(%{count_over_time(cpu_usage{host="h1"}[5m])}, eval_t, tenant_id: "acme"))
          cnt_ot[0][2].should be_close(3.0, 1e-6)

          # 3. histogram_quantile
          hq_rows = collect_prom_rows(session, planner.plan("histogram_quantile(0.5, latency_bucket)", eval_t, tenant_id: "acme"))
          hq_rows.size.should eq(1)
          hq_rows[0][2].should be_close(0.1, 1e-6)

          # 4. Pushable aggregations (avg, min, max, count with without)
          cnt_agg = collect_prom_rows(session, planner.plan("count by (service_name) (cpu_usage)", eval_t, tenant_id: "acme"))
          cnt_map = cnt_agg.to_h { |(_, lbl, v)| {JSON.parse(lbl)["service_name"].as_s, v} }
          cnt_map["api"].should be_close(2.0, 1e-6)
          cnt_map["web"].should be_close(1.0, 1e-6)

          without_agg = collect_prom_rows(session, planner.plan("avg without (host) (cpu_usage)", eval_t, tenant_id: "acme"))
          without_map = without_agg.to_h { |(_, lbl, v)| {JSON.parse(lbl)["service_name"].as_s, v} }
          without_map["api"].should be_close(70.0, 1e-6)
          without_map["web"].should be_close(30.0, 1e-6)

          # 5. Pushable topk / bottomk -> Limit -> Sort -> Filter
          topk_plan = planner.plan("topk(2, cpu_usage)", eval_t, tenant_id: "acme")
          topk_plan.explain.should contain("Limit:")
          topk_plan.explain.should contain("Sort:")
          topk_rows = collect_prom_rows(session, topk_plan)
          topk_rows.map(&.[2]).should eq([80.0, 60.0])

          botk_rows = collect_prom_rows(session, planner.plan("bottomk(1, cpu_usage)", eval_t, tenant_id: "acme"))
          botk_rows.map(&.[2]).should eq([30.0])

          # 6. Pushable scalar filter & binary logical ops
          flt_plan = planner.plan("cpu_usage > 50", eval_t, tenant_id: "acme")
          flt_plan.explain.should start_with("Filter:")
          flt_rows = collect_prom_rows(session, flt_plan)
          flt_rows.map(&.[2]).sort.should eq([60.0, 80.0])

          unless_rows = collect_prom_rows(session, planner.plan(%{cpu_usage unless cpu_usage{host="h2"}}, eval_t, tenant_id: "acme"))
          unless_rows.size.should eq(2)

          # 7. Unary negation & label_replace through LogicalPlanner
          neg_plan = planner.plan(%(-cpu_usage{host="h1"}), eval_t, tenant_id: "acme")
          neg_plan.explain.should start_with("Projection:")
          neg_rows = collect_prom_rows(session, neg_plan)
          neg_rows.size.should eq(1)
          neg_rows[0][2].should be_close(-60.0, 1e-6)
          JSON.parse(neg_rows[0][1]).as_h.has_key?("__name__").should be_false

          lr_plan = planner.plan(%(label_replace(cpu_usage{host="h1"}, "tag", "$1-prod", "host", "(.*)")), eval_t, tenant_id: "acme")
          lr_rows = collect_prom_rows(session, lr_plan)
          lr_rows.size.should eq(1)
          JSON.parse(lr_rows[0][1])["tag"].as_s.should eq("h1-prod")

          # 8. Range plan (`plan_range`) with pushed-down Aggregate across multiple steps
          range_plan = planner.plan_range("sum by (service_name) (cpu_usage)", base_s.to_f64, eval_t, 30.0, tenant_id: "acme")
          range_rows = collect_prom_rows(session, range_plan)
          range_rows.size.should be >= 3
          # At t = base_s + 60s, api sum = 60 + 80 = 140
          at_end = range_rows.select { |(ts, lbl, _)| ts == base_ns + 60_000_000_000_i64 && JSON.parse(lbl)["service_name"]? == "api" }
          at_end.size.should eq(1)
          at_end[0][2].should be_close(140.0, 1e-6)
        ensure
          tbl.release
        end
      end
    end

    it "compiles and executes PromQL plans over a custom MetricTableSchema" do
      with_checked_pool do |pool|
        base_s = 1_700_000_000_i64
        base_ms = base_s * 1_000_i64
        rows = [
          {base_ms, "disk_iops", 100.0, %({"disk":"nvme0"}), "us-west", "t1"},
          {base_ms + 60_000_i64, "disk_iops", 250.0, %({"disk":"nvme0"}), "us-west", "t1"},
          {base_ms + 60_000_i64, "disk_iops", 150.0, %({"disk":"nvme1"}), "us-west", "t1"},
          {base_ms + 60_000_i64, "disk_iops", 900.0, %({"disk":"nvme2"}), "eu-central", "t2"},
        ]

        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        batch = build_custom_metrics_batch(rows, pool)
        tbl = session.register_batches("sensor_readings", CUSTOM_METRICS_SCHEMA, [batch])
        begin
          schema = Colonnade::PromQL::MetricTableSchema.new(
            table_name: "sensor_readings",
            metric_name_column: "sensor",
            timestamp_column: "ts_ms",
            value_column: "reading",
            attributes_column: "tags",
            tenant_id_column: "org_id",
            label_columns: ["region"],
            timestamp_unit: Arrow::TimeUnit::Millisecond,
          )
          planner = Colonnade::PromQL::LogicalPlanner.new(session, table_schema: schema)
          plan = planner.plan(%{sum by (region) (disk_iops{region="us-west"})}, (base_s + 60_i64).to_f64, tenant_id: "t1")
          plan.explain.should contain("TableScan: sensor_readings")
          plan.explain.should contain("Aggregate:")

          res = collect_prom_rows(session, plan)
          res.size.should eq(1)
          JSON.parse(res[0][1])["region"].as_s.should eq("us-west")
          res[0][2].should be_close(400.0, 1e-6)
        ensure
          tbl.release
        end
      end
    end
  end

  describe Colonnade::PromQL::HttpApiHandler do
    it "serves /api/v1/query, /api/v1/query_range, /api/v1/labels, /api/v1/label/:name/values, /api/v1/series, /api/v1/metadata" do
      with_checked_pool do |pool|
        base_s = 1_700_000_000_i64
        base_ns = base_s * 1_000_000_000_i64
        rows = [
          {base_ns, "api", "req_total", 10.0, %({"env":"prod"}), "acme"},
          {base_ns + 60_000_000_000_i64, "api", "req_total", 70.0, %({"env":"prod"}), "acme"},
        ]

        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        batch = build_otel_metrics_batch(rows, pool)
        tbl = session.register_batches("otel_metrics", OTEL_METRICS_SCHEMA, [batch])
        begin
          engine = Colonnade::PromQL::Engine.new(session)
          handler = Colonnade::PromQL::HttpApiHandler.new(engine, max_body_bytes: 128_i64)

          # Instant query
          st, body = call_promql_http(handler, "/api/v1/query?query=rate(req_total[5m])&time=#{base_s + 60}", tenant_id: "acme")
          st.should eq(HTTP::Status::OK)
          body["status"].as_s.should eq("success")
          body["data"]["resultType"].as_s.should eq("vector")
          body["data"]["result"].as_a[0]["value"].as_a[1].as_s.should eq("1")

          # Range query via POST form
          st, body = call_promql_http(
            handler,
            "/api/v1/query_range",
            tenant_id: "acme",
            method: "POST",
            body: "query=req_total&start=#{base_s}&end=#{base_s + 60}&step=60s",
            content_type: "application/x-www-form-urlencoded",
          )
          st.should eq(HTTP::Status::OK)
          body["data"]["resultType"].as_s.should eq("matrix")
          body["data"]["result"].as_a[0]["values"].as_a.size.should eq(2)

          # Labels, label values, series, metadata
          st, body = call_promql_http(handler, "/api/v1/labels", tenant_id: "acme")
          st.should eq(HTTP::Status::OK)
          body["data"].as_a.map(&.as_s).should contain("env")

          st, body = call_promql_http(handler, "/api/v1/label/env/values", tenant_id: "acme")
          st.should eq(HTTP::Status::OK)
          body["data"].as_a.map(&.as_s).should eq(["prod"])

          st, body = call_promql_http(handler, "/api/v1/series?match[]=req_total", tenant_id: "acme")
          st.should eq(HTTP::Status::OK)
          body["data"].as_a.size.should eq(1)

          st, body = call_promql_http(handler, "/api/v1/metadata", tenant_id: "acme")
          st.should eq(HTTP::Status::OK)
          body["data"].as_h.keys.should eq(["req_total"])

          # Oversized POST body -> 413 Payload Too Large
          st, body = call_promql_http(
            handler,
            "/api/v1/query",
            method: "POST",
            body: "query=" + ("a" * 256),
            content_type: "application/x-www-form-urlencoded",
          )
          st.should eq(HTTP::Status::PAYLOAD_TOO_LARGE)
          body["status"].as_s.should eq("error")
        ensure
          tbl.release
        end
      end
    end
  end
end
