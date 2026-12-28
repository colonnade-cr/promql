require "colonnade-engine"
require "./ast"
require "./engine"

module Colonnade
  module PromQL
    # Canonical columnar output schema for all PromQL logical & physical plans:
    # `(timestamp: Int64 epoch ns, labels: Utf8View canonical JSON, value: Float64)`.
    PROMQL_SCHEMA = Arrow::Schema.new([
      Arrow::Field.new("timestamp", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("labels", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("value", Arrow::DataType.float64, nullable: false),
    ])

    # Optional label projection applied by `PromEvalExec` when an outer PromQL
    # aggregation (`sum`/`avg`/`min`/`max`/`count` with `by`/`without`) has been
    # pushed down into a native Colonnade `Plan::Aggregate`.
    struct LabelRewrite
      # Label names retained (`by`) or excluded (`without`) during grouping.
      getter grouping : Array(String)
      # Returns `true` for `without (...)` grouping, or `false` for `by (...)` grouping.
      getter? without : Bool

      # Creates a `LabelRewrite` for `grouping` labels with `without` mode.
      def initialize(@grouping : Array(String), @without : Bool = false)
      end

      # Applies the `by`/`without` label projection to `labels` and returns the grouped label map.
      def apply(labels : Hash(String, String)) : Hash(String, String)
        Evaluator.group_labels_for(labels, @grouping, @without)
      end

      # Formats this label rewrite as `by(...)` or `without(...)` for plan explanations.
      def to_s(io : IO) : Nil
        io << (@without ? "without(" : "by(") << @grouping.join(", ") << ')'
      end
    end

    # Binds one unique `VectorSelector` in a PromQL AST to a child relational scan
    # plan (`TableScan` + `Filter` + `Projection`) and its resolved `MetricTableSchema`.
    struct SelectorBinding
      # Canonical cache key identifying `#selector` within `Evaluator`.
      getter selector_key : String
      # Parsed PromQL vector selector bound to this scan input.
      getter selector : VectorSelector
      # Resolved metric table column mapping used when scanning input batches.
      getter table_schema : MetricTableSchema
      # Additional top-level UTF-8 columns promoted into Prometheus labels.
      getter extra_label_cols : Array(String)

      # Creates a `SelectorBinding` linking `selector_key` and `selector` to `table_schema`.
      def initialize(
        @selector_key : String,
        @selector : VectorSelector,
        @table_schema : MetricTableSchema,
        @extra_label_cols : Array(String) = [] of String,
      )
      end
    end

    # Logical plan node representing vectorized PromQL evaluation over one or more
    # relational selector scan subplans (`TableScan` / `Filter` / `Projection`).
    #
    # Fully compatible with Colonnade's `LogicalOptimizer` (which optimizes child
    # `Filter`/`Projection`/`TableScan` subtrees), `LogicalPlan#explain`, and
    # `PhysicalPlanner` / `Session#collect`.
    #
    # ```
    # planner = Colonnade::PromQL::LogicalPlanner.new(session)
    # plan = session.optimize(planner.plan("rate(http_requests_total[5m])", eval_time_sec))
    # puts plan.explain
    # ```
    class PromEvalPlan < ::Colonnade::LogicalPlan
      # PromQL AST expression evaluated by this plan node.
      getter expr : Expr
      # Evaluation window start timestamp in epoch nanoseconds (or instant eval timestamp).
      getter start_ns : Int64
      # Evaluation window end timestamp in epoch nanoseconds (equals `#start_ns` for instant queries).
      getter end_ns : Int64
      # Optional range evaluation step in nanoseconds (`nil` for instant queries).
      getter step_ns : Int64?
      # Instant-vector lookback delta in nanoseconds.
      getter lookback_ns : Int64
      # Selector metadata matching `#input_plans` positionally.
      getter bindings : Array(SelectorBinding)
      # Child relational scan subplans feeding each bound `VectorSelector`.
      getter input_plans : Array(::Colonnade::LogicalPlan)
      # Optional label projection applied before a pushed-down relational `Plan::Aggregate`.
      getter label_rewrite : LabelRewrite?
      # Returns `true` when `__name__` should be stripped from emitted sample labels.
      getter? drop_metric_name : Bool

      # Creates a `PromEvalPlan` binding `expr` to `bindings` and `input_plans`.
      def initialize(
        @expr : Expr,
        @start_ns : Int64,
        @end_ns : Int64,
        @step_ns : Int64?,
        @lookback_ns : Int64,
        @bindings : Array(SelectorBinding),
        @input_plans : Array(::Colonnade::LogicalPlan),
        @label_rewrite : LabelRewrite? = nil,
        @drop_metric_name : Bool = false,
      )
        unless @bindings.size == @input_plans.size
          raise ArgumentError.new("PromEvalPlan bindings (#{@bindings.size}) must match input_plans (#{@input_plans.size})")
        end
      end

      # Returns `PROMQL_SCHEMA` (`timestamp`, `labels`, `value`).
      def schema : Arrow::Schema
        PROMQL_SCHEMA
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns `#input_plans` so optimizer rules can traverse and rewrite child scans.
      def children : Array(::Colonnade::LogicalPlan)
        @input_plans
      end

      # Rebuilds this `PromEvalPlan` with rewritten `children` produced by the logical optimizer.
      def with_new_children(children : Array(::Colonnade::LogicalPlan)) : ::Colonnade::LogicalPlan
        PromEvalPlan.new(
          @expr,
          @start_ns,
          @end_ns,
          @step_ns,
          @lookback_ns,
          @bindings,
          children,
          @label_rewrite,
          @drop_metric_name,
        )
      end

      # Formats this plan node and its selector scan subplans for `EXPLAIN` output.
      def describe(io : IO, indent : Int32 = 0) : Nil
        mode = @step_ns ? "range(step_ns=#{@step_ns})" : "instant"
        parts = ["PromEval: expr=#{@expr}", "mode=#{mode}"]
        if rw = @label_rewrite
          parts << "group_labels=#{rw}"
        end
        parts << "drop_name=true" if @drop_metric_name
        write_line(io, indent, parts.join(' '))
        @input_plans.each { |child| child.describe(io, indent + 1) }
      end
    end

    # Physical execution operator for `PromEvalPlan`.
    #
    # Pulls columnar batches from its child relational scan plans (`FilterExec` /
    # `ProjectionExec` / `TableScan`), caches sorted per-series arrays in memory,
    # runs the shared O(S + T) vectorized PromQL `Evaluator`, and emits standard
    # off-GC `Arrow::RecordBatch`es allocated from `TaskContext#memory_pool`.
    #
    # ```
    # logical = Colonnade::PromQL::LogicalPlanner.new(session).plan("up", eval_time_sec)
    # physical = session.create_physical_plan(logical)
    # batches = session.collect(logical)
    # batches.each(&.release)
    # ```
    class PromEvalExec < ::Colonnade::ExecutionPlan
      # PromQL AST expression evaluated by this physical operator.
      getter expr : Expr
      # Evaluation window start timestamp in epoch nanoseconds (or instant eval timestamp).
      getter start_ns : Int64
      # Evaluation window end timestamp in epoch nanoseconds.
      getter end_ns : Int64
      # Optional range evaluation step in nanoseconds (`nil` for instant queries).
      getter step_ns : Int64?
      # Instant-vector lookback delta in nanoseconds.
      getter lookback_ns : Int64
      # Selector metadata matching `#input_execs` positionally.
      getter bindings : Array(SelectorBinding)
      # Child physical scan plans supplying samples for each bound selector.
      getter input_execs : Array(::Colonnade::ExecutionPlan)
      # Optional label projection applied before a pushed-down relational aggregate.
      getter label_rewrite : LabelRewrite?
      # Returns `true` when `__name__` should be removed from emitted sample labels.
      getter? drop_metric_name : Bool

      # Creates a physical `PromEvalExec` operator over `bindings` and `input_execs`.
      def initialize(
        @expr : Expr,
        @start_ns : Int64,
        @end_ns : Int64,
        @step_ns : Int64?,
        @lookback_ns : Int64,
        @bindings : Array(SelectorBinding),
        @input_execs : Array(::Colonnade::ExecutionPlan),
        @label_rewrite : LabelRewrite? = nil,
        @drop_metric_name : Bool = false,
      )
      end

      # Returns `PROMQL_SCHEMA` (`timestamp`, `labels`, `value`).
      def schema : Arrow::Schema
        PROMQL_SCHEMA
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns `#input_execs` representing each bound selector scan subtree.
      def children : Array(::Colonnade::ExecutionPlan)
        @input_execs
      end

      # Requires every child selector scan to be coalesced to a single partition.
      def required_input_distribution : Array(Distribution)
        Array(Distribution).new(@input_execs.size, Distribution::SinglePartition.new.as(Distribution))
      end

      # Rebuilds this `PromEvalExec` with rewritten child physical plans.
      def with_new_children(children : Array(::Colonnade::ExecutionPlan)) : ::Colonnade::ExecutionPlan
        PromEvalExec.new(
          @expr,
          @start_ns,
          @end_ns,
          @step_ns,
          @lookback_ns,
          @bindings,
          children,
          @label_rewrite,
          @drop_metric_name,
        )
      end

      # Executes all child selector scans for `partition` (must be `0`), evaluates
      # `#expr`, and returns a `RecordBatchStream` yielding `PROMQL_SCHEMA` batches.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("PromEvalExec only supports partition 0, got #{partition}") unless partition == 0

        selector_data = {} of String => Array(Evaluator::CachedSeries)
        @bindings.each_with_index do |binding, idx|
          context.check_cancelled!
          selector_data[binding.selector_key] = scan_selector_input(
            @input_execs[idx], binding, context
          )
        end

        ctx = Evaluator::RangeEvalContext.new(selector_data, @start_ns, @end_ns, @lookback_ns)
        batch = evaluate_to_batch(ctx, context)
        PromEvalStream.new(PROMQL_SCHEMA, batch)
      end

      # Formats this physical operator and its child scan operators for `EXPLAIN` output.
      def describe(io : IO, indent : Int32 = 0) : Nil
        mode = @step_ns ? "range(step_ns=#{@step_ns})" : "instant"
        parts = ["PromEvalExec: expr=#{@expr}", "mode=#{mode}"]
        if rw = @label_rewrite
          parts << "group_labels=#{rw}"
        end
        parts << "drop_name=true" if @drop_metric_name
        write_line(io, indent, parts.join(' '))
        @input_execs.each { |child| child.describe(io, indent + 1) }
      end

      private def scan_selector_input(
        input_exec : ::Colonnade::ExecutionPlan,
        binding : SelectorBinding,
        context : TaskContext,
      ) : Array(Evaluator::CachedSeries)
        resolved = binding.table_schema
        selector = binding.selector
        ts_col_name = resolved.timestamp_column
        val_col_name = resolved.value_column
        name_col_name = resolved.metric_name_column
        svc_col_name = resolved.service_name_column
        attrs_col_name = resolved.attributes_column
        extra_label_cols = binding.extra_label_cols

        grouped = {} of String => {Hash(String, String), Array({Int64, Float64})}
        tuple_cache = {} of {String, String, String} => {Hash(String, String), Bool, String}

        stream = input_exec.execute(0, context)
        begin
          stream.each_batch do |batch|
            begin
              in_schema = batch.schema
              ts_col = batch[ts_col_name]
              val_col = batch[val_col_name]
              name_col = in_schema.index_of?(name_col_name) ? batch[name_col_name].as(Arrow::Utf8ViewArray) : nil
              svc_col = (svc_col_name && in_schema.index_of?(svc_col_name)) ? batch[svc_col_name].as(Arrow::Utf8ViewArray) : nil
              attrs_col = (attrs_col_name && in_schema.index_of?(attrs_col_name)) ? batch[attrs_col_name].as(Arrow::Utf8ViewArray) : nil
              extra_cols = [] of {String, Arrow::Utf8ViewArray}
              extra_label_cols.each do |lc|
                if in_schema.index_of?(lc)
                  extra_cols << {lc, batch[lc].as(Arrow::Utf8ViewArray)}
                end
              end

              Evaluator.each_logical_row(batch) do |r|
                n_str = name_col ? String.new(name_col.raw_bytes(r)) : ""
                sv_str = svc_col ? String.new(svc_col.raw_bytes(r)) : ""
                at_str = attrs_col ? String.new(attrs_col.raw_bytes(r)) : "{}"

                lbls : Hash(String, String)
                matched : Bool
                key : String

                if extra_cols.empty?
                  tkey = {n_str, sv_str, at_str}
                  if cached = tuple_cache[tkey]?
                    lbls, matched, key = cached
                  else
                    lbls = Evaluator.build_row_labels(n_str, sv_str, at_str)
                    matched = Evaluator.matches_selector?(lbls, selector)
                    key = matched ? Evaluator.label_set_key(lbls) : ""
                    tuple_cache[tkey] = {lbls, matched, key}
                  end
                else
                  extras = {} of String => String
                  extra_cols.each do |(lc, col_arr)|
                    extras[lc] = String.new(col_arr.raw_bytes(r)) unless col_arr.null?(r)
                  end
                  lbls = Evaluator.build_row_labels(n_str, sv_str, at_str, extras)
                  matched = Evaluator.matches_selector?(lbls, selector)
                  key = matched ? Evaluator.label_set_key(lbls) : ""
                end

                next unless matched
                entry = grouped[key]?
                unless entry
                  entry = {lbls, [] of {Int64, Float64}}
                  grouped[key] = entry
                end
                entry[1] << {Evaluator.read_timestamp_ns(ts_col, r, resolved), Evaluator.read_numeric_value(val_col, r)}
              end
            ensure
              batch.release
            end
          end
        ensure
          stream.close
        end

        cached_list = Array(Evaluator::CachedSeries).new(grouped.size)
        grouped.each_value do |(lbls, pts)|
          next if pts.empty?
          cached_list << Evaluator::CachedSeries.new(lbls, pts)
        end
        cached_list
      end

      private def evaluate_to_batch(
        ctx : Evaluator::RangeEvalContext,
        context : TaskContext,
      ) : Arrow::RecordBatch?
        timestamps = [] of Int64
        labels_list = [] of String
        values = [] of Float64
        cancel = context.cancellation

        if step = @step_ns
          t_ns = @start_ns
          while t_ns <= @end_ns
            cancel.check!
            t_sec = t_ns.to_f64 / 1_000_000_000.0
            samples = Evaluator.eval_expr(@expr, t_ns, t_sec, cancel, ctx)
            append_samples(samples, t_ns, timestamps, labels_list, values)
            t_ns += step
          end
        else
          cancel.check!
          t_sec = @start_ns.to_f64 / 1_000_000_000.0
          samples = Evaluator.eval_expr(@expr, @start_ns, t_sec, cancel, ctx)
          append_samples(samples, @start_ns, timestamps, labels_list, values)
        end

        return nil if timestamps.empty?

        pool = context.memory_pool
        cols = Array(Arrow::ColumnArray).new(3)
        begin
          cols << Arrow::Int64Array.from_values(timestamps, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(labels_list, pool: pool)
          cols << Arrow::Float64Array.from_values(values, pool: pool)
          Arrow::RecordBatch.new(PROMQL_SCHEMA, cols)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      private def append_samples(
        samples : Array(InstantSample),
        eval_ns : Int64,
        timestamps : Array(Int64),
        labels_list : Array(String),
        values : Array(Float64),
      ) : Nil
        samples.each do |s|
          lbls = if rw = @label_rewrite
                   rw.apply(s.labels)
                 elsif @drop_metric_name && s.labels.has_key?("__name__")
                   dup = s.labels.dup
                   dup.delete("__name__")
                   dup
                 else
                   s.labels
                 end
          timestamps << eval_ns
          labels_list << PromQL.canonical_labels_json(lbls)
          values << s.value
        end
      end

      private class PromEvalStream < RecordBatchStream
        getter schema : Arrow::Schema
        @batch : Arrow::RecordBatch?
        @state = 0

        def initialize(@schema : Arrow::Schema, @batch : Arrow::RecordBatch?)
        end

        def next_message : StreamMessage
          case @state
          when 0
            @state = 1
            if b = @batch
              @batch = nil
              return b
            end
            @state = 2
            Watermark::MAX
          when 1
            @state = 2
            Watermark::MAX
          else
            @state = 3
            EndOfStream.new
          end
        end

        def close : Nil
          if b = @batch
            @batch = nil
            b.release
          end
          @state = 3
        end
      end
    end

    # Compiles PromQL queries & ASTs into genuine Colonnade `LogicalPlan` trees
    # combining relational `TableScan` + `Filter` + `Projection` + `Aggregate` +
    # `Sort` + `Limit` operators (where pushable) with `PromEvalPlan` /
    # `PromEvalExec` for PromQL range/rate/histogram/vector-matching semantics.
    #
    # Plans produced by `LogicalPlanner` support:
    # - `plan.explain`
    # - `session.optimize(plan)` (predicate pushdown, projection pushdown, constant folding)
    # - `session.create_physical_plan(plan)`
    # - `session.collect(plan)` returning standard `Array(Arrow::RecordBatch)`
    #
    # ```
    # planner = Colonnade::PromQL::LogicalPlanner.new(session)
    # plan = planner.plan(%{sum by (service_name) (rate(http_requests_total[5m]))}, eval_time_sec)
    # puts plan.explain
    # batches = session.collect(plan)
    # batches.each(&.release)
    # ```
    class LogicalPlanner
      # :nodoc:
      PUSHABLE_AGG_MAP = {
        "sum"   => ::Colonnade::AggregateFunc::Sum,
        "avg"   => ::Colonnade::AggregateFunc::Avg,
        "min"   => ::Colonnade::AggregateFunc::Min,
        "max"   => ::Colonnade::AggregateFunc::Max,
        "count" => ::Colonnade::AggregateFunc::Count,
      }

      # :nodoc:
      SCALAR_CMP_MAP = {
        "==" => ::Colonnade::BinaryOp::Eq,
        "!=" => ::Colonnade::BinaryOp::Neq,
        "<"  => ::Colonnade::BinaryOp::Lt,
        "<=" => ::Colonnade::BinaryOp::Lte,
        ">"  => ::Colonnade::BinaryOp::Gt,
        ">=" => ::Colonnade::BinaryOp::Gte,
      }

      # :nodoc:
      SCALAR_ARITH_MAP = {
        "+" => ::Colonnade::BinaryOp::Add,
        "-" => ::Colonnade::BinaryOp::Sub,
        "*" => ::Colonnade::BinaryOp::Mul,
        "/" => ::Colonnade::BinaryOp::Div,
      }

      # Colonnade session used to resolve registered metric tables.
      getter session : Session
      # Metric table column mapping used when building selector scan plans.
      getter table_schema : MetricTableSchema
      # Instant-vector lookback delta in nanoseconds.
      getter lookback_ns : Int64

      # Creates a `LogicalPlanner` targeting `metrics_table` (or a custom `table_schema`) in `session`.
      #
      # ```
      # planner = Colonnade::PromQL::LogicalPlanner.new(session, metrics_table: "otel_metrics")
      # ```
      def initialize(
        @session : Session,
        metrics_table : String = "otel_metrics",
        @lookback_ns : Int64 = Engine::DEFAULT_LOOKBACK_NS,
        table_schema : MetricTableSchema? = nil,
      )
        @table_schema = table_schema || MetricTableSchema.otel_default(metrics_table)
      end

      # Compiles a PromQL instant query string into a `Colonnade::LogicalPlan`.
      def plan(
        promql : String,
        eval_time_sec : Float64 = Time.utc.to_unix_f,
        tenant_id : String? = nil,
      ) : ::Colonnade::LogicalPlan
        plan_instant(promql, eval_time_sec, tenant_id)
      end

      # Compiles a PromQL instant query string into a `Colonnade::LogicalPlan`.
      def plan_instant(
        promql : String,
        eval_time_sec : Float64 = Time.utc.to_unix_f,
        tenant_id : String? = nil,
      ) : ::Colonnade::LogicalPlan
        ast = Parser.parse(promql)
        eval_ns = (eval_time_sec * 1_000_000_000.0).to_i64
        plan_expr(ast, eval_ns, eval_ns, nil, tenant_id)
      end

      # Compiles a PromQL range query string over `[start_sec, end_sec]` with
      # `step_sec` into a `Colonnade::LogicalPlan`.
      #
      # ```
      # plan = planner.plan_range(
      #   "avg_over_time(cpu_usage[5m])",
      #   start_sec: 1_700_000_000.0,
      #   end_sec: 1_700_003_600.0,
      #   step_sec: 60.0,
      # )
      # ```
      def plan_range(
        promql : String,
        start_sec : Float64,
        end_sec : Float64,
        step_sec : Float64,
        tenant_id : String? = nil,
      ) : ::Colonnade::LogicalPlan
        raise ArgumentError.new("step must be > 0") if step_sec <= 0.0
        raise ArgumentError.new("end must be >= start") if end_sec < start_sec

        ast = Parser.parse(promql)
        start_ns = (start_sec * 1_000_000_000.0).to_i64
        end_ns = (end_sec * 1_000_000_000.0).to_i64
        step_ns = (step_sec * 1_000_000_000.0).to_i64
        raise ArgumentError.new("step_ns must be > 0") if step_ns <= 0_i64

        plan_expr(ast, start_ns, end_ns, step_ns, tenant_id)
      end

      # Compiles a parsed PromQL `Expr` AST into a `Colonnade::LogicalPlan`,
      # pushing aggregations, scalar filters, scalar arithmetic projections,
      # and topk/bottomk sorts/limits into native Colonnade relational operators
      # wherever semantically equivalent.
      def plan_expr(
        ast : Expr,
        start_ns : Int64,
        end_ns : Int64,
        step_ns : Int64? = nil,
        tenant_id : String? = nil,
        drop_metric_name : Bool = false,
      ) : ::Colonnade::LogicalPlan
        case ast
        when AggregateExpr
          # Push `sum`/`avg`/`min`/`max`/`count` (with `by` or `without`) into native `Plan::Aggregate`!
          if agg_func = PUSHABLE_AGG_MAP[ast.op]?
            rw = LabelRewrite.new(ast.grouping, ast.without?)
            child = build_prom_eval_plan(
              ast.expr, start_ns, end_ns, step_ns, tenant_id,
              label_rewrite: rw, drop_metric_name: false
            )
            group_exprs = [
              ::Colonnade::ColumnExpr.new("timestamp").as(::Colonnade::LogicalExpr),
              ::Colonnade::ColumnExpr.new("labels").as(::Colonnade::LogicalExpr),
            ]
            agg_expr = ::Colonnade::AggregateExpr.new(agg_func, ::Colonnade::ColumnExpr.new("value")).alias("value")
            agg_plan = ::Colonnade::Plan::Aggregate.new(child, group_exprs, [agg_expr.as(::Colonnade::LogicalExpr)])

            if ast.op == "count"
              # PromQL `count` yields Float64; cast Int64 COUNT to Float64 to keep canonical schema.
              return ::Colonnade::Plan::Projection.new(
                agg_plan,
                [
                  ::Colonnade::ColumnExpr.new("timestamp").as(::Colonnade::LogicalExpr),
                  ::Colonnade::ColumnExpr.new("labels").as(::Colonnade::LogicalExpr),
                  ::Colonnade::CastExpr.new(::Colonnade::ColumnExpr.new("value"), Arrow::DataType.float64).alias("value").as(::Colonnade::LogicalExpr),
                ],
              )
            end
            return agg_plan
          end

          # Push ungrouped instant `topk(k, expr)` / `bottomk(k, expr)` with literal k into `Filter -> Sort -> Limit`!
          if (ast.op == "topk" || ast.op == "bottomk") && step_ns.nil? && ast.grouping.empty? && !ast.without?
            if (p = ast.param) && p.is_a?(NumberLit)
              k_val = p.value
              if k_val.nan? || k_val < 1.0
                return ::Colonnade::Plan::EmptyRelation.new(PROMQL_SCHEMA)
              end
              k = k_val >= Int64::MAX.to_f64 ? Int64::MAX : k_val.to_i64
              inner = plan_expr(ast.expr, start_ns, end_ns, step_ns, tenant_id)
              not_nan = ::Colonnade::BinaryExpr.new(
                ::Colonnade::ColumnExpr.new("value"),
                ::Colonnade::BinaryOp::Eq,
                ::Colonnade::ColumnExpr.new("value"),
              )
              filtered = ::Colonnade::Plan::Filter.new(inner, not_nan)
              sorted = ::Colonnade::Plan::Sort.new(
                filtered,
                [
                  ::Colonnade::SortExpr.new(::Colonnade::ColumnExpr.new("value"), asc: ast.op == "bottomk"),
                  ::Colonnade::SortExpr.new(::Colonnade::ColumnExpr.new("labels"), asc: true),
                ],
              )
              return ::Colonnade::Plan::Limit.new(sorted, 0_i64, k)
            end
          end
        when UnaryExpr
          if ast.op == "+"
            return plan_expr(ast.expr, start_ns, end_ns, step_ns, tenant_id, drop_metric_name: drop_metric_name)
          elsif ast.op == "-" && !Evaluator.is_scalar_expr?(ast.expr)
            inner = plan_expr(ast.expr, start_ns, end_ns, step_ns, tenant_id, drop_metric_name: true)
            val_expr = ::Colonnade::BinaryExpr.new(
              ::Colonnade::LiteralExpr.new(::Colonnade::ScalarValue.from(-1.0)),
              ::Colonnade::BinaryOp::Mul,
              ::Colonnade::ColumnExpr.new("value"),
            ).alias("value")
            return ::Colonnade::Plan::Projection.new(
              inner,
              [
                ::Colonnade::ColumnExpr.new("timestamp").as(::Colonnade::LogicalExpr),
                ::Colonnade::ColumnExpr.new("labels").as(::Colonnade::LogicalExpr),
                val_expr.as(::Colonnade::LogicalExpr),
              ],
            )
          end
        when BinaryExpr
          # Push scalar filter comparison `vec <cmp> literal` (without `bool`) into `Plan::Filter`!
          if !ast.matching.return_bool? && (cmp_op = SCALAR_CMP_MAP[ast.op]?)
            if ast.rhs.is_a?(NumberLit) && !Evaluator.is_scalar_expr?(ast.lhs)
              inner = plan_expr(ast.lhs, start_ns, end_ns, step_ns, tenant_id, drop_metric_name: drop_metric_name)
              pred = ::Colonnade::BinaryExpr.new(
                ::Colonnade::ColumnExpr.new("value"),
                cmp_op,
                ::Colonnade::LiteralExpr.new(::Colonnade::ScalarValue.from(ast.rhs.as(NumberLit).value)),
              )
              return ::Colonnade::Plan::Filter.new(inner, pred)
            elsif ast.lhs.is_a?(NumberLit) && !Evaluator.is_scalar_expr?(ast.rhs)
              inner = plan_expr(ast.rhs, start_ns, end_ns, step_ns, tenant_id, drop_metric_name: drop_metric_name)
              pred = ::Colonnade::BinaryExpr.new(
                ::Colonnade::LiteralExpr.new(::Colonnade::ScalarValue.from(ast.lhs.as(NumberLit).value)),
                cmp_op,
                ::Colonnade::ColumnExpr.new("value"),
              )
              return ::Colonnade::Plan::Filter.new(inner, pred)
            end
          end

          # Push scalar arithmetic `vec (+|-|*|/) literal` into `Plan::Projection`!
          if arith_op = SCALAR_ARITH_MAP[ast.op]?
            if ast.rhs.is_a?(NumberLit) && !Evaluator.is_scalar_expr?(ast.lhs)
              inner = plan_expr(ast.lhs, start_ns, end_ns, step_ns, tenant_id, drop_metric_name: true)
              val_expr = ::Colonnade::BinaryExpr.new(
                ::Colonnade::ColumnExpr.new("value"),
                arith_op,
                ::Colonnade::LiteralExpr.new(::Colonnade::ScalarValue.from(ast.rhs.as(NumberLit).value)),
              ).alias("value")
              return ::Colonnade::Plan::Projection.new(
                inner,
                [
                  ::Colonnade::ColumnExpr.new("timestamp").as(::Colonnade::LogicalExpr),
                  ::Colonnade::ColumnExpr.new("labels").as(::Colonnade::LogicalExpr),
                  val_expr.as(::Colonnade::LogicalExpr),
                ],
              )
            elsif ast.lhs.is_a?(NumberLit) && !Evaluator.is_scalar_expr?(ast.rhs)
              inner = plan_expr(ast.rhs, start_ns, end_ns, step_ns, tenant_id, drop_metric_name: true)
              val_expr = ::Colonnade::BinaryExpr.new(
                ::Colonnade::LiteralExpr.new(::Colonnade::ScalarValue.from(ast.lhs.as(NumberLit).value)),
                arith_op,
                ::Colonnade::ColumnExpr.new("value"),
              ).alias("value")
              return ::Colonnade::Plan::Projection.new(
                inner,
                [
                  ::Colonnade::ColumnExpr.new("timestamp").as(::Colonnade::LogicalExpr),
                  ::Colonnade::ColumnExpr.new("labels").as(::Colonnade::LogicalExpr),
                  val_expr.as(::Colonnade::LogicalExpr),
                ],
              )
            end
          end
        end

        build_prom_eval_plan(
          ast, start_ns, end_ns, step_ns, tenant_id,
          label_rewrite: nil, drop_metric_name: drop_metric_name
        )
      end

      private def build_prom_eval_plan(
        ast : Expr,
        start_ns : Int64,
        end_ns : Int64,
        step_ns : Int64?,
        tenant_id : String?,
        label_rewrite : LabelRewrite?,
        drop_metric_name : Bool,
      ) : PromEvalPlan
        selectors = {} of String => {VectorSelector, Int64, Int64}
        Evaluator.collect_selectors(ast, start_ns, end_ns, start_ns, end_ns, @lookback_ns, selectors)

        bindings = Array(SelectorBinding).new(selectors.size)
        input_plans = Array(::Colonnade::LogicalPlan).new(selectors.size)

        selectors.each do |sel_key, (selector, fetch_start, fetch_end)|
          scan_plan, binding = build_selector_scan_plan(sel_key, selector, fetch_start, fetch_end, tenant_id)
          bindings << binding
          input_plans << scan_plan
        end

        PromEvalPlan.new(
          expr: ast,
          start_ns: start_ns,
          end_ns: end_ns,
          step_ns: step_ns,
          lookback_ns: @lookback_ns,
          bindings: bindings,
          input_plans: input_plans,
          label_rewrite: label_rewrite,
          drop_metric_name: drop_metric_name,
        )
      end

      private def build_selector_scan_plan(
        sel_key : String,
        selector : VectorSelector,
        fetch_start_ns : Int64,
        fetch_end_ns : Int64,
        tenant_id : String?,
      ) : {::Colonnade::LogicalPlan, SelectorBinding}
        ref = TableReference.parse(@table_schema.table_name)
        provider = @session.resolve_table(ref)
        raw_schema = provider.schema
        resolved = @table_schema.resolve_against(raw_schema)

        ts_col = resolved.timestamp_column
        val_col = resolved.value_column
        name_col = resolved.metric_name_column
        svc_col = resolved.service_name_column
        attrs_col = resolved.attributes_column
        tenant_col = resolved.tenant_id_column

        has_name = !raw_schema.index_of?(name_col).nil?
        has_svc = !svc_col.nil? && !raw_schema.index_of?(svc_col).nil?
        has_attrs = !attrs_col.nil? && !raw_schema.index_of?(attrs_col).nil?
        has_tenant = !tenant_col.nil? && !raw_schema.index_of?(tenant_col).nil?

        ts_field = raw_schema.field(ts_col)
        start_val = resolved.ns_to_table_ts(fetch_start_ns)
        end_val = resolved.ns_to_table_ts_ceil(fetch_end_ns)

        start_lit = make_timestamp_literal(ts_field.data_type, start_val)
        end_lit = make_timestamp_literal(ts_field.data_type, end_val)

        predicates = [
          ::Colonnade::BinaryExpr.new(::Colonnade::ColumnExpr.new(ts_col), ::Colonnade::BinaryOp::Gte, start_lit).as(::Colonnade::LogicalExpr),
          ::Colonnade::BinaryExpr.new(::Colonnade::ColumnExpr.new(ts_col), ::Colonnade::BinaryOp::Lte, end_lit).as(::Colonnade::LogicalExpr),
        ]

        if (tid = tenant_id) && has_tenant && tenant_col
          predicates << ::Colonnade::BinaryExpr.new(
            ::Colonnade::ColumnExpr.new(tenant_col),
            ::Colonnade::BinaryOp::Eq,
            ::Colonnade::LiteralExpr.new(::Colonnade::ScalarValue.from(tid)),
          )
        end

        metric_name = extract_metric_name(selector)
        if !metric_name.empty? && has_name
          predicates << ::Colonnade::BinaryExpr.new(
            ::Colonnade::ColumnExpr.new(name_col),
            ::Colonnade::BinaryOp::Eq,
            ::Colonnade::LiteralExpr.new(::Colonnade::ScalarValue.from(metric_name)),
          )
        end

        direct_cols = Set(String).new
        direct_cols.add(svc_col) if has_svc && svc_col
        direct_cols.add(tenant_col) if has_tenant && tenant_col
        extra_label_cols = [] of String
        resolved.label_columns.each do |lc|
          if !raw_schema.index_of?(lc).nil?
            direct_cols.add(lc)
            extra_label_cols << lc unless lc == svc_col || lc == name_col || lc == attrs_col
          end
        end
        raw_schema.fields.each do |f|
          if f.data_type.kind.utf8_view? && f.name != attrs_col && f.name != name_col
            direct_cols.add(f.name)
          end
        end

        selector.matchers.each do |m|
          next if m.name == "__name__"
          if direct_cols.includes?(m.name)
            if m.op.eq?
              predicates << ::Colonnade::BinaryExpr.new(
                ::Colonnade::ColumnExpr.new(m.name),
                ::Colonnade::BinaryOp::Eq,
                ::Colonnade::LiteralExpr.new(::Colonnade::ScalarValue.from(m.value)),
              )
            elsif m.op.neq?
              predicates << ::Colonnade::BinaryExpr.new(
                ::Colonnade::ColumnExpr.new(m.name),
                ::Colonnade::BinaryOp::Neq,
                ::Colonnade::LiteralExpr.new(::Colonnade::ScalarValue.from(m.value)),
              )
            end
          end
        end

        scan = ::Colonnade::Plan::TableScan.new(ref.to_s, provider)
        combined_pred = ::Colonnade::LogicalExpr.combine_conjuncts(predicates)
        filtered = combined_pred ? ::Colonnade::Plan::Filter.new(scan, combined_pred) : scan

        proj_names = [ts_col, val_col]
        proj_names << name_col if has_name
        proj_names << svc_col if has_svc && svc_col && !proj_names.includes?(svc_col)
        proj_names << attrs_col if has_attrs && attrs_col && !proj_names.includes?(attrs_col)
        extra_label_cols.each { |lc| proj_names << lc unless proj_names.includes?(lc) }

        proj_exprs = proj_names.map { |c| ::Colonnade::ColumnExpr.new(c).as(::Colonnade::LogicalExpr) }
        projected = ::Colonnade::Plan::Projection.new(filtered, proj_exprs)

        binding = SelectorBinding.new(sel_key, selector, resolved, extra_label_cols)
        {projected, binding}
      end

      private def make_timestamp_literal(dt : Arrow::DataType, value : Int64) : ::Colonnade::LiteralExpr
        if dt.kind.timestamp?
          ::Colonnade::LiteralExpr.new(
            ::Colonnade::ScalarValue.timestamp(value, dt.time_unit || Arrow::TimeUnit::Nanosecond, dt.timezone)
          )
        else
          ::Colonnade::LiteralExpr.new(::Colonnade::ScalarValue.from(value))
        end
      end

      private def extract_metric_name(selector : VectorSelector) : String
        return selector.metric_name unless selector.metric_name.empty?
        selector.matchers.each do |m|
          return m.value if m.name == "__name__" && m.op.eq?
        end
        ""
      end
    end
  end

  # Extends Colonnade's `PhysicalPlanner` to compile `PromQL::PromEvalPlan` nodes
  # into `PromQL::PromEvalExec` operators while delegating all standard relational
  # plans to the built-in planner.
  class PhysicalPlanner
    # Compiles `PromQL::PromEvalPlan` logical nodes into `PromQL::PromEvalExec`
    # physical operators and delegates all other plan nodes to the default planner.
    def create_physical_plan(
      plan : LogicalPlan,
      runtime_env : RuntimeEnv? = nil,
      config : SessionConfig? = nil,
    ) : ExecutionPlan
      if plan.is_a?(PromQL::PromEvalPlan)
        child_execs = plan.input_plans.map { |c| create_physical_plan(c, runtime_env, config) }
        return PromQL::PromEvalExec.new(
          expr: plan.expr,
          start_ns: plan.start_ns,
          end_ns: plan.end_ns,
          step_ns: plan.step_ns,
          lookback_ns: plan.lookback_ns,
          bindings: plan.bindings,
          input_execs: child_execs,
          label_rewrite: plan.label_rewrite,
          drop_metric_name: plan.drop_metric_name?,
        )
      end
      previous_def
    end
  end
end
