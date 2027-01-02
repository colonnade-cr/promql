require "json"
require "queryflow-engine"
require "queryflow-functions"
require "./ast"

module QueryFlow
  module PromQL
    # Shared O(S + T) vectorized PromQL AST evaluator used by both `Engine`
    # and the relational `PromEvalExec` physical operator.
    module Evaluator
      extend self

      # Sorted per-series sample cache with lazy prefix sums for $O(1)$ range
      # increase and sum queries.
      # :nodoc:
      class CachedSeries
        # Full Prometheus label set for this time series.
        getter labels : Hash(String, String)
        # Sorted sample timestamps in epoch nanoseconds.
        getter timestamps : Array(Int64)
        # Sample values aligned positionally with `#timestamps`.
        getter values : Array(Float64)
        # Returns `true` if any sample value is `NaN` or infinite.
        getter? has_non_finite : Bool
        # Returns `true` if any consecutive sample decreases (counter reset).
        getter? has_reset : Bool
        @prefix_inc : Array(Float64)? = nil
        @prefix_sum : Array(Float64)? = nil
        @labels_without_name : Hash(String, String)? = nil

        # Creates a `CachedSeries` from `{timestamp_ns, value}` tuples, sorting by timestamp if needed.
        def initialize(@labels : Hash(String, String), pts : Array({Int64, Float64}))
          n = pts.size
          sorted = true
          i = 1
          while i < n
            if pts.unsafe_fetch(i)[0] < pts.unsafe_fetch(i - 1)[0]
              sorted = false
              break
            end
            i += 1
          end
          pts.sort_by!(&.[0]) unless sorted

          @timestamps = Array(Int64).new(n)
          @values = Array(Float64).new(n)
          non_finite = false
          reset = false
          prev_val = 0.0
          pts.each_with_index do |(ts, val), idx|
            @timestamps << ts
            @values << val
            if !val.finite?
              non_finite = true
            elsif idx > 0 && val < prev_val
              reset = true
            end
            prev_val = val
          end
          @has_non_finite = non_finite
          @has_reset = reset
        end

        # Creates a `CachedSeries` directly from parallel `timestamps` and `values` arrays, sorting if `is_sorted` is `false`.
        def initialize(
          @labels : Hash(String, String),
          @timestamps : Array(Int64),
          @values : Array(Float64),
          is_sorted : Bool = false,
          @has_non_finite : Bool = false,
          @has_reset : Bool = false,
        )
          n = @timestamps.size
          if !is_sorted && n > 1
            order = Array(Int32).new(n) { |idx| idx }
            ts_arr = @timestamps
            order.sort! { |a, b| ts_arr.unsafe_fetch(a) <=> ts_arr.unsafe_fetch(b) }
            new_ts = Array(Int64).new(n)
            new_vals = Array(Float64).new(n)
            non_finite = false
            reset = false
            prev_val = 0.0
            order.each_with_index do |orig_idx, idx|
              new_ts << @timestamps.unsafe_fetch(orig_idx)
              v = @values.unsafe_fetch(orig_idx)
              new_vals << v
              if !v.finite?
                non_finite = true
              elsif idx > 0 && v < prev_val
                reset = true
              end
              prev_val = v
            end
            @timestamps = new_ts
            @values = new_vals
            @has_non_finite = non_finite
            @has_reset = reset
          end
        end

        # Returns a cached copy of `#labels` with `__name__` removed.
        def labels_without_name : Hash(String, String)
          if cached = @labels_without_name
            return cached
          end
          res = if @labels.has_key?("__name__")
                  d = @labels.dup
                  d.delete("__name__")
                  d
                else
                  @labels
                end
          @labels_without_name = res
          res
        end

        # Counter increase over `[left, right)` in O(1) (zero-allocation direct
        # difference when monotonic without counter resets, or lazy prefix sums).
        def range_increase(left : Int32, right : Int32) : Float64?
          n = right - left
          return nil if n < 2
          if !@has_reset && !@has_non_finite
            return @values.unsafe_fetch(right - 1) - @values.unsafe_fetch(left)
          end
          if @has_non_finite || n <= 8
            total = 0.0
            prev = @values.unsafe_fetch(left)
            i = left + 1
            while i < right
              curr = @values.unsafe_fetch(i)
              total += (curr < prev ? curr : (curr - prev))
              prev = curr
              i += 1
            end
            return total
          end
          pinc = @prefix_inc ||= build_prefix_inc
          pinc.unsafe_fetch(right - 1) - pinc.unsafe_fetch(left)
        end

        # Sum over `[left, right)` in O(1) via lazily computed prefix sums
        # (with direct scan fallback for tiny windows or non-finite values).
        def range_sum(left : Int32, right : Int32) : Float64
          n = right - left
          return 0.0 if n <= 0
          if @has_non_finite || n <= 8
            acc = 0.0
            i = left
            while i < right
              acc += @values.unsafe_fetch(i)
              i += 1
            end
            return acc
          end
          psum = @prefix_sum ||= build_prefix_sum
          left == 0 ? psum.unsafe_fetch(right - 1) : (psum.unsafe_fetch(right - 1) - psum.unsafe_fetch(left - 1))
        end

        # Lazily computes cumulative counter-reset-adjusted increases across `#values`.
        private def build_prefix_inc : Array(Float64)
          n = @values.size
          arr = Array(Float64).new(n)
          return arr if n == 0
          acc = 0.0
          arr << 0.0
          i = 1
          while i < n
            prev = @values.unsafe_fetch(i - 1)
            val = @values.unsafe_fetch(i)
            acc += (val < prev ? val : (val - prev))
            arr << acc
            i += 1
          end
          arr
        end

        # Lazily computes inclusive prefix sums across `#values`.
        private def build_prefix_sum : Array(Float64)
          n = @values.size
          arr = Array(Float64).new(n)
          acc = 0.0
          i = 0
          while i < n
            acc += @values.unsafe_fetch(i)
            arr << acc
            i += 1
          end
          arr
        end
      end

      # Amortized $O(1)$ sliding-window index cursor with an optional monotonic
      # deque for `min_over_time` and `max_over_time`.
      # :nodoc:
      class WindowCursor
        # Inclusive left sample index of the current sliding window.
        property left : Int32 = 0
        # Exclusive right sample index of the current sliding window.
        property right : Int32 = 0
        # Last evaluation timestamp in nanoseconds (used to detect non-monotonic resets).
        property last_eval_ns : Int64 = Int64::MIN
        # Monotonic index deque tracking current window minima or maxima.
        getter deque = Deque(Int32).new

        # Resets window bounds and clears the monotonic deque.
        def reset : Nil
          @left = 0
          @right = 0
          @last_eval_ns = Int64::MIN
          @deque.clear
        end

        # Advances `[left, right)` to cover `[window_start, eval_ns]` in O(1) amortized.
        def advance(ts : Array(Int64), window_start : Int64, eval_ns : Int64) : Nil
          reset if eval_ns < @last_eval_ns
          @last_eval_ns = eval_ns
          n = ts.size
          while @right < n && ts[@right] <= eval_ns
            @right += 1
          end
          while @left < @right && ts[@left] < window_start
            @left += 1
          end
        end

        # Advances `[left, right)` while maintaining a monotonic deque for
        # O(1) amortized `min_over_time` (`is_min: true`) or `max_over_time`.
        def advance_extremum(
          ts : Array(Int64),
          vals : Array(Float64),
          window_start : Int64,
          eval_ns : Int64,
          is_min : Bool,
        ) : Nil
          reset if eval_ns < @last_eval_ns
          @last_eval_ns = eval_ns
          n = ts.size
          while @right < n && ts[@right] <= eval_ns
            v = vals[@right]
            if is_min
              while !@deque.empty? && vals[@deque.last] >= v
                @deque.pop
              end
            else
              while !@deque.empty? && vals[@deque.last] <= v
                @deque.pop
              end
            end
            @deque.push(@right)
            @right += 1
          end
          while @left < @right && ts[@left] < window_start
            @left += 1
          end
          while !@deque.empty? && @deque.first < @left
            @deque.shift
          end
        end
      end

      # Per-query evaluation context holding prefetched selector series and
      # reusable sliding-window cursors across evaluation steps.
      # :nodoc:
      class RangeEvalContext
        # Map from canonical selector cache key to prefetched `CachedSeries`.
        getter selector_data : Hash(String, Array(CachedSeries))
        # Outer query start timestamp in epoch nanoseconds (used by `@ start()`).
        getter query_start_ns : Int64
        # Outer query end timestamp in epoch nanoseconds (used by `@ end()`).
        getter query_end_ns : Int64
        # Instant-vector lookback delta in nanoseconds.
        getter lookback_ns : Int64
        # Per-selector-node instant-vector cursor arrays and last evaluation timestamps.
        getter vector_cursors = {} of UInt64 => {Array(Int32), Int64}
        # Per-call-node matrix sliding-window cursor arrays.
        getter matrix_cursors = {} of UInt64 => Array(WindowCursor)

        # Creates a `RangeEvalContext` over prefetched `selector_data` and query time bounds.
        def initialize(
          @selector_data : Hash(String, Array(CachedSeries)),
          @query_start_ns : Int64 = 0_i64,
          @query_end_ns : Int64 = 0_i64,
          @lookback_ns : Int64 = Engine::DEFAULT_LOOKBACK_NS,
        )
        end

        # Returns a new context sharing `#selector_data` with independent cursor state for subqueries.
        def fork_cursors : RangeEvalContext
          RangeEvalContext.new(@selector_data, @query_start_ns, @query_end_ns, @lookback_ns)
        end

        # Returns the prefetched `CachedSeries` array for `sel_key`, or an empty array.
        def series_for(sel_key : String) : Array(CachedSeries)
          @selector_data[sel_key]? || [] of CachedSeries
        end

        # Returns or initializes the per-series cursor index array for `node_id`, resetting if `eval_ns` moves backwards.
        def vector_cursor_array(node_id : UInt64, count : Int32, eval_ns : Int64) : Array(Int32)
          if entry = @vector_cursors[node_id]?
            arr, last_ts = entry
            if eval_ns < last_ts
              arr.fill(0)
            end
            @vector_cursors[node_id] = {arr, eval_ns}
            arr
          else
            arr = Array(Int32).new(count, 0)
            @vector_cursors[node_id] = {arr, eval_ns}
            arr
          end
        end

        # Returns or initializes the per-series `WindowCursor` array for range call `node_id`.
        def matrix_cursor_array(node_id : UInt64, count : Int32) : Array(WindowCursor)
          @matrix_cursors[node_id] ||= Array(WindowCursor).new(count) { WindowCursor.new }
        end
      end

      # Builds a deterministic cache key from `selector`'s metric name and sorted matchers.
      # :nodoc:
      def selector_cache_key(selector : VectorSelector) : String
        String.build do |io|
          io << selector.metric_name << '\0'
          sorted = selector.matchers.sort_by { |m| {m.name, m.op.value, m.value} }
          sorted.each do |m|
            io << m.name << '\u0001' << m.op.value << '\u0001' << m.value << '\0'
          end
        end
      end

      # Recursively walks `expr` and records the widest required `[start_ns, end_ns]` fetch window for every unique selector.
      # :nodoc:
      def collect_selectors(
        expr : Expr,
        cur_start_ns : Int64,
        cur_end_ns : Int64,
        query_start_ns : Int64,
        query_end_ns : Int64,
        lookback_ns : Int64,
        collected : Hash(String, {VectorSelector, Int64, Int64}),
      ) : Nil
        case expr
        when VectorSelector
          eff_start, eff_end = resolve_window_bounds(
            cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, expr.offset_ns, expr.at_modifier
          )
          record_selector_window(expr, eff_start - lookback_ns, eff_end, collected)
        when MatrixSelector
          eff_start, eff_end = resolve_window_bounds(
            cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, expr.offset_ns, expr.at_modifier
          )
          record_selector_window(expr.selector, eff_start - expr.range_ns - lookback_ns, eff_end, collected)
        when SubqueryExpr
          eff_start, eff_end = resolve_window_bounds(
            cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, expr.offset_ns, expr.at_modifier
          )
          sub_step_ns = expr.step_ns || DEFAULT_SUBQUERY_STEP_NS
          collect_selectors(
            expr.expr,
            eff_start - expr.range_ns - sub_step_ns,
            eff_end,
            query_start_ns,
            query_end_ns,
            lookback_ns,
            collected,
          )
        when CallExpr
          expr.args.each do |a|
            collect_selectors(a, cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, lookback_ns, collected)
          end
        when AggregateExpr
          if p = expr.param
            collect_selectors(p, cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, lookback_ns, collected)
          end
          collect_selectors(expr.expr, cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, lookback_ns, collected)
        when UnaryExpr
          collect_selectors(expr.expr, cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, lookback_ns, collected)
        when BinaryExpr
          collect_selectors(expr.lhs, cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, lookback_ns, collected)
          collect_selectors(expr.rhs, cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, lookback_ns, collected)
        end
      end

      # Evaluates a PromQL AST `expr` at `eval_ns` (`eval_sec`) against prefetched data in `ctx`.
      # :nodoc:
      def eval_expr(
        expr : Expr,
        eval_ns : Int64,
        eval_sec : Float64,
        cancel : CancellationToken,
        ctx : RangeEvalContext,
      ) : Array(InstantSample)
        case expr
        when NumberLit
          [InstantSample.new({} of String => String, eval_sec, expr.value)]
        when VectorSelector
          eff_eval_ns = apply_time_modifiers(eval_ns, expr.offset_ns, expr.at_modifier, ctx)
          series_list = ctx.series_for(selector_cache_key(expr))
          cursors = ctx.vector_cursor_array(expr.object_id, series_list.size, eff_eval_ns)
          lookback_start = eff_eval_ns - ctx.lookback_ns
          out = [] of InstantSample
          series_list.each_with_index do |series, idx|
            ts = series.timestamps
            n = ts.size
            r = cursors[idx]
            while r < n && ts[r] <= eff_eval_ns
              r += 1
            end
            cursors[idx] = r
            if r > 0 && ts[r - 1] >= lookback_start
              out << InstantSample.new(series.labels, eval_sec, series.values[r - 1])
            end
          end
          out
        when CallExpr
          eval_call(expr, eval_ns, eval_sec, cancel, ctx)
        when AggregateExpr
          eval_aggregate(expr, eval_ns, eval_sec, cancel, ctx)
        when UnaryExpr
          inner = eval_expr(expr.expr, eval_ns, eval_sec, cancel, ctx)
          if expr.op == "-"
            out = Array(InstantSample).new(inner.size)
            inner.each do |s|
              lbls = s.labels
              if lbls.has_key?("__name__")
                lbls = lbls.dup
                lbls.delete("__name__")
              end
              out << InstantSample.new(lbls, eval_sec, -s.value)
            end
            out
          elsif expr.op == "+"
            inner
          else
            raise ParseError.new("Unsupported unary op: #{expr.op}")
          end
        when BinaryExpr
          eval_binary(expr, eval_ns, eval_sec, cancel, ctx)
        else
          raise ParseError.new("Unsupported PromQL expression: #{expr.class}")
        end
      end

      # Computes the grouped label set for `labels` according to PromQL `by`/`without`
      # semantics, omitting `__name__` when `without` is `true`.
      #
      # ```
      # grouped = QueryFlow::PromQL::Evaluator.group_labels_for(
      #   {"__name__" => "http_requests_total", "service" => "api", "host" => "a"},
      #   ["service"],
      #   without: false,
      # )
      # # => {"service" => "api"}
      # ```
      def group_labels_for(
        labels : Hash(String, String),
        grouping : Array(String),
        without : Bool,
      ) : Hash(String, String)
        grp_lbls = {} of String => String
        if without
          labels.each do |k, v|
            next if k == "__name__" || grouping.includes?(k)
            grp_lbls[k] = v
          end
        else
          grouping.each do |k|
            if v = labels[k]?
              grp_lbls[k] = v
            end
          end
        end
        grp_lbls
      end

      # Returns `true` when `labels` satisfies `selector`'s metric name and all label matchers.
      def matches_selector?(labels : Hash(String, String), selector : VectorSelector) : Bool
        if !selector.metric_name.empty? && labels["__name__"]? != selector.metric_name
          return false
        end
        selector.matchers.all?(&.matches?(labels))
      end

      # Builds a deterministic NUL-delimited hash key representing `labels`.
      def label_set_key(labels : Hash(String, String)) : String
        return "" if labels.empty?
        String.build do |io|
          labels.keys.sort.each do |k|
            io << k << '=' << labels[k] << '\0'
          end
        end
      end

      # Assembles a Prometheus label map from row columns (`name`, `service_name`,
      # `attrs_json`, and any `extra_labels`).
      def build_row_labels(
        name : String,
        service_name : String,
        attrs_json : String,
        extra_labels : Hash(String, String)? = nil,
      ) : Hash(String, String)
        lbls = {} of String => String
        lbls["__name__"] = name unless name.empty?
        lbls["service_name"] = service_name unless service_name.empty?
        unless attrs_json.empty? || attrs_json == "{}"
          begin
            if h = JSON.parse(attrs_json).as_h?
              h.each { |k, v| lbls[k] = PromQL.json_any_to_string(v) }
            end
          rescue JSON::ParseException
          end
        end
        if ex = extra_labels
          ex.each { |k, v| lbls[k] = v unless v.empty? }
        end
        lbls
      end

      # Reads a numeric sample value at `row` from `col` coerced to `Float64`.
      # :nodoc:
      def read_numeric_value(col : Arrow::ColumnArray, row : Int32) : Float64
        case col
        when Arrow::Float64Array then col.raw_value(row)
        when Arrow::Float32Array then col.raw_value(row).to_f64
        when Arrow::Int64Array   then col.raw_value(row).to_f64
        when Arrow::Int32Array   then col.raw_value(row).to_f64
        when Arrow::Int16Array   then col.raw_value(row).to_f64
        when Arrow::Int8Array    then col.raw_value(row).to_f64
        when Arrow::UInt64Array  then col.raw_value(row).to_f64
        when Arrow::UInt32Array  then col.raw_value(row).to_f64
        else
          raise QueryFlow::Error.new("Unsupported metric value column type: #{col.data_type}")
        end
      end

      # Reads a sample timestamp at `row` from `col` converted to epoch nanoseconds via `table_schema`.
      # :nodoc:
      def read_timestamp_ns(col : Arrow::ColumnArray, row : Int32, table_schema : MetricTableSchema) : Int64
        raw = case col
              when Arrow::Int64Array  then col.raw_value(row)
              when Arrow::Int32Array  then col.raw_value(row).to_i64
              when Arrow::UInt64Array then col.raw_value(row).to_i64
              else
                raise QueryFlow::Error.new("Unsupported metric timestamp column type: #{col.data_type}")
              end
        table_schema.table_ts_to_ns(raw)
      end

      # Yields each active physical row index in `batch`, honoring any selection vector.
      # :nodoc:
      def each_logical_row(batch : Arrow::RecordBatch, & : Int32 ->) : Nil
        if sel = batch.selection
          sel_ptr = sel.indices_ptr
          sel.length.times { |k| yield sel_ptr[k].to_i32 }
        else
          batch.physical_row_count.times { |r| yield r }
        end
      end

      # Computes effective `[start_ns, end_ns]` bounds after applying PromQL `offset` and `@` modifiers.
      private def resolve_window_bounds(
        cur_start_ns : Int64,
        cur_end_ns : Int64,
        query_start_ns : Int64,
        query_end_ns : Int64,
        offset_ns : Int64,
        at_mod : AtModifier,
      ) : {Int64, Int64}
        if at_mod.none?
          {cur_start_ns - offset_ns, cur_end_ns - offset_ns}
        else
          ts = at_mod.resolve(cur_start_ns, query_start_ns, query_end_ns) - offset_ns
          {ts, ts}
        end
      end

      # Merges `[win_start, win_end]` into the accumulated fetch bounds for `selector` in `collected`.
      private def record_selector_window(
        selector : VectorSelector,
        win_start : Int64,
        win_end : Int64,
        collected : Hash(String, {VectorSelector, Int64, Int64}),
      ) : Nil
        key = selector_cache_key(selector)
        if existing = collected[key]?
          collected[key] = {existing[0], Math.min(existing[1], win_start), Math.max(existing[2], win_end)}
        else
          collected[key] = {selector, win_start, win_end}
        end
      end

      # Applies PromQL `@` and `offset` modifiers to `eval_ns` using query bounds from `ctx`.
      # :nodoc:
      def apply_time_modifiers(
        eval_ns : Int64,
        offset_ns : Int64,
        at_mod : AtModifier,
        ctx : RangeEvalContext,
      ) : Int64
        at_mod.resolve(eval_ns, ctx.query_start_ns, ctx.query_end_ns) - offset_ns
      end

      # Evaluates a PromQL `SubqueryExpr` across its stepped range window into `CachedSeries` entries.
      private def eval_subquery(
        sub : SubqueryExpr,
        eval_ns : Int64,
        cancel : CancellationToken,
        ctx : RangeEvalContext,
      ) : {Array(CachedSeries), Int64}
        eff_eval_ns = apply_time_modifiers(eval_ns, sub.offset_ns, sub.at_modifier, ctx)
        step_ns = sub.step_ns || DEFAULT_SUBQUERY_STEP_NS
        num_steps = sub.range_ns // step_ns
        first_ns = eff_eval_ns - num_steps * step_ns

        sub_ctx = ctx.fork_cursors
        by_key = {} of String => {Hash(String, String), Array({Int64, Float64})}

        t_ns = first_ns
        while t_ns <= eff_eval_ns
          cancel.check!
          t_sec = t_ns.to_f64 / 1_000_000_000.0
          samples = eval_expr(sub.expr, t_ns, t_sec, cancel, sub_ctx)
          samples.each do |s|
            key = label_set_key(s.labels)
            entry = by_key[key]?
            unless entry
              entry = {s.labels, [] of {Int64, Float64}}
              by_key[key] = entry
            end
            entry[1] << {t_ns, s.value}
          end
          t_ns += step_ns
        end

        result = Array(CachedSeries).new(by_key.size)
        by_key.each_value do |(lbls, pts)|
          next if pts.empty?
          result << CachedSeries.new(lbls, pts)
        end
        {result, eff_eval_ns}
      end

      # Evaluates a range-vector function call over either a `MatrixSelector` or `SubqueryExpr`.
      private def eval_range_call(
        expr : CallExpr,
        range_arg : Expr,
        eval_ns : Int64,
        eval_sec : Float64,
        cancel : CancellationToken,
        ctx : RangeEvalContext,
        extra_param : Float64 = 0.0,
      ) : Array(InstantSample)
        case range_arg
        when MatrixSelector
          eff_eval_ns = apply_time_modifiers(eval_ns, range_arg.offset_ns, range_arg.at_modifier, ctx)
          series_list = ctx.series_for(selector_cache_key(range_arg.selector))
          cursors = ctx.matrix_cursor_array(expr.object_id, series_list.size)
          window_start = eff_eval_ns - range_arg.range_ns
          is_min = expr.func == "min_over_time"
          is_max = expr.func == "max_over_time"

          out = [] of InstantSample
          series_list.each_with_index do |series, idx|
            cursor = cursors[idx]
            ts = series.timestamps
            vals = series.values
            if (is_min || is_max) && !series.has_non_finite?
              cursor.advance_extremum(ts, vals, window_start, eff_eval_ns, is_min)
            else
              cursor.advance(ts, window_start, eff_eval_ns)
            end

            left = cursor.left
            right = cursor.right
            next if right <= left

            computed = compute_range_value(
              expr.func, series, left, right, eff_eval_ns, extra_param,
              use_cursor_deque: true, cursor: cursor
            )
            if v = computed
              out << InstantSample.new(series.labels_without_name, eval_sec, v)
            end
          end
          out
        when SubqueryExpr
          series_list, eff_eval_ns = eval_subquery(range_arg, eval_ns, cancel, ctx)
          out = [] of InstantSample
          series_list.each do |series|
            n = series.timestamps.size
            next if n <= 0
            computed = compute_range_value(
              expr.func, series, 0, n, eff_eval_ns, extra_param,
              use_cursor_deque: false, cursor: nil
            )
            if v = computed
              out << InstantSample.new(series.labels_without_name, eval_sec, v)
            end
          end
          out
        else
          raise ParseError.new("#{expr.func} requires a range vector or subquery argument")
        end
      end

      # Computes a single PromQL range function (`rate`, `irate`, `increase`, `*_over_time`, `deriv`, `predict_linear`, etc.) over `[left, right)`.
      # :nodoc:
      def compute_range_value(
        func : String,
        series : CachedSeries,
        left : Int32,
        right : Int32,
        eff_eval_ns : Int64,
        extra_param : Float64,
        use_cursor_deque : Bool = false,
        cursor : WindowCursor? = nil,
      ) : Float64?
        count = right - left
        return nil if count <= 0
        ts = series.timestamps
        vals = series.values

        case func
        when "rate"
          if count >= 2
            dt_ns = ts[right - 1] - ts[left]
            if dt_ns > 0_i64
              if inc = series.range_increase(left, right)
                inc / (dt_ns.to_f64 / 1_000_000_000.0)
              end
            end
          end
        when "irate"
          if count >= 2
            dt_ns = ts[right - 1] - ts[right - 2]
            if dt_ns > 0_i64
              prev = vals[right - 2]
              curr = vals[right - 1]
              diff = curr < prev ? curr : (curr - prev)
              diff / (dt_ns.to_f64 / 1_000_000_000.0)
            end
          end
        when "increase"
          series.range_increase(left, right)
        when "delta"
          count >= 2 ? (vals[right - 1] - vals[left]) : nil
        when "idelta"
          count >= 2 ? (vals[right - 1] - vals[right - 2]) : nil
        when "avg_over_time"
          series.range_sum(left, right) / count.to_f64
        when "sum_over_time"
          series.range_sum(left, right)
        when "min_over_time"
          if use_cursor_deque && !series.has_non_finite? && (cur = cursor) && !cur.deque.empty?
            vals[cur.deque.first]
          else
            m = vals[left]
            i = left + 1
            while i < right
              v = vals[i]
              m = v if m.nan? || (!v.nan? && v < m)
              i += 1
            end
            m
          end
        when "max_over_time"
          if use_cursor_deque && !series.has_non_finite? && (cur = cursor) && !cur.deque.empty?
            vals[cur.deque.first]
          else
            m = vals[left]
            i = left + 1
            while i < right
              v = vals[i]
              m = v if m.nan? || (!v.nan? && v > m)
              i += 1
            end
            m
          end
        when "count_over_time"
          count.to_f64
        when "last_over_time"
          vals[right - 1]
        when "present_over_time"
          1.0
        when "stddev_over_time", "stdvar_over_time"
          mean = series.range_sum(left, right) / count.to_f64
          var_sum = 0.0
          i = left
          while i < right
            d = vals[i] - mean
            var_sum += d * d
            i += 1
          end
          variance = var_sum / count.to_f64
          func == "stdvar_over_time" ? variance : Math.sqrt(variance)
        when "quantile_over_time"
          slice = Array(Float64).new(count) { |k| vals[left + k] }
          compute_quantile(extra_param, slice)
        when "changes"
          cnt = 0.0
          prev = vals[left]
          i = left + 1
          while i < right
            curr = vals[i]
            if curr != prev && !(curr.nan? && prev.nan?)
              cnt += 1.0
            end
            prev = curr
            i += 1
          end
          cnt
        when "resets"
          cnt = 0.0
          prev = vals[left]
          i = left + 1
          while i < right
            curr = vals[i]
            cnt += 1.0 if curr < prev
            prev = curr
            i += 1
          end
          cnt
        when "deriv"
          if count >= 2
            t0 = ts[left]
            sum_x = 0.0
            sum_y = 0.0
            i = left
            while i < right
              sum_x += (ts[i] - t0).to_f64 / 1_000_000_000.0
              sum_y += vals[i]
              i += 1
            end
            n_f = count.to_f64
            mean_x = sum_x / n_f
            mean_y = sum_y / n_f
            cov_xy = 0.0
            var_x = 0.0
            i = left
            while i < right
              dx = (ts[i] - t0).to_f64 / 1_000_000_000.0 - mean_x
              dy = vals[i] - mean_y
              cov_xy += dx * dy
              var_x += dx * dx
              i += 1
            end
            var_x == 0.0 ? Float64::NAN : (cov_xy / var_x)
          end
        when "predict_linear"
          if count >= 2
            t0 = ts[left]
            sum_x = 0.0
            sum_y = 0.0
            i = left
            while i < right
              sum_x += (ts[i] - t0).to_f64 / 1_000_000_000.0
              sum_y += vals[i]
              i += 1
            end
            n_f = count.to_f64
            mean_x = sum_x / n_f
            mean_y = sum_y / n_f
            cov_xy = 0.0
            var_x = 0.0
            i = left
            while i < right
              dx = (ts[i] - t0).to_f64 / 1_000_000_000.0 - mean_x
              dy = vals[i] - mean_y
              cov_xy += dx * dy
              var_x += dx * dx
              i += 1
            end
            if var_x == 0.0
              Float64::NAN
            else
              slope = cov_xy / var_x
              x_target = (eff_eval_ns - t0).to_f64 / 1_000_000_000.0 + extra_param
              mean_y + slope * (x_target - mean_x)
            end
          end
        else
          nil
        end
      end

      # Computes the linearly interpolated PromQL quantile `q` (in `[0, 1]`) over `vals`.
      private def compute_quantile(q : Float64, vals : Array(Float64)) : Float64
        return Float64::NAN if q.nan?
        return -Float64::INFINITY if q < 0.0
        return Float64::INFINITY if q > 1.0
        clean = vals.reject(&.nan?)
        return Float64::NAN if clean.empty?
        clean.sort!
        n = clean.size
        return clean[0] if n == 1
        rank = q * (n - 1).to_f64
        lo = rank.floor.to_i32
        hi = Math.min(lo + 1, n - 1)
        frac = rank - lo.to_f64
        clean[lo] + frac * (clean[hi] - clean[lo])
      end

      # Rounds `v` to the nearest multiple of `to_nearest` using Prometheus tie-breaking semantics.
      private def round_promql(v : Float64, to_nearest : Float64) : Float64
        return v if v.nan? || v.infinite?
        return Float64::NAN if to_nearest.nan?
        return v if to_nearest == 0.0
        step = to_nearest.abs
        if step >= 1.0
          (v / step + 0.5).floor * step
        else
          inv = 1.0 / step
          (v * inv + 0.5).floor / inv
        end
      end

      # Extracts unambiguous `=` label matchers from `sel` for `absent` / `absent_over_time` output labels.
      private def extract_absent_labels(sel : VectorSelector) : Hash(String, String)
        name_counts = {} of String => Int32
        sel.matchers.each do |m|
          next if m.name == "__name__"
          name_counts[m.name] = (name_counts[m.name]? || 0) + 1
        end
        lbls = {} of String => String
        sel.matchers.each do |m|
          next unless m.op.eq?
          next if m.name == "__name__" || m.value.empty?
          next unless name_counts[m.name]? == 1
          lbls[m.name] = m.value
        end
        lbls
      end

      # Evaluates `arg` and extracts its scalar `Float64` value, raising `ParseError` if empty.
      private def eval_scalar_arg(
        arg : Expr,
        eval_ns : Int64,
        eval_sec : Float64,
        cancel : CancellationToken,
        ctx : RangeEvalContext,
        desc : String,
      ) : Float64
        vec = eval_expr(arg, eval_ns, eval_sec, cancel, ctx)
        raise ParseError.new("#{desc} must be a scalar") if vec.empty?
        vec[0].value
      end

      # Applies a scalar transform block to every sample in `vec`, stripping `__name__` from output labels.
      private def map_instant_vector(
        vec : Array(InstantSample),
        eval_sec : Float64,
        & : Float64 -> Float64
      ) : Array(InstantSample)
        out = Array(InstantSample).new(vec.size)
        vec.each do |s|
          lbls = s.labels.dup
          lbls.delete("__name__")
          out << InstantSample.new(lbls, eval_sec, yield s.value)
        end
        out
      end

      # Dispatches a PromQL `CallExpr` to the appropriate range, math, sorting, label, or histogram function.
      private def eval_call(
        expr : CallExpr,
        eval_ns : Int64,
        eval_sec : Float64,
        cancel : CancellationToken,
        ctx : RangeEvalContext,
      ) : Array(InstantSample)
        case expr.func
        when "rate", "irate", "increase", "delta", "idelta",
             "avg_over_time", "sum_over_time", "min_over_time", "max_over_time", "count_over_time",
             "last_over_time", "present_over_time", "stddev_over_time", "stdvar_over_time",
             "changes", "resets", "deriv"
          unless expr.args.size == 1
            raise ParseError.new("#{expr.func} requires a single range vector argument")
          end
          eval_range_call(expr, expr.args[0], eval_ns, eval_sec, cancel, ctx)
        when "quantile_over_time"
          unless expr.args.size == 2
            raise ParseError.new("quantile_over_time expects 2 arguments (quantile, range_vector)")
          end
          q = eval_scalar_arg(expr.args[0], eval_ns, eval_sec, cancel, ctx, "quantile_over_time first argument")
          eval_range_call(expr, expr.args[1], eval_ns, eval_sec, cancel, ctx, extra_param: q)
        when "predict_linear"
          unless expr.args.size == 2
            raise ParseError.new("predict_linear expects 2 arguments (range_vector, t)")
          end
          t = eval_scalar_arg(expr.args[1], eval_ns, eval_sec, cancel, ctx, "predict_linear second argument")
          eval_range_call(expr, expr.args[0], eval_ns, eval_sec, cancel, ctx, extra_param: t)
        when "absent_over_time"
          unless expr.args.size == 1
            raise ParseError.new("absent_over_time expects 1 range vector argument")
          end
          arg = expr.args[0]
          present = eval_range_call(CallExpr.new("present_over_time", [arg]), arg, eval_ns, eval_sec, cancel, ctx)
          return [] of InstantSample unless present.empty?
          lbls = arg.is_a?(MatrixSelector) ? extract_absent_labels(arg.selector) : ({} of String => String)
          [InstantSample.new(lbls, eval_sec, 1.0)]
        when "absent"
          unless expr.args.size == 1
            raise ParseError.new("absent expects 1 argument")
          end
          vec = eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx)
          return [] of InstantSample unless vec.empty?
          arg = expr.args[0]
          lbls = arg.is_a?(VectorSelector) ? extract_absent_labels(arg) : ({} of String => String)
          [InstantSample.new(lbls, eval_sec, 1.0)]
        when "clamp"
          unless expr.args.size == 3
            raise ParseError.new("clamp expects 3 arguments (vector, min, max)")
          end
          vec = eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx)
          min_v = eval_scalar_arg(expr.args[1], eval_ns, eval_sec, cancel, ctx, "clamp min argument")
          max_v = eval_scalar_arg(expr.args[2], eval_ns, eval_sec, cancel, ctx, "clamp max argument")
          return [] of InstantSample if min_v > max_v
          map_instant_vector(vec, eval_sec) do |v|
            if min_v.nan? || max_v.nan?
              Float64::NAN
            elsif v.nan?
              Float64::NAN
            elsif v < min_v
              min_v
            elsif v > max_v
              max_v
            else
              v
            end
          end
        when "clamp_min"
          unless expr.args.size == 2
            raise ParseError.new("clamp_min expects 2 arguments (vector, min)")
          end
          vec = eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx)
          min_v = eval_scalar_arg(expr.args[1], eval_ns, eval_sec, cancel, ctx, "clamp_min min argument")
          map_instant_vector(vec, eval_sec) do |v|
            if min_v.nan? || v.nan?
              Float64::NAN
            else
              v < min_v ? min_v : v
            end
          end
        when "clamp_max"
          unless expr.args.size == 2
            raise ParseError.new("clamp_max expects 2 arguments (vector, max)")
          end
          vec = eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx)
          max_v = eval_scalar_arg(expr.args[1], eval_ns, eval_sec, cancel, ctx, "clamp_max max argument")
          map_instant_vector(vec, eval_sec) do |v|
            if max_v.nan? || v.nan?
              Float64::NAN
            else
              v > max_v ? max_v : v
            end
          end
        when "abs"
          raise ParseError.new("abs expects 1 argument") unless expr.args.size == 1
          map_instant_vector(eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx), eval_sec, &.abs)
        when "ceil"
          raise ParseError.new("ceil expects 1 argument") unless expr.args.size == 1
          map_instant_vector(eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx), eval_sec, &.ceil)
        when "floor"
          raise ParseError.new("floor expects 1 argument") unless expr.args.size == 1
          map_instant_vector(eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx), eval_sec, &.floor)
        when "round"
          unless expr.args.size == 1 || expr.args.size == 2
            raise ParseError.new("round expects 1 or 2 arguments (vector[, to_nearest])")
          end
          vec = eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx)
          to_nearest = expr.args.size == 2 ? eval_scalar_arg(expr.args[1], eval_ns, eval_sec, cancel, ctx, "round second argument") : 1.0
          map_instant_vector(vec, eval_sec) { |v| round_promql(v, to_nearest) }
        when "sgn"
          raise ParseError.new("sgn expects 1 argument") unless expr.args.size == 1
          map_instant_vector(eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx), eval_sec) do |v|
            if v.nan?
              Float64::NAN
            elsif v > 0.0
              1.0
            elsif v < 0.0
              -1.0
            else
              0.0
            end
          end
        when "sqrt"
          raise ParseError.new("sqrt expects 1 argument") unless expr.args.size == 1
          map_instant_vector(eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx), eval_sec) do |v|
            v < 0.0 ? Float64::NAN : Math.sqrt(v)
          end
        when "ln"
          raise ParseError.new("ln expects 1 argument") unless expr.args.size == 1
          map_instant_vector(eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx), eval_sec) do |v|
            if v.nan? || v < 0.0
              Float64::NAN
            elsif v == 0.0
              -Float64::INFINITY
            else
              Math.log(v)
            end
          end
        when "log2"
          raise ParseError.new("log2 expects 1 argument") unless expr.args.size == 1
          map_instant_vector(eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx), eval_sec) do |v|
            if v.nan? || v < 0.0
              Float64::NAN
            elsif v == 0.0
              -Float64::INFINITY
            else
              Math.log2(v)
            end
          end
        when "log10"
          raise ParseError.new("log10 expects 1 argument") unless expr.args.size == 1
          map_instant_vector(eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx), eval_sec) do |v|
            if v.nan? || v < 0.0
              Float64::NAN
            elsif v == 0.0
              -Float64::INFINITY
            else
              Math.log10(v)
            end
          end
        when "exp"
          raise ParseError.new("exp expects 1 argument") unless expr.args.size == 1
          map_instant_vector(eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx), eval_sec) { |v| Math.exp(v) }
        when "scalar"
          raise ParseError.new("scalar expects 1 argument") unless expr.args.size == 1
          vec = eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx)
          val = vec.size == 1 ? vec[0].value : Float64::NAN
          [InstantSample.new({} of String => String, eval_sec, val)]
        when "vector"
          raise ParseError.new("vector expects 1 argument") unless expr.args.size == 1
          val = eval_scalar_arg(expr.args[0], eval_ns, eval_sec, cancel, ctx, "vector argument")
          [InstantSample.new({} of String => String, eval_sec, val)]
        when "time"
          raise ParseError.new("time expects 0 arguments") unless expr.args.empty?
          [InstantSample.new({} of String => String, eval_sec, eval_sec)]
        when "pi"
          raise ParseError.new("pi expects 0 arguments") unless expr.args.empty?
          [InstantSample.new({} of String => String, eval_sec, Math::PI)]
        when "sort"
          raise ParseError.new("sort expects 1 argument") unless expr.args.size == 1
          vec = eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx)
          vec.sort do |a, b|
            if a.value.nan? && b.value.nan?
              label_set_key(a.labels) <=> label_set_key(b.labels)
            elsif a.value.nan?
              1
            elsif b.value.nan?
              -1
            else
              cmp = (a.value <=> b.value) || 0
              cmp == 0 ? (label_set_key(a.labels) <=> label_set_key(b.labels)) : cmp
            end
          end
        when "sort_desc"
          raise ParseError.new("sort_desc expects 1 argument") unless expr.args.size == 1
          vec = eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx)
          vec.sort do |a, b|
            if a.value.nan? && b.value.nan?
              label_set_key(a.labels) <=> label_set_key(b.labels)
            elsif a.value.nan?
              1
            elsif b.value.nan?
              -1
            else
              cmp = (b.value <=> a.value) || 0
              cmp == 0 ? (label_set_key(a.labels) <=> label_set_key(b.labels)) : cmp
            end
          end
        when "label_replace"
          unless expr.args.size == 5
            raise ParseError.new("label_replace expects 5 arguments (vector, dst_label, replacement, src_label, regex)")
          end
          vec = eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx)
          dst_label = extract_string_arg(expr.args[1], "label_replace dst_label")
          replacement = extract_string_arg(expr.args[2], "label_replace replacement")
          src_label = extract_string_arg(expr.args[3], "label_replace src_label")
          regex_str = extract_string_arg(expr.args[4], "label_replace regex")
          re = begin
            Regex.new("\\A(?:#{regex_str})\\z")
          rescue ex
            raise ParseError.new("Invalid regex in label_replace: #{ex.message}")
          end
          out = Array(InstantSample).new(vec.size)
          vec.each do |s|
            src_val = s.labels[src_label]? || ""
            if m = re.match(src_val)
              replaced = expand_regex_replacement(replacement, m)
              lbls = s.labels.dup
              if replaced.empty?
                lbls.delete(dst_label)
              else
                lbls[dst_label] = replaced
              end
              out << InstantSample.new(lbls, eval_sec, s.value)
            else
              out << InstantSample.new(s.labels.dup, eval_sec, s.value)
            end
          end
          out
        when "label_join"
          unless expr.args.size >= 4
            raise ParseError.new("label_join expects at least 4 arguments (vector, dst_label, separator, src_label...)")
          end
          vec = eval_expr(expr.args[0], eval_ns, eval_sec, cancel, ctx)
          dst_label = extract_string_arg(expr.args[1], "label_join dst_label")
          separator = extract_string_arg(expr.args[2], "label_join separator")
          src_labels = Array(String).new(expr.args.size - 3) do |i|
            extract_string_arg(expr.args[i + 3], "label_join src_label")
          end
          out = Array(InstantSample).new(vec.size)
          vec.each do |s|
            joined = String.build do |io|
              src_labels.each_with_index do |sl, idx|
                io << separator if idx > 0
                if v = s.labels[sl]?
                  io << v
                end
              end
            end
            lbls = s.labels.dup
            if joined.empty?
              lbls.delete(dst_label)
            else
              lbls[dst_label] = joined
            end
            out << InstantSample.new(lbls, eval_sec, s.value)
          end
          out
        when "histogram_quantile"
          unless expr.args.size == 2
            raise ParseError.new("histogram_quantile expects 2 arguments (phi, vector)")
          end
          phi = eval_scalar_arg(expr.args[0], eval_ns, eval_sec, cancel, ctx, "histogram_quantile first argument")

          vec = eval_expr(expr.args[1], eval_ns, eval_sec, cancel, ctx)
          groups = {} of String => {Hash(String, String), Array({Float64, Float64})}
          vec.each do |s|
            le_str = s.labels["le"]?
            next unless le_str
            le_low = le_str.downcase
            bound = if le_low == "+inf" || le_low == "inf"
                      Float64::INFINITY
                    elsif le_low == "-inf"
                      -Float64::INFINITY
                    else
                      le_str.to_f64? || next
                    end
            grp_lbls = s.labels.dup
            grp_lbls.delete("le")
            grp_lbls.delete("__name__")
            key = label_set_key(grp_lbls)
            entry = groups[key]?
            unless entry
              entry = {grp_lbls, [] of {Float64, Float64}}
              groups[key] = entry
            end
            entry[1] << {bound, s.value}
          end

          out = [] of InstantSample
          groups.each_value do |(grp_lbls, buckets)|
            if phi.nan?
              out << InstantSample.new(grp_lbls, eval_sec, Float64::NAN)
              next
            elsif phi < 0.0
              out << InstantSample.new(grp_lbls, eval_sec, -Float64::INFINITY)
              next
            elsif phi > 1.0
              out << InstantSample.new(grp_lbls, eval_sec, Float64::INFINITY)
              next
            elsif buckets.size < 2 || buckets.any? { |(_, c)| c.nan? }
              out << InstantSample.new(grp_lbls, eval_sec, Float64::NAN)
              next
            end
            buckets.sort! { |a, b| (a[0] <=> b[0]) || 0 }
            bounds = buckets.map(&.[0])
            counts = buckets.map(&.[1])
            qv = Functions.histogram_quantile(phi, bounds, counts) || Float64::NAN
            out << InstantSample.new(grp_lbls, eval_sec, qv)
          end
          out
        else
          raise ParseError.new("Unsupported PromQL function: #{expr.func}")
        end
      end

      # Evaluates a PromQL `AggregateExpr` (`sum`, `avg`, `min`, `max`, `count`, `group`, `stddev`, `stdvar`, `quantile`, `topk`, `bottomk`).
      private def eval_aggregate(
        expr : AggregateExpr,
        eval_ns : Int64,
        eval_sec : Float64,
        cancel : CancellationToken,
        ctx : RangeEvalContext,
      ) : Array(InstantSample)
        input = eval_expr(expr.expr, eval_ns, eval_sec, cancel, ctx)

        if expr.op == "topk" || expr.op == "bottomk"
          param_expr = expr.param || raise ParseError.new("#{expr.op} requires a scalar k parameter")
          k_val = eval_scalar_arg(param_expr, eval_ns, eval_sec, cancel, ctx, "#{expr.op} parameter")
          return [] of InstantSample if k_val.nan? || k_val < 1.0
          k = k_val >= Int32::MAX.to_f64 ? Int32::MAX : k_val.to_i32

          sample_groups = {} of String => Array(InstantSample)
          input.each do |s|
            grp_lbls = group_labels_for(s.labels, expr.grouping, expr.without?)
            key = label_set_key(grp_lbls)
            list = sample_groups[key]?
            unless list
              list = [] of InstantSample
              sample_groups[key] = list
            end
            list << s
          end

          desc = expr.op == "topk"
          topk_out = [] of InstantSample
          sample_groups.each_value do |list|
            valid = list.reject { |s| s.value.nan? }
            valid.sort! do |a, b|
              cmp = desc ? ((b.value <=> a.value) || 0) : ((a.value <=> b.value) || 0)
              cmp == 0 ? (label_set_key(a.labels) <=> label_set_key(b.labels)) : cmp
            end
            valid.first(k).each do |s|
              topk_out << InstantSample.new(s.labels.dup, eval_sec, s.value)
            end
          end
          return topk_out
        end

        quantile_phi = 0.0
        if expr.op == "quantile"
          param_expr = expr.param || raise ParseError.new("quantile requires a scalar phi parameter")
          quantile_phi = eval_scalar_arg(param_expr, eval_ns, eval_sec, cancel, ctx, "quantile parameter")
        end

        # Fast ungrouped path for scalar-accumulatable aggregates (zero Hash / label_set_key allocations)
        if expr.grouping.empty? && !expr.without? && expr.op != "stddev" && expr.op != "stdvar" && expr.op != "quantile"
          return [] of InstantSample if input.empty?
          agg = case expr.op
                when "sum"
                  s_acc = 0.0
                  input.each { |s| s_acc += s.value }
                  s_acc
                when "avg"
                  s_acc = 0.0
                  input.each { |s| s_acc += s.value }
                  s_acc / input.size.to_f64
                when "min"
                  m = input[0].value
                  i = 1
                  while i < input.size
                    v = input[i].value
                    m = v if m.nan? || (!v.nan? && v < m)
                    i += 1
                  end
                  m
                when "max"
                  m = input[0].value
                  i = 1
                  while i < input.size
                    v = input[i].value
                    m = v if m.nan? || (!v.nan? && v > m)
                    i += 1
                  end
                  m
                when "count" then input.size.to_f64
                when "group" then 1.0
                else
                  raise ParseError.new("Unsupported aggregation op: #{expr.op}")
                end
          return [InstantSample.new({} of String => String, eval_sec, agg)]
        end

        groups = {} of String => {Hash(String, String), Array(Float64)}
        input.each do |s|
          grp_lbls = group_labels_for(s.labels, expr.grouping, expr.without?)
          key = label_set_key(grp_lbls)
          entry = groups[key]?
          unless entry
            entry = {grp_lbls, [] of Float64}
            groups[key] = entry
          end
          entry[1] << s.value
        end

        out = [] of InstantSample
        groups.each_value do |(grp_lbls, vals)|
          next if vals.empty?
          agg = case expr.op
                when "sum" then vals.sum
                when "avg" then vals.sum / vals.size.to_f64
                when "min"
                  m = vals[0]
                  vals.each { |v| m = v if m.nan? || (!v.nan? && v < m) }
                  m
                when "max"
                  m = vals[0]
                  vals.each { |v| m = v if m.nan? || (!v.nan? && v > m) }
                  m
                when "count" then vals.size.to_f64
                when "group" then 1.0
                when "stddev", "stdvar"
                  mean = vals.sum / vals.size.to_f64
                  var_sum = 0.0
                  vals.each { |v| d = v - mean; var_sum += d * d }
                  variance = var_sum / vals.size.to_f64
                  expr.op == "stdvar" ? variance : Math.sqrt(variance)
                when "quantile"
                  compute_quantile(quantile_phi, vals)
                else
                  raise ParseError.new("Unsupported aggregation op: #{expr.op}")
                end
          out << InstantSample.new(grp_lbls, eval_sec, agg)
        end
        out
      end

      # Extracts the string value from a `StringLit` argument, raising `ParseError` otherwise.
      private def extract_string_arg(arg : Expr, desc : String) : String
        unless arg.is_a?(StringLit)
          raise ParseError.new("#{desc} must be a string literal")
        end
        arg.value
      end

      # Expands `$1`, `${1}`, `$name`, `${name}`, and `$$` backreferences in a `label_replace` template.
      private def expand_regex_replacement(template : String, match : Regex::MatchData) : String
        return template unless template.includes?('$')
        String.build(template.bytesize) do |io|
          i = 0
          n = template.size
          while i < n
            c = template[i]
            if c == '$' && i + 1 < n
              nxt = template[i + 1]
              if nxt == '$'
                io << '$'
                i += 2
              elsif nxt == '{'
                close = template.index('}', i + 2)
                if close
                  name = template[(i + 2)...close]
                  if idx = name.to_i32?
                    io << (match[idx]? || "")
                  else
                    io << (match[name]? || "")
                  end
                  i = close + 1
                else
                  io << c
                  i += 1
                end
              elsif nxt.ascii_number?
                j = i + 1
                while j < n && template[j].ascii_number?
                  j += 1
                end
                idx = template[(i + 1)...j].to_i32
                io << (match[idx]? || "")
                i = j
              elsif nxt.ascii_letter? || nxt == '_'
                j = i + 1
                while j < n && (template[j].ascii_alphanumeric? || template[j] == '_')
                  j += 1
                end
                name = template[(i + 1)...j]
                io << (match[name]? || "")
                i = j
              else
                io << c
                i += 1
              end
            else
              io << c
              i += 1
            end
          end
        end
      end

      # Returns `true` if `expr` always evaluates to a PromQL scalar value.
      def is_scalar_expr?(expr : Expr) : Bool
        case expr
        when NumberLit
          true
        when UnaryExpr
          is_scalar_expr?(expr.expr)
        when CallExpr
          expr.func == "scalar" || expr.func == "time" || expr.func == "pi"
        when BinaryExpr
          is_scalar_expr?(expr.lhs) && is_scalar_expr?(expr.rhs)
        else
          false
        end
      end

      # Evaluates a PromQL `BinaryExpr` covering scalar-scalar, vector-scalar, set (`and`/`or`/`unless`), and vector-vector matching.
      private def eval_binary(
        expr : BinaryExpr,
        eval_ns : Int64,
        eval_sec : Float64,
        cancel : CancellationToken,
        ctx : RangeEvalContext,
      ) : Array(InstantSample)
        left = eval_expr(expr.lhs, eval_ns, eval_sec, cancel, ctx)
        right = eval_expr(expr.rhs, eval_ns, eval_sec, cancel, ctx)

        matching = expr.matching
        is_comp = comparison_op?(expr.op)
        ret_bool = matching.return_bool?
        drop_name = !is_comp || ret_bool

        left_scalar = is_scalar_expr?(expr.lhs) && left.size == 1
        right_scalar = is_scalar_expr?(expr.rhs) && right.size == 1

        results = [] of InstantSample
        if left_scalar && right_scalar
          if v = apply_binary(expr.op, left[0].value, right[0].value, ret_bool)
            results << InstantSample.new({} of String => String, eval_sec, v)
          end
          return results
        elsif right_scalar
          rv = right[0].value
          left.each do |l|
            if v = apply_binary(expr.op, l.value, rv, ret_bool)
              lbls = l.labels.dup
              lbls.delete("__name__") if drop_name
              results << InstantSample.new(lbls, eval_sec, v)
            end
          end
          return results
        elsif left_scalar
          lv = left[0].value
          right.each do |r|
            v = if is_comp && !ret_bool
                  compare_values(expr.op, lv, r.value) ? r.value : nil
                else
                  apply_binary(expr.op, lv, r.value, ret_bool)
                end
            if val = v
              lbls = r.labels.dup
              lbls.delete("__name__") if drop_name
              results << InstantSample.new(lbls, eval_sec, val)
            end
          end
          return results
        end

        # Vector-to-vector set operators (`and`, `or`, `unless`)
        case expr.op
        when "and"
          right_keys = Set(String).new
          right.each { |r| right_keys.add(vector_match_key(r.labels, matching)) }
          left.each do |l|
            if right_keys.includes?(vector_match_key(l.labels, matching))
              results << InstantSample.new(l.labels.dup, eval_sec, l.value)
            end
          end
          return results
        when "unless"
          right_keys = Set(String).new
          right.each { |r| right_keys.add(vector_match_key(r.labels, matching)) }
          left.each do |l|
            unless right_keys.includes?(vector_match_key(l.labels, matching))
              results << InstantSample.new(l.labels.dup, eval_sec, l.value)
            end
          end
          return results
        when "or"
          left_keys = Set(String).new
          left.each do |l|
            left_keys.add(vector_match_key(l.labels, matching))
            results << InstantSample.new(l.labels.dup, eval_sec, l.value)
          end
          right.each do |r|
            unless left_keys.includes?(vector_match_key(r.labels, matching))
              results << InstantSample.new(r.labels.dup, eval_sec, r.value)
            end
          end
          return results
        end

        # Vector-to-vector arithmetic & comparison with `on`/`ignoring`/`group_left`/`group_right`
        left_groups = {} of String => Array(InstantSample)
        left.each do |l|
          lk = vector_match_key(l.labels, matching)
          (left_groups[lk] ||= [] of InstantSample) << l
        end
        right_groups = {} of String => Array(InstantSample)
        right.each do |r|
          rk = vector_match_key(r.labels, matching)
          (right_groups[rk] ||= [] of InstantSample) << r
        end

        left_groups.each do |key, l_list|
          r_list = right_groups[key]?
          next unless r_list

          case matching.cardinality
          when VectorMatchCardinality::OneToOne
            if l_list.size > 1 || r_list.size > 1
              raise QueryFlow::Error.new("found duplicate series for the match group; use group_left or group_right")
            end
          when VectorMatchCardinality::ManyToOne
            if r_list.size > 1
              raise QueryFlow::Error.new("found duplicate series for the match group on the right-hand side of group_left")
            end
          when VectorMatchCardinality::OneToMany
            if l_list.size > 1
              raise QueryFlow::Error.new("found duplicate series for the match group on the left-hand side of group_right")
            end
          end

          l_list.each do |l|
            r_list.each do |r|
              if v = apply_binary(expr.op, l.value, r.value, ret_bool)
                res_lbls = build_binary_result_labels(l.labels, r.labels, matching, drop_name)
                results << InstantSample.new(res_lbls, eval_sec, v)
              end
            end
          end
        end

        results
      end

      # Computes the vector-matching join key for `labels` under `on(...)` or `ignoring(...)` rules.
      private def vector_match_key(labels : Hash(String, String), matching : VectorMatching) : String
        String.build do |io|
          if matching.on?
            matching.matching_labels.sort.each do |k|
              v = labels[k]? || ""
              io << k << '=' << v << '\0'
            end
          else
            labels.keys.sort.each do |k|
              next if k == "__name__"
              next if matching.matching_labels.includes?(k)
              v = labels[k]
              next if v.empty?
              io << k << '=' << v << '\0'
            end
          end
        end
      end

      # Constructs output labels for a matched binary pair according to `matching` cardinality and `include_labels`.
      private def build_binary_result_labels(
        lhs : Hash(String, String),
        rhs : Hash(String, String),
        matching : VectorMatching,
        drop_name : Bool,
      ) : Hash(String, String)
        case matching.cardinality
        when VectorMatchCardinality::ManyToOne
          lbls = lhs.dup
          lbls.delete("__name__") if drop_name
          matching.include_labels.each do |inc|
            if rv = rhs[inc]?
              lbls[inc] = rv unless rv.empty?
            end
          end
          lbls
        when VectorMatchCardinality::OneToMany
          lbls = rhs.dup
          lbls.delete("__name__") if drop_name
          matching.include_labels.each do |inc|
            if lv = lhs[inc]?
              lbls[inc] = lv unless lv.empty?
            end
          end
          lbls
        else
          if matching.on?
            lbls = {} of String => String
            if !drop_name && (name = lhs["__name__"]?)
              lbls["__name__"] = name
            end
            matching.matching_labels.each do |k|
              if v = lhs[k]?
                lbls[k] = v unless v.empty?
              end
            end
            lbls
          else
            lbls = lhs.dup
            lbls.delete("__name__") if drop_name
            matching.matching_labels.each { |k| lbls.delete(k) }
            lbls
          end
        end
      end

      # Returns `true` if `op` is a PromQL comparison operator (`==`, `!=`, `<`, `<=`, `>`, `>=`).
      private def comparison_op?(op : String) : Bool
        op == "==" || op == "!=" || op == "<" || op == "<=" || op == ">" || op == ">="
      end

      # Compares `a` and `b` using the PromQL comparison operator `op`.
      private def compare_values(op : String, a : Float64, b : Float64) : Bool
        case op
        when "==" then a == b
        when "!=" then a != b
        when "<"  then a < b
        when "<=" then a <= b
        when ">"  then a > b
        when ">=" then a >= b
        else           false
        end
      end

      # Applies a PromQL arithmetic or comparison binary operator `op` to `(a, b)`, respecting `return_bool`.
      private def apply_binary(op : String, a : Float64, b : Float64, return_bool : Bool = false) : Float64?
        case op
        when "+" then a + b
        when "-" then a - b
        when "*" then a * b
        when "/" then a / b
        when "%" then b == 0.0 ? Float64::NAN : (a - (a / b).trunc * b)
        when "^" then a ** b
        when "==", "!=", "<", "<=", ">", ">="
          cond = compare_values(op, a, b)
          if return_bool
            cond ? 1.0 : 0.0
          else
            cond ? a : nil
          end
        else
          raise ParseError.new("Unsupported binary op: #{op}")
        end
      end
    end

    # Executes PromQL instant & range queries by translating vector/matrix
    # selectors into single-scan SQL queries against any configured metric table
    # (`MetricTableSchema`, defaulting to OTel `otel_metrics` or normalized
    # `datapoints` + `series`) and applying vectorized sliding-window evaluation
    # in $O(S + T)$ with optional distributed `query_runner` execution and strict
    # `tenant_id` isolation.
    #
    # ```
    # engine = QueryFlow::PromQL::Engine.new(session)
    # samples = engine.query_instant(%{rate(http_requests_total[5m])}, eval_time_sec)
    # matrix = engine.query_range("http_requests_total", start_sec, end_sec, 60.0)
    # ```
    class Engine
      # Default instant-vector lookback delta in nanoseconds (5 minutes).
      DEFAULT_LOOKBACK_NS = 300_i64 * 1_000_000_000_i64 # 5 minutes

      # Custom SQL execution callback `(sql, tenant_id, cancellation) -> RecordBatchStream`
      # used to route selector scans through distributed or tenant-aware query executors.
      alias QueryRunner = Proc(String, String?, CancellationToken, RecordBatchStream)

      # QueryFlow session used to inspect schemas and execute selector SQL queries.
      getter session : Session
      # Primary metrics table name (from `#table_schema`).
      getter metrics_table : String
      # Configurable mapping of metric name, timestamp, value, and label columns.
      getter table_schema : MetricTableSchema
      # Optional inverted `SeriesIndex` used to accelerate metadata queries and `series_id` pruning.
      getter series_store : SeriesIndex?
      # Optional normalized series dimension table joined with `#metrics_table` on `series_id`.
      getter series_table : String?
      # Instant-vector lookback delta in nanoseconds.
      getter lookback_ns : Int64
      # Optional custom SQL `QueryRunner` overriding direct `Session#execute_stream` calls.
      getter query_runner : QueryRunner?

      # Creates a PromQL `Engine` backed by `session` and `metrics_table` (or a custom `table_schema`).
      #
      # ```
      # engine = QueryFlow::PromQL::Engine.new(
      #   session,
      #   metrics_table: "otel_metrics",
      #   lookback_ns: QueryFlow::PromQL::Engine::DEFAULT_LOOKBACK_NS,
      # )
      # ```
      def initialize(
        @session : Session,
        metrics_table : String = "otel_metrics",
        @series_store : SeriesIndex? = nil,
        @lookback_ns : Int64 = DEFAULT_LOOKBACK_NS,
        @series_table : String? = nil,
        @query_runner : QueryRunner? = nil,
        table_schema : MetricTableSchema? = nil,
      )
        @table_schema = table_schema || MetricTableSchema.otel_default(metrics_table)
        @metrics_table = @table_schema.table_name
      end

      # Evaluates a PromQL instant query at `eval_time_sec` (Unix seconds),
      # optionally scoped to `tenant_id`.
      #
      # ```
      # samples = engine.query_instant(
      #   %{sum by (service_name) (rate(http_requests_total[5m]))},
      #   eval_time_sec: Time.utc.to_unix_f,
      # )
      # ```
      def query_instant(
        promql : String,
        eval_time_sec : Float64 = Time.utc.to_unix_f,
        cancellation : CancellationToken = CancellationToken.new,
        tenant_id : String? = nil,
      ) : Array(InstantSample)
        ast = Parser.parse(promql)
        eval_ns = (eval_time_sec * 1_000_000_000.0).to_i64
        range_ctx = prefetch_selectors(ast, eval_ns, eval_ns, cancellation, tenant_id)
        Evaluator.eval_expr(ast, eval_ns, eval_time_sec, cancellation, range_ctx)
      end

      # Evaluates a PromQL range query over `[start_sec, end_sec]` with `step_sec`.
      # Pre-fetches every unique selector in ONE single SQL/query scan over
      # the full required range + lookback + offsets/subqueries and evaluates
      # all timestamps in memory via O(S + T) sliding-window pointers.
      #
      # ```
      # series = engine.query_range(
      #   "rate(http_requests_total[5m])",
      #   start_sec: 1_700_000_000.0,
      #   end_sec: 1_700_003_600.0,
      #   step_sec: 60.0,
      # )
      # ```
      def query_range(
        promql : String,
        start_sec : Float64,
        end_sec : Float64,
        step_sec : Float64,
        cancellation : CancellationToken = CancellationToken.new,
        tenant_id : String? = nil,
      ) : Array(RangeSeries)
        raise ArgumentError.new("step must be > 0") if step_sec <= 0.0
        raise ArgumentError.new("end must be >= start") if end_sec < start_sec

        ast = Parser.parse(promql)
        start_ns = (start_sec * 1_000_000_000.0).to_i64
        end_ns = (end_sec * 1_000_000_000.0).to_i64

        range_ctx = prefetch_selectors(ast, start_ns, end_ns, cancellation, tenant_id)

        if fused = try_eval_fused_agg_range(ast, range_ctx, start_sec, end_sec, step_sec, cancellation)
          return fused
        end

        by_key = {} of String => {Hash(String, String), Array({Float64, Float64})}
        step_idx = 0_i64
        loop do
          t = start_sec + step_idx.to_f64 * step_sec
          break if t > end_sec + 1e-9
          cancellation.check!
          eval_ns = (t * 1_000_000_000.0).to_i64
          samples = Evaluator.eval_expr(ast, eval_ns, t, cancellation, range_ctx)
          samples.each do |s|
            key = Evaluator.label_set_key(s.labels)
            entry = by_key[key]?
            unless entry
              entry = {s.labels, [] of {Float64, Float64}}
              by_key[key] = entry
            end
            entry[1] << {t, s.value}
          end
          step_idx += 1_i64
        end

        by_key.values.map { |(lbls, vals)| RangeSeries.new(lbls, vals) }
      end

      # Fast-path fused evaluator for ungrouped `agg(range_func(metric[W]))` range queries that avoids per-step hash maps.
      private def try_eval_fused_agg_range(
        ast : Expr,
        ctx : Evaluator::RangeEvalContext,
        start_sec : Float64,
        end_sec : Float64,
        step_sec : Float64,
        cancel : CancellationToken,
      ) : Array(RangeSeries)?
        return nil unless ast.is_a?(AggregateExpr)
        return nil unless ast.grouping.empty? && !ast.without?
        agg_op = ast.op
        return nil unless agg_op == "sum" || agg_op == "avg" || agg_op == "min" || agg_op == "max" || agg_op == "count"

        inner = ast.expr
        return nil unless inner.is_a?(CallExpr) && inner.args.size == 1
        mat = inner.args[0]
        return nil unless mat.is_a?(MatrixSelector)

        func = inner.func
        case func
        when "rate", "irate", "increase", "delta", "idelta",
             "avg_over_time", "sum_over_time", "min_over_time", "max_over_time",
             "count_over_time", "last_over_time", "present_over_time"
        else
          return nil
        end

        est_steps = ((end_sec - start_sec + 1e-9) / step_sec).floor.to_i32 + 1
        est_steps = 1 if est_steps < 1
        step_secs = Array(Float64).new(est_steps)
        step_eff_ns = Array(Int64).new(est_steps)
        offset_ns = mat.offset_ns
        at_mod = mat.at_modifier

        step_idx = 0_i64
        loop do
          t = start_sec + step_idx.to_f64 * step_sec
          break if t > end_sec + 1e-9
          step_secs << t
          eval_ns = (t * 1_000_000_000.0).to_i64
          step_eff_ns << Evaluator.apply_time_modifiers(eval_ns, offset_ns, at_mod, ctx)
          step_idx += 1_i64
        end

        num_steps = step_secs.size
        return [] of RangeSeries if num_steps == 0

        series_list = ctx.series_for(Evaluator.selector_cache_key(mat.selector))
        return [] of RangeSeries if series_list.empty?

        step_acc = Array(Float64).new(num_steps, 0.0)
        step_cnt = Array(Int32).new(num_steps, 0)
        acc_ptr = step_acc.to_unsafe
        cnt_ptr = step_cnt.to_unsafe
        eff_ptr = step_eff_ns.to_unsafe
        range_ns = mat.range_ns

        is_sum_like = (agg_op == "sum" || agg_op == "avg")
        is_min_agg = (agg_op == "min")
        is_max_agg = (agg_op == "max")
        is_count_agg = (agg_op == "count")
        is_rate = (func == "rate")

        series_list.each do |series|
          cancel.check!
          ts = series.timestamps
          vals = series.values
          n = ts.size
          next if n == 0
          ts_ptr = ts.to_unsafe
          vals_ptr = vals.to_unsafe

          left = 0
          right = 0
          last_eval = Int64::MIN

          if is_rate && !series.has_reset? && !series.has_non_finite? && is_sum_like
            step = 0
            while step < num_steps
              eff_ns = eff_ptr[step]
              if eff_ns < last_eval
                left = 0
                right = 0
              end
              last_eval = eff_ns
              win_start = eff_ns - range_ns
              while right < n && ts_ptr[right] <= eff_ns
                right += 1
              end
              while left < right && ts_ptr[left] < win_start
                left += 1
              end
              if right - left >= 2
                dt_ns = ts_ptr[right - 1] - ts_ptr[left]
                if dt_ns > 0_i64
                  v = (vals_ptr[right - 1] - vals_ptr[left]) / (dt_ns.to_f64 / 1_000_000_000.0)
                  acc_ptr[step] += v
                  cnt_ptr[step] += 1
                end
              end
              step += 1
            end
          else
            step = 0
            while step < num_steps
              eff_ns = eff_ptr[step]
              if eff_ns < last_eval
                left = 0
                right = 0
              end
              last_eval = eff_ns
              win_start = eff_ns - range_ns
              while right < n && ts_ptr[right] <= eff_ns
                right += 1
              end
              while left < right && ts_ptr[left] < win_start
                left += 1
              end
              if right > left
                if v = Evaluator.compute_range_value(func, series, left, right, eff_ns, 0.0, use_cursor_deque: false, cursor: nil)
                  c = cnt_ptr[step]
                  if is_sum_like
                    acc_ptr[step] += v
                  elsif is_min_agg
                    if c == 0
                      acc_ptr[step] = v
                    else
                      cur = acc_ptr[step]
                      acc_ptr[step] = v if cur.nan? || (!v.nan? && v < cur)
                    end
                  elsif is_max_agg
                    if c == 0
                      acc_ptr[step] = v
                    else
                      cur = acc_ptr[step]
                      acc_ptr[step] = v if cur.nan? || (!v.nan? && v > cur)
                    end
                  end
                  cnt_ptr[step] = c + 1
                end
              end
              step += 1
            end
          end
        end

        out_vals = Array({Float64, Float64}).new(num_steps)
        step = 0
        while step < num_steps
          c = cnt_ptr[step]
          if c > 0
            v = if is_count_agg
                  c.to_f64
                elsif agg_op == "avg"
                  acc_ptr[step] / c.to_f64
                else
                  acc_ptr[step]
                end
            out_vals << {step_secs.unsafe_fetch(step), v}
          end
          step += 1
        end

        return [] of RangeSeries if out_vals.empty?
        [RangeSeries.new({} of String => String, out_vals)]
      end

      # Lists all distinct label names from `series_store` or SQL metrics table,
      # scoped to `tenant_id` when provided.
      def label_names(
        tenant_id : String? = nil,
        cancellation : CancellationToken = CancellationToken.new,
      ) : Array(String)
        if store = @series_store
          return store.promql_label_names(tenant_id)
        end
        names = Set(String).new
        fetch_all_series_labels(tenant_id, cancellation).each do |lbls|
          lbls.each_key { |k| names.add(k) }
        end
        names.to_a.sort!
      end

      # Lists all distinct values for `label_name`, scoped to `tenant_id` when provided.
      def label_values(
        label_name : String,
        tenant_id : String? = nil,
        cancellation : CancellationToken = CancellationToken.new,
      ) : Array(String)
        if store = @series_store
          return store.promql_label_values(label_name, tenant_id)
        end
        vals = Set(String).new
        fetch_all_series_labels(tenant_id, cancellation).each do |lbls|
          if v = lbls[label_name]?
            vals.add(v)
          end
        end
        vals.to_a.sort!
      end

      # Returns metric metadata keyed by metric name for `/api/v1/metadata`,
      # optionally filtered by `metric` and capped by `limit`.
      def metadata(
        metric : String? = nil,
        limit : Int32? = nil,
        tenant_id : String? = nil,
        cancellation : CancellationToken = CancellationToken.new,
      ) : Hash(String, Array(MetricMeta))
        names = label_values("__name__", tenant_id, cancellation)
        if m = metric
          unless m.empty?
            names.select! { |n| n == m }
          end
        end
        if lim = limit
          raise ArgumentError.new("limit must be >= 0") if lim < 0
          names = names.first(lim)
        end
        result = {} of String => Array(MetricMeta)
        names.each do |name|
          result[name] = [MetricMeta.new("gauge", "", "")]
        end
        result
      end

      # Lists matching series label sets for `/api/v1/series?match[]=...`,
      # using `SeriesIndex` inverted postings when attached (zero `JSON.parse`).
      #
      # ```
      # matched = engine.series([%{http_requests_total{env="prod"}}])
      # ```
      def series(
        match_selectors : Array(String) = [] of String,
        tenant_id : String? = nil,
        cancellation : CancellationToken = CancellationToken.new,
      ) : Array(Hash(String, String))
        parsed_matchers = match_selectors.map do |sel_str|
          ast = Parser.parse(sel_str)
          unless ast.is_a?(VectorSelector)
            raise ParseError.new("Series match[] must be a vector selector: #{sel_str.inspect}")
          end
          ast
        end

        if store = @series_store
          if parsed_matchers.empty?
            return store.promql_all_series_labels(tenant_id)
          end
          matched_ids = Set(UInt64).new
          results = [] of Hash(String, String)
          parsed_matchers.each do |sel|
            store_matchers = build_index_matchers(sel)
            candidates = store.promql_match_series(store_matchers, tenant_id)
            candidates.each do |(sid, lbls)|
              next if matched_ids.includes?(sid)
              matched_ids.add(sid)
              results << lbls
            end
          end
          return results
        end

        all = fetch_all_series_labels(tenant_id, cancellation)
        return all if parsed_matchers.empty?
        all.select do |lbls|
          parsed_matchers.any? { |sel| Evaluator.matches_selector?(lbls, sel) }
        end
      end

      # Mutable per-series sample accumulator built during table scans and finalized into `Evaluator::CachedSeries`.
      private class SeriesAccum
        # Prometheus label set identifying this accumulated time series.
        getter labels : Hash(String, String)
        # Accumulated sample timestamps in epoch nanoseconds.
        getter timestamps : Array(Int64)
        # Accumulated sample values aligned with `#timestamps`.
        getter values : Array(Float64)
        # Whether timestamps have remained monotonically non-decreasing.
        property? sorted : Bool = true
        # Whether any pushed value was `NaN` or infinite.
        property? has_non_finite : Bool = false
        # Whether any consecutive value decreased (indicating a counter reset).
        property? has_reset : Bool = false

        # Creates a `SeriesAccum` for `labels` with `initial_capacity` preallocated slots.
        def initialize(@labels : Hash(String, String), initial_capacity : Int32 = 64)
          @timestamps = Array(Int64).new(initial_capacity)
          @values = Array(Float64).new(initial_capacity)
        end

        # Appends a `(ts_ns, val)` sample while tracking sortedness, non-finite values, and counter resets.
        @[AlwaysInline]
        def push(ts_ns : Int64, val : Float64) : Nil
          sz = @timestamps.size
          if sz > 0
            @sorted = false if ts_ns < @timestamps.unsafe_fetch(sz - 1)
            if !val.finite?
              @has_non_finite = true
            elsif val < @values.unsafe_fetch(sz - 1)
              @has_reset = true
            end
          else
            @has_non_finite = true unless val.finite?
          end
          @timestamps << ts_ns
          @values << val
        end

        # Finalizes this accumulator into an immutable `Evaluator::CachedSeries`.
        def to_cached_series : Evaluator::CachedSeries
          Evaluator::CachedSeries.new(
            @labels,
            @timestamps,
            @values,
            is_sorted: @sorted,
            has_non_finite: @has_non_finite,
            has_reset: @has_reset,
          )
        end
      end

      # Fast `memcmp`-based equality check for two `Bytes` slices.
      @[AlwaysInline]
      private def bytes_eq?(a : Bytes, b : Bytes) : Bool
        len = a.size
        return false unless len == b.size
        return true if len == 0
        LibC.memcmp(a.to_unsafe.as(Void*), b.to_unsafe.as(Void*), len.to_u64) == 0
      end

      # Returns the nanosecond scaling multiplier for an `Arrow::TimeUnit`.
      private def ts_unit_multiplier(unit : Arrow::TimeUnit) : Int64
        case unit
        when Arrow::TimeUnit::Second      then 1_000_000_000_i64
        when Arrow::TimeUnit::Millisecond then 1_000_000_i64
        when Arrow::TimeUnit::Microsecond then 1_000_i64
        else                                   1_i64
        end
      end

      # Collects and prefetches every unique selector in `ast` over `[start_ns, end_ns]` into a `RangeEvalContext`.
      private def prefetch_selectors(
        ast : Expr,
        start_ns : Int64,
        end_ns : Int64,
        cancel : CancellationToken,
        tenant_id : String?,
      ) : Evaluator::RangeEvalContext
        selectors = {} of String => {VectorSelector, Int64, Int64}
        Evaluator.collect_selectors(ast, start_ns, end_ns, start_ns, end_ns, @lookback_ns, selectors)

        selector_data = {} of String => Array(Evaluator::CachedSeries)
        selectors.each do |sel_key, (selector, fetch_start, fetch_end)|
          cancel.check!
          selector_data[sel_key] = fetch_selector_cached_series(selector, fetch_start, fetch_end, cancel, tenant_id)
        end

        Evaluator::RangeEvalContext.new(selector_data, start_ns, end_ns, @lookback_ns)
      end

      # Executes `sql` via `@query_runner` if configured, otherwise via `@session.execute_stream`.
      private def execute_sql_stream(
        sql : String,
        tenant_id : String?,
        cancel : CancellationToken,
      ) : RecordBatchStream
        if runner = @query_runner
          runner.call(sql, tenant_id, cancel)
        else
          @session.execute_stream(@session.sql(sql), cancel)
        end
      end

      # Resolves a 1-, 2-, or 3-part `table_name` to its registered `TableProvider`, or `nil` if not found.
      private def lookup_table_provider(table_name : String) : TableProvider?
        parts = table_name.split('.')
        if parts.size == 1
          cat = @session.catalog?(@session.default_catalog_name)
          sch = cat.try(&.schema?(@session.default_schema_name))
          sch.try(&.table?(parts[0]))
        elsif parts.size == 2
          cat = @session.catalog?(@session.default_catalog_name)
          sch = cat.try(&.schema?(parts[0]))
          sch.try(&.table?(parts[1]))
        elsif parts.size == 3
          cat = @session.catalog?(parts[0])
          sch = cat.try(&.schema?(parts[1]))
          sch.try(&.table?(parts[2]))
        else
          nil
        end
      end

      # Returns the `Arrow::Schema` for `table_name`, or `nil` if the table is not registered locally.
      private def lookup_table_schema(table_name : String) : Arrow::Schema?
        lookup_table_provider(table_name).try(&.schema)
      end

      # Extracts the exact `__name__` metric name from `selector` or its equality matchers.
      private def extract_metric_name(selector : VectorSelector) : String
        return selector.metric_name unless selector.metric_name.empty?
        selector.matchers.each do |m|
          return m.value if m.name == "__name__" && m.op.eq?
        end
        ""
      end

      # Builds a complete list of `Matcher`s (including `__name__=`) for querying `@series_store`.
      private def build_index_matchers(selector : VectorSelector) : Array(Matcher)
        list = Array(Matcher).new(selector.matchers.size + (selector.metric_name.empty? ? 0 : 1))
        unless selector.metric_name.empty?
          list << Matcher.new("__name__", MatchOp::Eq, selector.metric_name)
        end
        selector.matchers.each { |m| list << m }
        list
      end

      # Reads a 64-bit `series_id` from a `UInt64Array` or `Int64Array` column at `row`.
      private def read_series_id(col : Arrow::ColumnArray, row : Int32) : UInt64
        case col
        when Arrow::UInt64Array
          col.raw_value(row)
        when Arrow::Int64Array
          col.raw_value(row).to_u64!
        else
          raise QueryFlow::Error.new("Unsupported series_id column type: #{col.class}")
        end
      end

      # Returns `true` if JSON attribute `key` contains only characters safe to embed in a SQL `LIKE` prefilter.
      private def safe_json_key_for_like?(key : String) : Bool
        return false if key.empty?
        key.each_char do |c|
          return false unless c.ascii_alphanumeric? || c == '.' || c == '-' || c == ':' || c == '/'
        end
        true
      end

      # Returns `true` if JSON attribute `val` contains only characters safe to embed in a SQL `LIKE` prefilter.
      private def safe_json_val_for_like?(val : String) : Bool
        return false if val.empty?
        return false if val.includes?('.') && val.to_f64?
        val.each_char do |c|
          return false unless c.ascii_alphanumeric? || c == '.' || c == '-' || c == ':' || c == '/' || c == '+' || c == '@'
        end
        true
      end

      # Appends coarse SQL `LIKE` prefilter clauses on `attrs_col_sql` for exact JSON attribute matchers.
      private def push_exact_attr_like_clauses(
        where_clauses : Array(String),
        selector : VectorSelector,
        attrs_col_sql : String,
        direct_cols : Set(String),
      ) : Nil
        selector.matchers.each do |m|
          next unless m.op.eq?
          next if m.name == "__name__" || m.value.empty? || direct_cols.includes?(m.name)
          if safe_json_key_for_like?(m.name)
            where_clauses << "#{attrs_col_sql} LIKE '%\"#{m.name}\"%'"
          end
          if safe_json_val_for_like?(m.value)
            where_clauses << "#{attrs_col_sql} LIKE '%#{m.value}%'"
          end
        end
      end

      # Returns `true` if `schema` is non-nil and contains a field named `name`.
      private def schema_has_col?(schema : Arrow::Schema?, name : String) : Bool
        return false unless schema
        !schema.index_of?(name).nil?
      end

      # Returns the `Arrow::Field` named `name` from `schema`, or `nil` if absent.
      private def schema_field(schema : Arrow::Schema?, name : String) : Arrow::Field?
        return nil unless schema
        if idx = schema.index_of?(name)
          schema[idx]
        end
      end

      # Translates a PromQL selector + time bounds into a direct table scan
      # (fast path for in-memory tables) or single SQL query, returning
      # pre-grouped `Array(Evaluator::CachedSeries)` with zero per-row String/Hash
      # allocations when consecutive rows share the same series.
      private def fetch_selector_cached_series(
        selector : VectorSelector,
        start_ns : Int64,
        end_ns : Int64,
        cancel : CancellationToken,
        tenant_id : String? = nil,
      ) : Array(Evaluator::CachedSeries)
        if stbl = @series_table
          raw_series = fetch_normalized_selector_series(stbl, selector, start_ns, end_ns, cancel, tenant_id)
          cached = Array(Evaluator::CachedSeries).new(raw_series.size)
          raw_series.each do |lbls, pts|
            next if pts.empty?
            cached << Evaluator::CachedSeries.new(lbls, pts)
          end
          return cached
        end

        provider = @query_runner.nil? ? lookup_table_provider(@metrics_table) : nil
        m_schema = provider ? provider.schema : lookup_table_schema(@metrics_table)
        resolved = @table_schema.resolve_against(m_schema)

        ts_col_name = resolved.timestamp_column
        val_col_name = resolved.value_column
        name_col_name = resolved.metric_name_column
        attrs_col_name = resolved.attributes_column
        tenant_col_name = resolved.tenant_id_column
        svc_col_name = resolved.service_name_column
        sid_col_name = resolved.series_id_column

        has_tenant = m_schema ? !tenant_col_name.nil? : (!@query_runner.nil? && !@table_schema.tenant_id_column.nil?)
        tenant_col_sql = tenant_col_name || @table_schema.tenant_id_column || "tenant_id"
        has_sid = m_schema ? !sid_col_name.nil? : false
        has_svc = m_schema ? !svc_col_name.nil? : !@table_schema.service_name_column.nil?
        svc_col_sql = svc_col_name || @table_schema.service_name_column || "service_name"
        has_name = m_schema ? schema_has_col?(m_schema, name_col_name) : true
        has_attrs = m_schema ? !attrs_col_name.nil? : !@table_schema.attributes_column.nil?
        attrs_col_sql = attrs_col_name || @table_schema.attributes_column || "attributes_json"

        start_ts = resolved.ns_to_table_ts(start_ns)
        end_ts = resolved.ns_to_table_ts_ceil(end_ns)
        metric_name = extract_metric_name(selector)

        direct_cols = Set(String).new
        direct_cols.add(svc_col_sql) if has_svc
        direct_cols.add(tenant_col_sql) if has_tenant
        extra_label_cols = [] of String
        resolved.label_columns.each do |lc|
          if m_schema.nil? || schema_has_col?(m_schema, lc)
            direct_cols.add(lc)
            extra_label_cols << lc unless lc == svc_col_sql || lc == name_col_name || lc == attrs_col_sql
          end
        end
        if m_schema
          m_schema.fields.each do |f|
            if f.data_type.kind.utf8_view? && f.name != attrs_col_sql && f.name != name_col_name
              direct_cols.add(f.name)
            end
          end
        end

        store = @series_store
        allowed_sids : Set(UInt64)? = nil
        matched_entries_for_sql : Array({UInt64, Hash(String, String)})? = nil
        if has_sid && store && sid_col_name
          store_matchers = build_index_matchers(selector)
          matched_entries = store.promql_match_series(store_matchers, tenant_id)
          if matched_entries.empty? && store.promql_series_count(tenant_id) > 0
            return [] of Evaluator::CachedSeries
          end
          unless matched_entries.empty?
            matched_entries_for_sql = matched_entries
            allowed_sids = Set(UInt64).new(matched_entries.size)
            matched_entries.each { |(sid, _)| allowed_sids.add(sid) }
          end
        end

        # Direct zero-SQL scan fast path for in-memory tables!
        # Bypasses SQL string generation/parsing, LogicalOptimizer, PhysicalPlanner,
        # and MemoryTable#compute_statistics, reading columnar arrays directly.
        if provider.is_a?(MemoryTable) && m_schema
          return scan_memory_table_cached_series(
            provider, m_schema, resolved, selector,
            start_ts, end_ts, metric_name,
            has_tenant, tenant_col_sql,
            has_sid, sid_col_name,
            has_svc, svc_col_sql,
            has_name, name_col_name,
            has_attrs, attrs_col_sql,
            extra_label_cols, direct_cols,
            allowed_sids, tenant_id, cancel
          )
        end

        where_clauses = [
          "#{ts_col_name} >= #{start_ts}",
          "#{ts_col_name} <= #{end_ts}",
        ]

        if (tid = tenant_id) && has_tenant
          where_clauses << "#{tenant_col_sql} = '#{escape_sql(tid)}'"
        end

        if !metric_name.empty? && has_name
          where_clauses << "#{name_col_name} = '#{escape_sql(metric_name)}'"
        end

        selector.matchers.each do |m|
          next unless m.op.eq?
          next if m.name == "__name__"
          if direct_cols.includes?(m.name)
            where_clauses << "#{m.name} = '#{escape_sql(m.value)}'"
          end
        end

        if has_sid && store && sid_col_name
          if (me = matched_entries_for_sql) && (asids = allowed_sids) && asids.size <= 512
            sid_field = schema_field(m_schema, sid_col_name)
            is_i64 = sid_field.try(&.data_type.kind.int64?) || false
            if is_i64
              in_list = me.map { |(sid, _)| sid.to_i64!.to_s }.join(", ")
              where_clauses << "#{sid_col_name} IN (#{in_list})"
            elsif me.all? { |(sid, _)| sid <= Int64::MAX.to_u64 }
              in_list = me.map { |(sid, _)| sid.to_s }.join(", ")
              where_clauses << "#{sid_col_name} IN (#{in_list})"
            end
          end
        elsif has_attrs
          push_exact_attr_like_clauses(where_clauses, selector, attrs_col_sql, direct_cols)
        end

        select_cols = [ts_col_name, val_col_name]
        select_cols << sid_col_name if has_sid && sid_col_name
        select_cols << svc_col_sql if has_svc
        select_cols << name_col_name if has_name
        select_cols << attrs_col_sql if has_attrs
        extra_label_cols.each { |lc| select_cols << lc unless select_cols.includes?(lc) }

        sql = "SELECT #{select_cols.join(", ")} FROM #{@metrics_table} WHERE #{where_clauses.join(" AND ")}"

        stream = execute_sql_stream(sql, tenant_id, cancel)
        accum_list = [] of SeriesAccum
        grouped = {} of String => SeriesAccum
        sid_cache = {} of UInt64 => {Bool, SeriesAccum?}
        bytes_tuple_cache = {} of {Bytes, Bytes, Bytes} => {Bool, SeriesAccum?}
        owned_keys = [] of String
        filter_tenant_via_store = !tenant_id.nil? && !has_tenant && !store.nil?

        begin
          stream.each_batch do |batch|
            begin
              consume_metrics_batch(
                batch, resolved, selector,
                ts_col_name, val_col_name,
                has_sid ? sid_col_name : nil,
                has_svc ? svc_col_sql : nil,
                has_name ? name_col_name : nil,
                has_attrs ? attrs_col_sql : nil,
                extra_label_cols,
                allowed_sids, tenant_id, filter_tenant_via_store,
                accum_list, grouped, sid_cache, bytes_tuple_cache, owned_keys,
                filter_ts: false, start_ts: start_ts, end_ts: end_ts,
                tenant_col_name: nil, tenant_bytes: nil,
                metric_name_bytes: nil, direct_eq_filters: nil,
              )
            ensure
              batch.release
            end
          end
        ensure
          stream.close
        end

        cached = Array(Evaluator::CachedSeries).new(accum_list.size)
        accum_list.each do |acc|
          next if acc.timestamps.empty?
          cached << acc.to_cached_series
        end
        cached
      end

      # Zero-SQL fast path scanning an in-memory `MemoryTable` directly into `Array(Evaluator::CachedSeries)`.
      private def scan_memory_table_cached_series(
        table : MemoryTable,
        m_schema : Arrow::Schema,
        resolved : MetricTableSchema,
        selector : VectorSelector,
        start_ts : Int64,
        end_ts : Int64,
        metric_name : String,
        has_tenant : Bool,
        tenant_col_sql : String,
        has_sid : Bool,
        sid_col_name : String?,
        has_svc : Bool,
        svc_col_sql : String,
        has_name : Bool,
        name_col_name : String,
        has_attrs : Bool,
        attrs_col_sql : String,
        extra_label_cols : Array(String),
        direct_cols : Set(String),
        allowed_sids : Set(UInt64)?,
        tenant_id : String?,
        cancel : CancellationToken,
      ) : Array(Evaluator::CachedSeries)
        ts_col_name = resolved.timestamp_column
        val_col_name = resolved.value_column
        tenant_bytes : Bytes? = (tenant_id && has_tenant) ? tenant_id.to_slice : nil
        metric_name_bytes : Bytes? = (!metric_name.empty? && has_name) ? metric_name.to_slice : nil

        direct_eq_filters : Array({String, Bytes})? = nil
        selector.matchers.each do |m|
          next unless m.op.eq?
          next if m.name == "__name__"
          if direct_cols.includes?(m.name) && !m_schema.index_of?(m.name).nil?
            direct_eq_filters ||= [] of {String, Bytes}
            direct_eq_filters << {m.name, m.value.to_slice}
          end
        end

        accum_list = [] of SeriesAccum
        grouped = {} of String => SeriesAccum
        sid_cache = {} of UInt64 => {Bool, SeriesAccum?}
        bytes_tuple_cache = {} of {Bytes, Bytes, Bytes} => {Bool, SeriesAccum?}
        owned_keys = [] of String
        filter_tenant_via_store = !tenant_id.nil? && !has_tenant && !@series_store.nil?

        table.batches.each do |batch|
          cancel.check!
          next if batch.empty?
          consume_metrics_batch(
            batch, resolved, selector,
            ts_col_name, val_col_name,
            has_sid ? sid_col_name : nil,
            has_svc ? svc_col_sql : nil,
            has_name ? name_col_name : nil,
            has_attrs ? attrs_col_sql : nil,
            extra_label_cols,
            allowed_sids, tenant_id, filter_tenant_via_store,
            accum_list, grouped, sid_cache, bytes_tuple_cache, owned_keys,
            filter_ts: true, start_ts: start_ts, end_ts: end_ts,
            tenant_col_name: (tenant_bytes ? tenant_col_sql : nil), tenant_bytes: tenant_bytes,
            metric_name_bytes: metric_name_bytes, direct_eq_filters: direct_eq_filters,
          )
        end

        cached = Array(Evaluator::CachedSeries).new(accum_list.size)
        accum_list.each do |acc|
          next if acc.timestamps.empty?
          cached << acc.to_cached_series
        end
        cached
      end

      # Filters and groups rows from a single metrics `RecordBatch` into `accum_list`, with a specialized tight loop for Int64/Float64 batches.
      private def consume_metrics_batch(
        batch : Arrow::RecordBatch,
        resolved : MetricTableSchema,
        selector : VectorSelector,
        ts_col_name : String,
        val_col_name : String,
        sid_col_name : String?,
        svc_col_name : String?,
        name_col_name : String?,
        attrs_col_name : String?,
        extra_label_cols : Array(String),
        allowed_sids : Set(UInt64)?,
        tenant_id : String?,
        filter_tenant_via_store : Bool,
        accum_list : Array(SeriesAccum),
        grouped : Hash(String, SeriesAccum),
        sid_cache : Hash(UInt64, {Bool, SeriesAccum?}),
        bytes_tuple_cache : Hash({Bytes, Bytes, Bytes}, {Bool, SeriesAccum?}),
        owned_keys : Array(String),
        filter_ts : Bool,
        start_ts : Int64,
        end_ts : Int64,
        tenant_col_name : String?,
        tenant_bytes : Bytes?,
        metric_name_bytes : Bytes?,
        direct_eq_filters : Array({String, Bytes})?,
      ) : Nil
        ts_col = batch[ts_col_name]
        val_col = batch[val_col_name]
        sid_col = sid_col_name ? batch[sid_col_name] : nil
        svc_col = svc_col_name ? batch[svc_col_name].as(Arrow::Utf8ViewArray) : nil
        name_col = name_col_name ? batch[name_col_name].as(Arrow::Utf8ViewArray) : nil
        attrs_col = attrs_col_name ? batch[attrs_col_name].as(Arrow::Utf8ViewArray) : nil
        tenant_col = tenant_col_name ? batch[tenant_col_name].as(Arrow::Utf8ViewArray) : nil
        extra_cols = extra_label_cols.empty? ? nil : extra_label_cols.map { |lc| {lc, batch[lc].as(Arrow::Utf8ViewArray)} }
        eq_col_filters = direct_eq_filters ? direct_eq_filters.map { |(cname, cbytes)| {batch[cname].as(Arrow::Utf8ViewArray), cbytes} } : nil

        store = @series_store
        ts_mult = ts_unit_multiplier(resolved.timestamp_unit)

        # Ultra-fast specialized tight loop: Int64 timestamps, Float64 values,
        # no selection vector, no nulls on ts/val, no series_id, no extra label columns.
        if ts_col.is_a?(Arrow::Int64Array) &&
           val_col.is_a?(Arrow::Float64Array) &&
           batch.selection.nil? &&
           ts_col.null_count == 0 &&
           val_col.null_count == 0 &&
           sid_col.nil? &&
           extra_cols.nil?
          ts_ptr = ts_col.values_ptr
          val_ptr = val_col.values_ptr
          nrows = batch.physical_row_count
          name_has_nulls = name_col ? (name_col.null_count > 0) : false
          svc_has_nulls = svc_col ? (svc_col.null_count > 0) : false
          attrs_has_nulls = attrs_col ? (attrs_col.null_count > 0) : false
          tenant_has_nulls = tenant_col ? (tenant_col.null_count > 0) : false

          has_prev = false
          prev_n = Bytes.empty
          prev_sv = Bytes.empty
          prev_at = Bytes.empty
          prev_matched = false
          prev_accum : SeriesAccum? = nil

          r = 0
          while r < nrows
            raw_ts = ts_ptr[r]
            if filter_ts && (raw_ts < start_ts || raw_ts > end_ts)
              r += 1
              next
            end
            if tb = tenant_bytes
              if tc = tenant_col
                if (tenant_has_nulls && tc.null?(r)) || !tc.equals_bytes?(r, tb)
                  r += 1
                  next
                end
              end
            end
            if mnb = metric_name_bytes
              if nc = name_col
                if (name_has_nulls && nc.null?(r)) || !nc.equals_bytes?(r, mnb)
                  r += 1
                  next
                end
              end
            end
            if eqf = eq_col_filters
              eq_ok = true
              eqf.each do |(fcol, fbytes)|
                if fcol.null?(r) || !fcol.equals_bytes?(r, fbytes)
                  eq_ok = false
                  break
                end
              end
              unless eq_ok
                r += 1
                next
              end
            end

            n_b = (nc = name_col) ? ((name_has_nulls && nc.null?(r)) ? Bytes.empty : nc.raw_bytes(r)) : Bytes.empty
            sv_b = (sc = svc_col) ? ((svc_has_nulls && sc.null?(r)) ? Bytes.empty : sc.raw_bytes(r)) : Bytes.empty
            at_b = (ac = attrs_col) ? ((attrs_has_nulls && ac.null?(r)) ? Bytes.empty : ac.raw_bytes(r)) : Bytes.empty

            if has_prev && bytes_eq?(n_b, prev_n) && bytes_eq?(sv_b, prev_sv) && bytes_eq?(at_b, prev_at)
              if prev_matched && (p_acc = prev_accum)
                p_acc.push(raw_ts &* ts_mult, val_ptr[r])
              end
              r += 1
              next
            end

            tkey = {n_b, sv_b, at_b}
            if cached = bytes_tuple_cache[tkey]?
              matched, c_acc = cached
              has_prev = true
              prev_n = n_b
              prev_sv = sv_b
              prev_at = at_b
              prev_matched = matched
              prev_accum = c_acc
              if matched && c_acc
                c_acc.push(raw_ts &* ts_mult, val_ptr[r])
              end
            else
              n_str = n_b.empty? ? "" : String.new(n_b)
              sv_str = sv_b.empty? ? "" : String.new(sv_b)
              at_str = at_b.empty? ? "{}" : String.new(at_b)
              owned_n = n_str.to_slice
              owned_sv = sv_str.to_slice
              owned_at = at_b.empty? ? Bytes.empty : at_str.to_slice
              owned_keys << n_str unless n_str.empty?
              owned_keys << sv_str unless sv_str.empty?
              owned_keys << at_str unless at_b.empty?
              owned_tkey = {owned_n, owned_sv, owned_at}

              if filter_tenant_via_store && (tid = tenant_id) && (s = store)
                unless s.promql_has_series_tuple?(tid, n_str, sv_str, at_str)
                  bytes_tuple_cache[owned_tkey] = {false, nil}
                  has_prev = true
                  prev_n = owned_n
                  prev_sv = owned_sv
                  prev_at = owned_at
                  prev_matched = false
                  prev_accum = nil
                  r += 1
                  next
                end
              end

              l = Evaluator.build_row_labels(n_str, sv_str, at_str)
              matched = Evaluator.matches_selector?(l, selector)
              new_acc : SeriesAccum? = nil
              if matched
                key = Evaluator.label_set_key(l)
                new_acc = grouped[key]?
                unless new_acc
                  new_acc = SeriesAccum.new(l, initial_capacity: 64)
                  grouped[key] = new_acc
                  accum_list << new_acc
                end
                new_acc.push(raw_ts &* ts_mult, val_ptr[r])
              end
              bytes_tuple_cache[owned_tkey] = {matched, new_acc}
              has_prev = true
              prev_n = owned_n
              prev_sv = owned_sv
              prev_at = owned_at
              prev_matched = matched
              prev_accum = new_acc
            end
            r += 1
          end
          return
        end

        # General path (handles series_id, extra label columns, selection vectors, non-Int64/Float64 columns)
        Evaluator.each_logical_row(batch) do |r|
          next if ts_col.null?(r) || val_col.null?(r)

          ts_ns = if filter_ts
                    raw_t = case ts_col
                            when Arrow::Int64Array  then ts_col.raw_value(r)
                            when Arrow::Int32Array  then ts_col.raw_value(r).to_i64
                            when Arrow::UInt64Array then ts_col.raw_value(r).to_i64
                            else                         raise QueryFlow::Error.new("Unsupported metric timestamp column type: #{ts_col.data_type}")
                            end
                    next if raw_t < start_ts || raw_t > end_ts
                    raw_t &* ts_mult
                  else
                    Evaluator.read_timestamp_ns(ts_col, r, resolved)
                  end

          if tb = tenant_bytes
            if tc = tenant_col
              next if tc.null?(r) || !tc.equals_bytes?(r, tb)
            end
          end
          if mnb = metric_name_bytes
            if nc = name_col
              next if nc.null?(r) || !nc.equals_bytes?(r, mnb)
            end
          end
          if eqf = eq_col_filters
            eq_ok = true
            eqf.each do |(fcol, fbytes)|
              if fcol.null?(r) || !fcol.equals_bytes?(r, fbytes)
                eq_ok = false
                break
              end
            end
            next unless eq_ok
          end

          acc : SeriesAccum? = nil
          matched = false

          if sid_c = sid_col
            sid = read_series_id(sid_c, r)
            if allowed = allowed_sids
              next unless allowed.includes?(sid)
            end
            if cached = sid_cache[sid]?
              matched, acc = cached
            else
              lbls : Hash(String, String)? = nil
              if s = store
                if pre = s.promql_labels_for(sid, tenant_id)
                  lbls = pre
                end
              end
              unless lbls
                if name_c = name_col
                  n_str = String.new(name_c.raw_bytes(r))
                  sv_str = svc_col ? String.new(svc_col.raw_bytes(r)) : ""
                  at_str = attrs_col ? String.new(attrs_col.raw_bytes(r)) : "{}"
                  lbls = Evaluator.build_row_labels(n_str, sv_str, at_str)
                end
              end
              if l = lbls
                matched = Evaluator.matches_selector?(l, selector)
                if matched
                  key = Evaluator.label_set_key(l)
                  acc = grouped[key]?
                  unless acc
                    acc = SeriesAccum.new(l, initial_capacity: 64)
                    grouped[key] = acc
                    accum_list << acc
                  end
                end
                sid_cache[sid] = {matched, acc}
              else
                sid_cache[sid] = {false, nil}
              end
            end
          elsif extra_cols.nil?
            n_b = (nc = name_col) ? (nc.null?(r) ? Bytes.empty : nc.raw_bytes(r)) : Bytes.empty
            sv_b = (sc = svc_col) ? (sc.null?(r) ? Bytes.empty : sc.raw_bytes(r)) : Bytes.empty
            at_b = (ac = attrs_col) ? (ac.null?(r) ? Bytes.empty : ac.raw_bytes(r)) : Bytes.empty
            tkey = {n_b, sv_b, at_b}
            if cached = bytes_tuple_cache[tkey]?
              matched, acc = cached
            else
              n_str = n_b.empty? ? "" : String.new(n_b)
              sv_str = sv_b.empty? ? "" : String.new(sv_b)
              at_str = at_b.empty? ? "{}" : String.new(at_b)
              owned_n = n_str.to_slice
              owned_sv = sv_str.to_slice
              owned_at = at_b.empty? ? Bytes.empty : at_str.to_slice
              owned_keys << n_str unless n_str.empty?
              owned_keys << sv_str unless sv_str.empty?
              owned_keys << at_str unless at_b.empty?
              owned_tkey = {owned_n, owned_sv, owned_at}

              if filter_tenant_via_store && (tid = tenant_id) && (s = store)
                unless s.promql_has_series_tuple?(tid, n_str, sv_str, at_str)
                  bytes_tuple_cache[owned_tkey] = {false, nil}
                  next
                end
              end
              l = Evaluator.build_row_labels(n_str, sv_str, at_str)
              matched = Evaluator.matches_selector?(l, selector)
              if matched
                key = Evaluator.label_set_key(l)
                acc = grouped[key]?
                unless acc
                  acc = SeriesAccum.new(l, initial_capacity: 64)
                  grouped[key] = acc
                  accum_list << acc
                end
              end
              bytes_tuple_cache[owned_tkey] = {matched, acc}
            end
          else
            n_str = name_col ? String.new(name_col.raw_bytes(r)) : ""
            sv_str = svc_col ? String.new(svc_col.raw_bytes(r)) : ""
            at_str = attrs_col ? String.new(attrs_col.raw_bytes(r)) : "{}"
            extras = {} of String => String
            extra_cols.each do |(lc, col_arr)|
              unless col_arr.null?(r)
                extras[lc] = String.new(col_arr.raw_bytes(r))
              end
            end
            l = Evaluator.build_row_labels(n_str, sv_str, at_str, extras)
            matched = Evaluator.matches_selector?(l, selector)
            if matched
              key = Evaluator.label_set_key(l)
              acc = grouped[key]?
              unless acc
                acc = SeriesAccum.new(l, initial_capacity: 64)
                grouped[key] = acc
                accum_list << acc
              end
            end
          end

          next unless matched && acc
          acc.push(ts_ns, Evaluator.read_numeric_value(val_col, r))
        end
      end

      # Queries a normalized `datapoints JOIN series` table pair for samples matching `selector` within `[start_ns, end_ns]`.
      private def fetch_normalized_selector_series(
        series_table : String,
        selector : VectorSelector,
        start_ns : Int64,
        end_ns : Int64,
        cancel : CancellationToken,
        tenant_id : String? = nil,
      ) : Hash(Hash(String, String), Array({Int64, Float64}))
        d_schema = lookup_table_schema(@metrics_table)
        s_schema = lookup_table_schema(series_table)
        d_has_tenant = d_schema ? schema_has_col?(d_schema, "tenant_id") : !@query_runner.nil?
        s_has_tenant = s_schema ? schema_has_col?(s_schema, "tenant_id") : true
        s_attrs_col = (s_schema && !schema_has_col?(s_schema, "attributes") && schema_has_col?(s_schema, "attributes_json")) ? "attributes_json" : "attributes"

        where_clauses = [
          "d.time_unix_nano >= #{start_ns}",
          "d.time_unix_nano <= #{end_ns}",
        ]

        if tid = tenant_id
          where_clauses << "s.tenant_id = '#{escape_sql(tid)}'" if s_has_tenant
          where_clauses << "d.tenant_id = '#{escape_sql(tid)}'" if d_has_tenant
        end

        metric_name = extract_metric_name(selector)
        unless metric_name.empty?
          where_clauses << "s.metric_name = '#{escape_sql(metric_name)}'"
        end

        direct_cols = Set(String).new
        direct_cols.add("tenant_id") if s_has_tenant
        if s_schema
          s_schema.fields.each do |f|
            if f.data_type.kind.utf8_view? && f.name != s_attrs_col && f.name != "metric_name"
              direct_cols.add(f.name)
            end
          end
        end

        selector.matchers.each do |m|
          next unless m.op.eq?
          next if m.name == "__name__"
          if direct_cols.includes?(m.name)
            where_clauses << "s.#{m.name} = '#{escape_sql(m.value)}'"
          end
        end
        push_exact_attr_like_clauses(where_clauses, selector, "s.#{s_attrs_col}", direct_cols)

        sql = "SELECT d.series_id, d.time_unix_nano, s.metric_name, d.value, s.#{s_attrs_col} " \
              "FROM #{@metrics_table} d JOIN #{series_table} s ON d.series_id = s.series_id " \
              "WHERE #{where_clauses.join(" AND ")}"

        stream = execute_sql_stream(sql, tenant_id, cancel)
        grouped = {} of String => {Hash(String, String), Array({Int64, Float64})}
        sid_cache = {} of UInt64 => {Hash(String, String), Bool, String}
        store = @series_store

        begin
          stream.each_batch do |batch|
            begin
              sid_col = batch["series_id"]
              ts_col = batch["time_unix_nano"].as(Arrow::Int64Array)
              name_col = batch["metric_name"].as(Arrow::Utf8ViewArray)
              val_col = batch["value"].as(Arrow::Float64Array)
              attrs_col = batch[s_attrs_col].as(Arrow::Utf8ViewArray)

              Evaluator.each_logical_row(batch) do |r|
                sid = read_series_id(sid_col, r)
                lbls : Hash(String, String)
                matched : Bool
                key : String

                if cached = sid_cache[sid]?
                  lbls, matched, key = cached
                else
                  pre = store.try(&.promql_labels_for(sid, tenant_id))
                  lbls = pre || Evaluator.build_row_labels(
                    String.new(name_col.raw_bytes(r)),
                    "",
                    String.new(attrs_col.raw_bytes(r)),
                  )
                  matched = Evaluator.matches_selector?(lbls, selector)
                  key = matched ? Evaluator.label_set_key(lbls) : ""
                  sid_cache[sid] = {lbls, matched, key}
                end

                next unless matched
                entry = grouped[key]?
                unless entry
                  entry = {lbls, [] of {Int64, Float64}}
                  grouped[key] = entry
                end
                entry[1] << {ts_col.raw_value(r), val_col.raw_value(r)}
              end
            ensure
              batch.release
            end
          end
        ensure
          stream.close
        end

        result = {} of Hash(String, String) => Array({Int64, Float64})
        grouped.each_value { |(lbls, pts)| result[lbls] = pts }
        result
      end

      # Scans distinct series label maps from `@series_table` or `@metrics_table` when no `SeriesIndex` is attached.
      private def fetch_all_series_labels(
        tenant_id : String? = nil,
        cancel : CancellationToken = CancellationToken.new,
      ) : Array(Hash(String, String))
        if stbl = @series_table
          s_schema = lookup_table_schema(stbl)
          s_has_tenant = s_schema ? schema_has_col?(s_schema, "tenant_id") : true
          s_attrs_col = (s_schema && !schema_has_col?(s_schema, "attributes") && schema_has_col?(s_schema, "attributes_json")) ? "attributes_json" : "attributes"
          where_sql = (tenant_id && s_has_tenant) ? " WHERE tenant_id = '#{escape_sql(tenant_id)}'" : ""
          sql = "SELECT metric_name, #{s_attrs_col} FROM #{stbl}#{where_sql}"

          stream = execute_sql_stream(sql, tenant_id, cancel)
          seen = {} of String => Hash(String, String)
          begin
            stream.each_batch do |batch|
              begin
                name_col = batch["metric_name"].as(Arrow::Utf8ViewArray)
                attrs_col = batch[s_attrs_col].as(Arrow::Utf8ViewArray)
                Evaluator.each_logical_row(batch) do |r|
                  lbls = Evaluator.build_row_labels(
                    String.new(name_col.raw_bytes(r)),
                    "",
                    String.new(attrs_col.raw_bytes(r)),
                  )
                  seen[Evaluator.label_set_key(lbls)] = lbls
                end
              ensure
                batch.release
              end
            end
          ensure
            stream.close
          end
          return seen.values
        end

        m_schema = lookup_table_schema(@metrics_table)
        resolved = @table_schema.resolve_against(m_schema)

        name_col_name = resolved.metric_name_column
        attrs_col_name = resolved.attributes_column
        svc_col_name = resolved.service_name_column
        tenant_col_name = resolved.tenant_id_column

        has_tenant = m_schema ? !tenant_col_name.nil? : (!@query_runner.nil? && !@table_schema.tenant_id_column.nil?)
        tenant_col_sql = tenant_col_name || @table_schema.tenant_id_column || "tenant_id"
        has_svc = m_schema ? !svc_col_name.nil? : !@table_schema.service_name_column.nil?
        svc_col_sql = svc_col_name || @table_schema.service_name_column || "service_name"
        has_attrs = m_schema ? !attrs_col_name.nil? : !@table_schema.attributes_column.nil?
        attrs_col_sql = attrs_col_name || @table_schema.attributes_column || "attributes_json"

        extra_label_cols = resolved.label_columns.select do |lc|
          (m_schema.nil? || schema_has_col?(m_schema, lc)) && lc != svc_col_sql && lc != name_col_name && lc != attrs_col_sql
        end

        select_cols = [name_col_name]
        select_cols << svc_col_sql if has_svc
        select_cols << attrs_col_sql if has_attrs
        extra_label_cols.each { |lc| select_cols << lc unless select_cols.includes?(lc) }

        where_sql = (tenant_id && has_tenant) ? " WHERE #{tenant_col_sql} = '#{escape_sql(tenant_id)}'" : ""
        sql = "SELECT #{select_cols.join(", ")} FROM #{@metrics_table}#{where_sql}"

        stream = execute_sql_stream(sql, tenant_id, cancel)
        seen = {} of String => Hash(String, String)
        begin
          stream.each_batch do |batch|
            begin
              name_col = batch[name_col_name].as(Arrow::Utf8ViewArray)
              svc_col = has_svc ? batch[svc_col_sql].as(Arrow::Utf8ViewArray) : nil
              attrs_col = has_attrs ? batch[attrs_col_sql].as(Arrow::Utf8ViewArray) : nil
              extra_cols = extra_label_cols.map { |lc| {lc, batch[lc].as(Arrow::Utf8ViewArray)} }

              Evaluator.each_logical_row(batch) do |r|
                extras = extra_cols.empty? ? nil : begin
                  h = {} of String => String
                  extra_cols.each do |(lc, col_arr)|
                    h[lc] = String.new(col_arr.raw_bytes(r)) unless col_arr.null?(r)
                  end
                  h
                end
                lbls = Evaluator.build_row_labels(
                  String.new(name_col.raw_bytes(r)),
                  svc_col ? String.new(svc_col.raw_bytes(r)) : "",
                  attrs_col ? String.new(attrs_col.raw_bytes(r)) : "{}",
                  extras,
                )
                seen[Evaluator.label_set_key(lbls)] = lbls
              end
            ensure
              batch.release
            end
          end
        ensure
          stream.close
        end
        seen.values
      end

      # Escapes single quotes in `s` for safe inclusion in a SQL string literal.
      private def escape_sql(s : String) : String
        s.gsub('\'', "''")
      end
    end
  end
end
