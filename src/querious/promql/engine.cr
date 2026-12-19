require "json"
require "querious-engine"
require "querious-functions"
require "./ast"
require "./parser"

module Querious
  module PromQL
    # Shared O(S + T) vectorized PromQL AST evaluator used by both `Engine`
    # and the relational `PromEvalExec` physical operator.
    module Evaluator
      extend self

      # Pre-sorted, prefix-indexed time series cached once per selector scan
      # for O(S + T) sliding-window evaluation across all range steps.
      class CachedSeries
        getter labels : Hash(String, String)
        getter timestamps : Array(Int64)
        getter values : Array(Float64)
        getter prefix_inc : Array(Float64)
        getter prefix_sum : Array(Float64)
        getter? has_non_finite : Bool

        def initialize(@labels : Hash(String, String), pts : Array({Int64, Float64}))
          pts.sort_by!(&.[0])
          n = pts.size
          @timestamps = Array(Int64).new(n)
          @values = Array(Float64).new(n)
          @prefix_inc = Array(Float64).new(n)
          @prefix_sum = Array(Float64).new(n)
          non_finite = false

          inc_acc = 0.0
          sum_acc = 0.0
          pts.each_with_index do |(ts, val), i|
            @timestamps << ts
            @values << val
            non_finite = true unless val.finite?
            if i > 0
              prev = @values[i - 1]
              inc_acc += (val < prev ? val : (val - prev))
            end
            sum_acc += val
            @prefix_inc << inc_acc
            @prefix_sum << sum_acc
          end
          @has_non_finite = non_finite
        end

        # Counter increase over `[left, right)` in O(1) via precomputed prefix sums
        # (with direct scan fallback for tiny windows or non-finite values).
        def range_increase(left : Int32, right : Int32) : Float64?
          n = right - left
          return nil if n < 2
          if @has_non_finite || n <= 8
            total = 0.0
            prev = @values[left]
            i = left + 1
            while i < right
              curr = @values[i]
              total += (curr < prev ? curr : (curr - prev))
              prev = curr
              i += 1
            end
            return total
          end
          @prefix_inc[right - 1] - @prefix_inc[left]
        end

        # Sum over `[left, right)` in O(1) via precomputed prefix sums
        # (with direct scan fallback for tiny windows or non-finite values).
        def range_sum(left : Int32, right : Int32) : Float64
          n = right - left
          return 0.0 if n <= 0
          if @has_non_finite || n <= 8
            acc = 0.0
            i = left
            while i < right
              acc += @values[i]
              i += 1
            end
            return acc
          end
          left == 0 ? @prefix_sum[right - 1] : (@prefix_sum[right - 1] - @prefix_sum[left - 1])
        end
      end

      # Monotonic sliding-window cursor for O(S + T) evaluation of range
      # functions across monotonically increasing evaluation timestamps.
      class WindowCursor
        property left : Int32 = 0
        property right : Int32 = 0
        property last_eval_ns : Int64 = Int64::MIN
        getter deque = Deque(Int32).new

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

      # Pre-fetched selector cache and per-AST-node sliding-window state for
      # single-scan vectorized `query_range` and `PromEvalExec` evaluation.
      class RangeEvalContext
        getter selector_data : Hash(String, Array(CachedSeries))
        getter query_start_ns : Int64
        getter query_end_ns : Int64
        getter lookback_ns : Int64
        getter vector_cursors = {} of UInt64 => {Array(Int32), Int64}
        getter matrix_cursors = {} of UInt64 => Array(WindowCursor)

        def initialize(
          @selector_data : Hash(String, Array(CachedSeries)),
          @query_start_ns : Int64 = 0_i64,
          @query_end_ns : Int64 = 0_i64,
          @lookback_ns : Int64 = Engine::DEFAULT_LOOKBACK_NS,
        )
        end

        def fork_cursors : RangeEvalContext
          RangeEvalContext.new(@selector_data, @query_start_ns, @query_end_ns, @lookback_ns)
        end

        def series_for(sel_key : String) : Array(CachedSeries)
          @selector_data[sel_key]? || [] of CachedSeries
        end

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

        def matrix_cursor_array(node_id : UInt64, count : Int32) : Array(WindowCursor)
          @matrix_cursors[node_id] ||= Array(WindowCursor).new(count) { WindowCursor.new }
        end
      end

      def selector_cache_key(selector : VectorSelector) : String
        String.build do |io|
          io << selector.metric_name << '\0'
          sorted = selector.matchers.sort_by { |m| {m.name, m.op.value, m.value} }
          sorted.each do |m|
            io << m.name << '\u0001' << m.op.value << '\u0001' << m.value << '\0'
          end
        end
      end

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
          collect_selectors(
            expr.expr,
            eff_start - expr.range_ns - expr.step_ns,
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
        when BinaryExpr
          collect_selectors(expr.lhs, cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, lookback_ns, collected)
          collect_selectors(expr.rhs, cur_start_ns, cur_end_ns, query_start_ns, query_end_ns, lookback_ns, collected)
        end
      end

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
        when BinaryExpr
          eval_binary(expr, eval_ns, eval_sec, cancel, ctx)
        else
          raise ParseError.new("Unsupported PromQL expression: #{expr.class}")
        end
      end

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

      def matches_selector?(labels : Hash(String, String), selector : VectorSelector) : Bool
        if !selector.metric_name.empty? && labels["__name__"]? != selector.metric_name
          return false
        end
        selector.matchers.all?(&.matches?(labels))
      end

      def label_set_key(labels : Hash(String, String)) : String
        String.build do |io|
          labels.keys.sort.each do |k|
            io << k << '=' << labels[k] << '\0'
          end
        end
      end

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

      def read_numeric_value(col : Columnar::ColumnArray, row : Int32) : Float64
        case col
        when Columnar::Float64Array then col.raw_value(row)
        when Columnar::Float32Array then col.raw_value(row).to_f64
        when Columnar::Int64Array   then col.raw_value(row).to_f64
        when Columnar::Int32Array   then col.raw_value(row).to_f64
        when Columnar::Int16Array   then col.raw_value(row).to_f64
        when Columnar::Int8Array    then col.raw_value(row).to_f64
        when Columnar::UInt64Array  then col.raw_value(row).to_f64
        when Columnar::UInt32Array  then col.raw_value(row).to_f64
        else
          raise Querious::Error.new("Unsupported metric value column type: #{col.data_type}")
        end
      end

      def read_timestamp_ns(col : Columnar::ColumnArray, row : Int32, table_schema : MetricTableSchema) : Int64
        raw = case col
              when Columnar::Int64Array  then col.raw_value(row)
              when Columnar::Int32Array  then col.raw_value(row).to_i64
              when Columnar::UInt64Array then col.raw_value(row).to_i64
              else
                raise Querious::Error.new("Unsupported metric timestamp column type: #{col.data_type}")
              end
        table_schema.table_ts_to_ns(raw)
      end

      def each_logical_row(batch : Columnar::RecordBatch, & : Int32 ->) : Nil
        if sel = batch.selection
          sel_ptr = sel.indices_ptr
          sel.length.times { |k| yield sel_ptr[k].to_i32 }
        else
          batch.physical_row_count.times { |r| yield r }
        end
      end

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

      private def apply_time_modifiers(
        eval_ns : Int64,
        offset_ns : Int64,
        at_mod : AtModifier,
        ctx : RangeEvalContext,
      ) : Int64
        at_mod.resolve(eval_ns, ctx.query_start_ns, ctx.query_end_ns) - offset_ns
      end

      private def eval_subquery(
        sub : SubqueryExpr,
        eval_ns : Int64,
        cancel : CancellationToken,
        ctx : RangeEvalContext,
      ) : {Array(CachedSeries), Int64}
        eff_eval_ns = apply_time_modifiers(eval_ns, sub.offset_ns, sub.at_modifier, ctx)
        step_ns = sub.step_ns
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
              res_lbls = series.labels.dup
              res_lbls.delete("__name__")
              out << InstantSample.new(res_lbls, eval_sec, v)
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
              res_lbls = series.labels.dup
              res_lbls.delete("__name__")
              out << InstantSample.new(res_lbls, eval_sec, v)
            end
          end
          out
        else
          raise ParseError.new("#{expr.func} requires a range vector or subquery argument")
        end
      end

      private def compute_range_value(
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

      def is_scalar_expr?(expr : Expr) : Bool
        case expr
        when NumberLit
          true
        when CallExpr
          expr.func == "scalar" || expr.func == "time" || expr.func == "pi"
        when BinaryExpr
          is_scalar_expr?(expr.lhs) && is_scalar_expr?(expr.rhs)
        else
          false
        end
      end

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
              raise Querious::Error.new("found duplicate series for the match group; use group_left or group_right")
            end
          when VectorMatchCardinality::ManyToOne
            if r_list.size > 1
              raise Querious::Error.new("found duplicate series for the match group on the right-hand side of group_left")
            end
          when VectorMatchCardinality::OneToMany
            if l_list.size > 1
              raise Querious::Error.new("found duplicate series for the match group on the left-hand side of group_right")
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

      private def comparison_op?(op : String) : Bool
        op == "==" || op == "!=" || op == "<" || op == "<=" || op == ">" || op == ">="
      end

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
    class Engine
      DEFAULT_LOOKBACK_NS = 300_i64 * 1_000_000_000_i64 # 5 minutes

      alias QueryRunner = Proc(String, String?, CancellationToken, RecordBatchStream)

      getter session : Session
      getter metrics_table : String
      getter table_schema : MetricTableSchema
      getter series_store : SeriesIndex?
      getter series_table : String?
      getter lookback_ns : Int64
      getter query_runner : QueryRunner?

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
          raw_series = fetch_selector_series(selector, fetch_start, fetch_end, cancel, tenant_id)
          cached = Array(Evaluator::CachedSeries).new(raw_series.size)
          raw_series.each do |lbls, pts|
            next if pts.empty?
            cached << Evaluator::CachedSeries.new(lbls, pts)
          end
          selector_data[sel_key] = cached
        end

        Evaluator::RangeEvalContext.new(selector_data, start_ns, end_ns, @lookback_ns)
      end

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

      private def lookup_table_schema(table_name : String) : Columnar::Schema?
        parts = table_name.split('.')
        if parts.size == 1
          cat = @session.catalog?(@session.default_catalog_name)
          sch = cat.try(&.schema?(@session.default_schema_name))
          sch.try(&.table?(parts[0])).try(&.schema)
        elsif parts.size == 2
          cat = @session.catalog?(@session.default_catalog_name)
          sch = cat.try(&.schema?(parts[0]))
          sch.try(&.table?(parts[1])).try(&.schema)
        elsif parts.size == 3
          cat = @session.catalog?(parts[0])
          sch = cat.try(&.schema?(parts[1]))
          sch.try(&.table?(parts[2])).try(&.schema)
        else
          nil
        end
      end

      private def extract_metric_name(selector : VectorSelector) : String
        return selector.metric_name unless selector.metric_name.empty?
        selector.matchers.each do |m|
          return m.value if m.name == "__name__" && m.op.eq?
        end
        ""
      end

      private def build_index_matchers(selector : VectorSelector) : Array(Matcher)
        list = Array(Matcher).new(selector.matchers.size + (selector.metric_name.empty? ? 0 : 1))
        unless selector.metric_name.empty?
          list << Matcher.new("__name__", MatchOp::Eq, selector.metric_name)
        end
        selector.matchers.each { |m| list << m }
        list
      end

      private def read_series_id(col : Columnar::ColumnArray, row : Int32) : UInt64
        case col
        when Columnar::UInt64Array
          col.raw_value(row)
        when Columnar::Int64Array
          col.raw_value(row).to_u64!
        else
          raise Querious::Error.new("Unsupported series_id column type: #{col.class}")
        end
      end

      private def safe_json_key_for_like?(key : String) : Bool
        return false if key.empty?
        key.each_char do |c|
          return false unless c.ascii_alphanumeric? || c == '.' || c == '-' || c == ':' || c == '/'
        end
        true
      end

      private def safe_json_val_for_like?(val : String) : Bool
        return false if val.empty?
        return false if val.includes?('.') && val.to_f64?
        val.each_char do |c|
          return false unless c.ascii_alphanumeric? || c == '.' || c == '-' || c == ':' || c == '/' || c == '+' || c == '@'
        end
        true
      end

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

      private def schema_has_col?(schema : Columnar::Schema?, name : String) : Bool
        return false unless schema
        !schema.index_of?(name).nil?
      end

      private def schema_field(schema : Columnar::Schema?, name : String) : Columnar::Field?
        return nil unless schema
        if idx = schema.index_of?(name)
          schema[idx]
        end
      end

      # Translates a PromQL selector + time bounds into a single SQL query over
      # the configured metric table (or normalized `datapoints` + `series`) and
      # returns grouped `{label_map => [(time_unix_nano, value), ...]}`.
      private def fetch_selector_series(
        selector : VectorSelector,
        start_ns : Int64,
        end_ns : Int64,
        cancel : CancellationToken,
        tenant_id : String? = nil,
      ) : Hash(Hash(String, String), Array({Int64, Float64}))
        if stbl = @series_table
          return fetch_normalized_selector_series(stbl, selector, start_ns, end_ns, cancel, tenant_id)
        end

        m_schema = lookup_table_schema(@metrics_table)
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

        where_clauses = [
          "#{ts_col_name} >= #{start_ts}",
          "#{ts_col_name} <= #{end_ts}",
        ]

        if (tid = tenant_id) && has_tenant
          where_clauses << "#{tenant_col_sql} = '#{escape_sql(tid)}'"
        end

        metric_name = extract_metric_name(selector)
        if !metric_name.empty? && has_name
          where_clauses << "#{name_col_name} = '#{escape_sql(metric_name)}'"
        end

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

        selector.matchers.each do |m|
          next unless m.op.eq?
          next if m.name == "__name__"
          if direct_cols.includes?(m.name)
            where_clauses << "#{m.name} = '#{escape_sql(m.value)}'"
          end
        end

        # Fast SeriesIndex series_id pushdown & O(1) label lookup when series_id column exists
        store = @series_store
        allowed_sids : Set(UInt64)? = nil
        if has_sid && store && sid_col_name
          store_matchers = build_index_matchers(selector)
          matched_entries = store.promql_match_series(store_matchers, tenant_id)
          if matched_entries.empty? && store.promql_series_count(tenant_id) > 0
            return {} of Hash(String, String) => Array({Int64, Float64})
          end
          unless matched_entries.empty?
            allowed_sids = Set(UInt64).new(matched_entries.size)
            matched_entries.each { |(sid, _)| allowed_sids.add(sid) }
            if allowed_sids.size <= 512
              sid_field = schema_field(m_schema, sid_col_name)
              is_i64 = sid_field.try(&.data_type.kind.int64?) || false
              if is_i64
                in_list = matched_entries.map { |(sid, _)| sid.to_i64!.to_s }.join(", ")
                where_clauses << "#{sid_col_name} IN (#{in_list})"
              elsif matched_entries.all? { |(sid, _)| sid <= Int64::MAX.to_u64 }
                in_list = matched_entries.map { |(sid, _)| sid.to_s }.join(", ")
                where_clauses << "#{sid_col_name} IN (#{in_list})"
              end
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
        grouped = {} of String => {Hash(String, String), Array({Int64, Float64})}
        sid_cache = {} of UInt64 => {Hash(String, String), Bool, String}
        tuple_cache = {} of {String, String, String} => {Hash(String, String), Bool, String}
        filter_tenant_via_store = !tenant_id.nil? && !has_tenant && !store.nil?

        begin
          stream.each_batch do |batch|
            begin
              ts_col = batch[ts_col_name]
              val_col = batch[val_col_name]
              sid_col = (has_sid && sid_col_name) ? batch[sid_col_name] : nil
              svc_col = has_svc ? batch[svc_col_sql].as(Columnar::Utf8ViewArray) : nil
              name_col = has_name ? batch[name_col_name].as(Columnar::Utf8ViewArray) : nil
              attrs_col = has_attrs ? batch[attrs_col_sql].as(Columnar::Utf8ViewArray) : nil
              extra_cols = extra_label_cols.map { |lc| {lc, batch[lc].as(Columnar::Utf8ViewArray)} }

              Evaluator.each_logical_row(batch) do |r|
                lbls : Hash(String, String)? = nil
                matched = false
                key = ""

                if sid_c = sid_col
                  sid = read_series_id(sid_c, r)
                  if allowed = allowed_sids
                    next unless allowed.includes?(sid)
                  end
                  if cached = sid_cache[sid]?
                    lbls, matched, key = cached
                  else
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
                      key = matched ? Evaluator.label_set_key(l) : ""
                      sid_cache[sid] = {l, matched, key}
                    else
                      sid_cache[sid] = { {} of String => String, false, "" }
                    end
                  end
                elsif extra_cols.empty?
                  n_str = name_col ? String.new(name_col.raw_bytes(r)) : ""
                  sv_str = svc_col ? String.new(svc_col.raw_bytes(r)) : ""
                  at_str = attrs_col ? String.new(attrs_col.raw_bytes(r)) : "{}"
                  tkey = {n_str, sv_str, at_str}
                  if cached = tuple_cache[tkey]?
                    lbls, matched, key = cached
                  else
                    if filter_tenant_via_store && (tid = tenant_id) && (s = store)
                      unless s.promql_has_series_tuple?(tid, n_str, sv_str, at_str)
                        tuple_cache[tkey] = { {} of String => String, false, "" }
                        next
                      end
                    end
                    l = Evaluator.build_row_labels(n_str, sv_str, at_str)
                    matched = Evaluator.matches_selector?(l, selector)
                    key = matched ? Evaluator.label_set_key(l) : ""
                    lbls = l
                    tuple_cache[tkey] = {l, matched, key}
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
                  key = matched ? Evaluator.label_set_key(l) : ""
                  lbls = l
                end

                next unless matched && lbls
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

        result = {} of Hash(String, String) => Array({Int64, Float64})
        grouped.each_value { |(lbls, pts)| result[lbls] = pts }
        result
      end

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
              ts_col = batch["time_unix_nano"].as(Columnar::Int64Array)
              name_col = batch["metric_name"].as(Columnar::Utf8ViewArray)
              val_col = batch["value"].as(Columnar::Float64Array)
              attrs_col = batch[s_attrs_col].as(Columnar::Utf8ViewArray)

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
                name_col = batch["metric_name"].as(Columnar::Utf8ViewArray)
                attrs_col = batch[s_attrs_col].as(Columnar::Utf8ViewArray)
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
              name_col = batch[name_col_name].as(Columnar::Utf8ViewArray)
              svc_col = has_svc ? batch[svc_col_sql].as(Columnar::Utf8ViewArray) : nil
              attrs_col = has_attrs ? batch[attrs_col_sql].as(Columnar::Utf8ViewArray) : nil
              extra_cols = extra_label_cols.map { |lc| {lc, batch[lc].as(Columnar::Utf8ViewArray)} }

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

      private def escape_sql(s : String) : String
        s.gsub('\'', "''")
      end
    end
  end
end
