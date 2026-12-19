require "json"
require "querious-engine"

module Querious
  # Pure-Crystal PromQL parser, AST, relational `LogicalPlanner` / `ExecutionPlan`,
  # vectorized sliding-window evaluator, and Prometheus/Grafana HTTP API handler.
  module PromQL
    class ParseError < Querious::Error
    end

    # Raised when an HTTP request body exceeds configured safety limits.
    class PayloadTooLargeError < Querious::Error
      getter limit_bytes : Int64

      def initialize(message : String, @limit_bytes : Int64)
        super(message)
      end
    end

    # Metric family metadata returned by `/api/v1/metadata`.
    struct MetricMeta
      getter metric_type : String
      getter help : String
      getter unit : String

      def initialize(@metric_type : String = "gauge", @help : String = "", @unit : String = "")
      end
    end

    # Configurable metric table schema mapping PromQL concepts onto any Querious
    # table (OTel `otel_metrics`, generic `metrics`, or custom metric tables).
    struct MetricTableSchema
      getter table_name : String
      getter metric_name_column : String
      getter timestamp_column : String
      getter value_column : String
      getter attributes_column : String?
      getter tenant_id_column : String?
      getter service_name_column : String?
      getter series_id_column : String?
      getter label_columns : Array(String)
      getter timestamp_unit : Columnar::TimeUnit

      def initialize(
        @table_name : String = "otel_metrics",
        @metric_name_column : String = "metric_name",
        @timestamp_column : String = "timestamp",
        @value_column : String = "value",
        @attributes_column : String? = "attributes",
        @tenant_id_column : String? = "tenant_id",
        @service_name_column : String? = nil,
        @series_id_column : String? = nil,
        @label_columns : Array(String) = [] of String,
        @timestamp_unit : Columnar::TimeUnit = Columnar::TimeUnit::Nanosecond,
      )
      end

      # Default schema matching Querious OTel's `otel_metrics` table while also
      # gracefully auto-adapting to `metric_name`/`timestamp`/`attributes` aliases.
      def self.otel_default(table_name : String = "otel_metrics") : MetricTableSchema
        new(
          table_name: table_name,
          metric_name_column: "name",
          timestamp_column: "time_unix_nano",
          value_column: "value",
          attributes_column: "attributes_json",
          tenant_id_column: "tenant_id",
          service_name_column: "service_name",
          series_id_column: "series_id",
          label_columns: [] of String,
          timestamp_unit: Columnar::TimeUnit::Nanosecond,
        )
      end

      # Converts a timestamp in nanoseconds to this table's stored numeric unit.
      def ns_to_table_ts(ns : Int64) : Int64
        case @timestamp_unit
        when Columnar::TimeUnit::Second      then ns // 1_000_000_000_i64
        when Columnar::TimeUnit::Millisecond then ns // 1_000_000_i64
        when Columnar::TimeUnit::Microsecond then ns // 1_000_i64
        else                                      ns
        end
      end

      # Converts a timestamp in nanoseconds to this table's upper bound (ceiling).
      def ns_to_table_ts_ceil(ns : Int64) : Int64
        case @timestamp_unit
        when Columnar::TimeUnit::Second
          (ns + 999_999_999_i64) // 1_000_000_000_i64
        when Columnar::TimeUnit::Millisecond
          (ns + 999_999_i64) // 1_000_000_i64
        when Columnar::TimeUnit::Microsecond
          (ns + 999_i64) // 1_000_i64
        else
          ns
        end
      end

      # Converts a stored table timestamp value into epoch nanoseconds.
      def table_ts_to_ns(raw_ts : Int64) : Int64
        case @timestamp_unit
        when Columnar::TimeUnit::Second      then raw_ts &* 1_000_000_000_i64
        when Columnar::TimeUnit::Millisecond then raw_ts &* 1_000_000_i64
        when Columnar::TimeUnit::Microsecond then raw_ts &* 1_000_i64
        else                                      raw_ts
        end
      end

      # Resolves column aliases and timestamp unit against an actual registered
      # `Columnar::Schema` when available.
      def resolve_against(schema : Columnar::Schema?) : MetricTableSchema
        return self unless schema

        ts_col = if !schema.index_of?(@timestamp_column).nil?
                   @timestamp_column
                 elsif !schema.index_of?("time_unix_nano").nil?
                   "time_unix_nano"
                 elsif !schema.index_of?("timestamp").nil?
                   "timestamp"
                 else
                   @timestamp_column
                 end

        ts_unit = @timestamp_unit
        if ts_idx = schema.index_of?(ts_col)
          if u = schema[ts_idx].data_type.time_unit
            ts_unit = u
          end
        end

        name_col = if !schema.index_of?(@metric_name_column).nil?
                     @metric_name_column
                   elsif !schema.index_of?("name").nil?
                     "name"
                   elsif !schema.index_of?("metric_name").nil?
                     "metric_name"
                   else
                     @metric_name_column
                   end

        attrs_col = if (ac = @attributes_column) && !schema.index_of?(ac).nil?
                      ac
                    elsif !@attributes_column.nil? && !schema.index_of?("attributes_json").nil?
                      "attributes_json"
                    elsif !@attributes_column.nil? && !schema.index_of?("attributes").nil?
                      "attributes"
                    else
                      nil
                    end

        tenant_col = if (tc = @tenant_id_column) && !schema.index_of?(tc).nil?
                       tc
                     elsif !@tenant_id_column.nil? && !schema.index_of?("tenant_id").nil?
                       "tenant_id"
                     else
                       nil
                     end

        svc_col = if (sc = @service_name_column) && !schema.index_of?(sc).nil?
                    sc
                  elsif !@service_name_column.nil? && !schema.index_of?("service_name").nil?
                    "service_name"
                  else
                    nil
                  end

        sid_col = if (sic = @series_id_column) && !schema.index_of?(sic).nil?
                    sic
                  elsif !@series_id_column.nil? && !schema.index_of?("series_id").nil?
                    "series_id"
                  else
                    nil
                  end

        MetricTableSchema.new(
          table_name: @table_name,
          metric_name_column: name_col,
          timestamp_column: ts_col,
          value_column: @value_column,
          attributes_column: attrs_col,
          tenant_id_column: tenant_col,
          service_name_column: svc_col,
          series_id_column: sid_col,
          label_columns: @label_columns,
          timestamp_unit: ts_unit,
        )
      end
    end

    # Optional inverted series index interface decoupling PromQL from any
    # specific ingestion store (such as `Querious::Otel::SeriesStore`).
    module SeriesIndex
      abstract def promql_label_names(tenant_id : String? = nil) : Array(String)
      abstract def promql_label_values(label_name : String, tenant_id : String? = nil) : Array(String)
      abstract def promql_all_series_labels(tenant_id : String? = nil) : Array(Hash(String, String))
      abstract def promql_match_series(matchers : Array(Matcher), tenant_id : String? = nil) : Array({UInt64, Hash(String, String)})
      abstract def promql_series_count(tenant_id : String? = nil) : Int64
      abstract def promql_labels_for(series_id : UInt64, tenant_id : String? = nil) : Hash(String, String)?
      abstract def promql_has_series_tuple?(tenant_id : String, metric_name : String, service_name : String, attributes_json : String) : Bool
    end

    enum MatchOp : UInt8
      Eq
      Neq
      Regex
      NotRegex

      def matches?(actual : String, pattern : String, regex : ::Regex? = nil) : Bool
        case self
        when Eq       then actual == pattern
        when Neq      then actual != pattern
        when Regex    then (regex || ::Regex.new("\\A(?:#{pattern})\\z")).matches?(actual)
        when NotRegex then !(regex || ::Regex.new("\\A(?:#{pattern})\\z")).matches?(actual)
        else               false
        end
      end

      def symbol : String
        case self
        when Eq       then "="
        when Neq      then "!="
        when Regex    then "=~"
        when NotRegex then "!~"
        else               "="
        end
      end
    end

    struct Matcher
      getter name : String
      getter op : MatchOp
      getter value : String
      getter regex : Regex?

      def initialize(@name : String, @op : MatchOp, @value : String)
        @regex = (@op.regex? || @op.not_regex?) ? Regex.new("\\A(?:#{@value})\\z") : nil
      end

      def matches?(labels : Hash(String, String)) : Bool
        @op.matches?(labels[@name]? || "", @value, @regex)
      end

      def to_s(io : IO) : Nil
        io << @name << @op.symbol << @value.inspect
      end
    end

    enum AtModifierKind : UInt8
      None
      Timestamp
      Start
      End
    end

    struct AtModifier
      getter kind : AtModifierKind
      getter timestamp_ns : Int64

      def initialize(@kind : AtModifierKind = AtModifierKind::None, @timestamp_ns : Int64 = 0_i64)
      end

      def none? : Bool
        @kind.none?
      end

      def resolve(eval_ns : Int64, query_start_ns : Int64, query_end_ns : Int64) : Int64
        case @kind
        when AtModifierKind::Timestamp then @timestamp_ns
        when AtModifierKind::Start     then query_start_ns
        when AtModifierKind::End       then query_end_ns
        else                                eval_ns
        end
      end
    end

    enum VectorMatchCardinality : UInt8
      OneToOne
      ManyToOne # group_left
      OneToMany # group_right
    end

    struct VectorMatching
      getter? on : Bool
      getter matching_labels : Array(String)
      getter cardinality : VectorMatchCardinality
      getter include_labels : Array(String)
      getter? return_bool : Bool

      def initialize(
        @on : Bool = false,
        @matching_labels : Array(String) = [] of String,
        @cardinality : VectorMatchCardinality = VectorMatchCardinality::OneToOne,
        @include_labels : Array(String) = [] of String,
        @return_bool : Bool = false,
      )
      end
    end

    abstract class Expr
      abstract def to_s(io : IO) : Nil
    end

    class NumberLit < Expr
      getter value : Float64

      def initialize(@value : Float64)
      end

      def to_s(io : IO) : Nil
        io << @value
      end
    end

    class StringLit < Expr
      getter value : String

      def initialize(@value : String)
      end

      def to_s(io : IO) : Nil
        io << @value.inspect
      end
    end

    class UnaryExpr < Expr
      getter op : String
      getter expr : Expr

      def initialize(@op : String, @expr : Expr)
      end

      def to_s(io : IO) : Nil
        io << '(' << @op
        @expr.to_s(io)
        io << ')'
      end
    end

    class VectorSelector < Expr
      getter metric_name : String
      getter matchers : Array(Matcher)
      getter offset_ns : Int64
      getter at_modifier : AtModifier

      def initialize(
        @metric_name : String,
        @matchers : Array(Matcher) = [] of Matcher,
        @offset_ns : Int64 = 0_i64,
        @at_modifier : AtModifier = AtModifier.new,
      )
      end

      def to_s(io : IO) : Nil
        io << @metric_name
        unless @matchers.empty?
          io << '{'
          @matchers.each_with_index do |m, idx|
            io << ',' if idx > 0
            m.to_s(io)
          end
          io << '}'
        end
        if @offset_ns != 0_i64
          io << " offset " << (@offset_ns // 1_000_000_000_i64) << 's'
        end
      end
    end

    class MatrixSelector < Expr
      getter selector : VectorSelector
      getter range_ns : Int64
      getter offset_ns : Int64
      getter at_modifier : AtModifier

      def initialize(
        @selector : VectorSelector,
        @range_ns : Int64,
        @offset_ns : Int64 = 0_i64,
        @at_modifier : AtModifier = AtModifier.new,
      )
      end

      def to_s(io : IO) : Nil
        @selector.to_s(io)
        io << '[' << (@range_ns // 1_000_000_000_i64) << "s]"
      end
    end

    class SubqueryExpr < Expr
      getter expr : Expr
      getter range_ns : Int64
      getter step_ns : Int64
      getter offset_ns : Int64
      getter at_modifier : AtModifier

      def initialize(
        @expr : Expr,
        @range_ns : Int64,
        @step_ns : Int64,
        @offset_ns : Int64 = 0_i64,
        @at_modifier : AtModifier = AtModifier.new,
      )
      end

      def to_s(io : IO) : Nil
        io << '('
        @expr.to_s(io)
        io << ")[" << (@range_ns // 1_000_000_000_i64) << "s:" << (@step_ns // 1_000_000_000_i64) << "s]"
      end
    end

    class CallExpr < Expr
      getter func : String
      getter args : Array(Expr)

      def initialize(@func : String, @args : Array(Expr))
      end

      def to_s(io : IO) : Nil
        io << @func << '('
        @args.each_with_index do |a, idx|
          io << ", " if idx > 0
          a.to_s(io)
        end
        io << ')'
      end
    end

    class AggregateExpr < Expr
      getter op : String
      getter expr : Expr
      getter grouping : Array(String)
      getter? without : Bool
      getter param : Expr?

      def initialize(
        @op : String,
        @expr : Expr,
        @grouping : Array(String) = [] of String,
        @without : Bool = false,
        @param : Expr? = nil,
      )
      end

      def to_s(io : IO) : Nil
        io << @op
        if !@grouping.empty? || @without
          io << (@without ? " without (" : " by (") << @grouping.join(", ") << ')'
        end
        io << '('
        if p = @param
          p.to_s(io)
          io << ", "
        end
        @expr.to_s(io)
        io << ')'
      end
    end

    class BinaryExpr < Expr
      getter op : String
      getter lhs : Expr
      getter rhs : Expr
      getter matching : VectorMatching

      def initialize(
        @op : String,
        @lhs : Expr,
        @rhs : Expr,
        @matching : VectorMatching = VectorMatching.new,
      )
      end

      def to_s(io : IO) : Nil
        io << '('
        @lhs.to_s(io)
        io << ' ' << @op << ' '
        @rhs.to_s(io)
        io << ')'
      end
    end

    struct InstantSample
      getter labels : Hash(String, String)
      getter timestamp_sec : Float64
      getter value : Float64

      def initialize(@labels : Hash(String, String), @timestamp_sec : Float64, @value : Float64)
      end
    end

    struct RangeSeries
      getter labels : Hash(String, String)
      getter values : Array({Float64, Float64})

      def initialize(@labels : Hash(String, String), @values : Array({Float64, Float64}))
      end
    end

    # Parses PromQL duration literals such as `5m`, `30s`, `1h30m`, `500ms`.
    def self.parse_duration_ns(raw : String, allow_zero : Bool = false) : Int64
      raise ParseError.new("Empty PromQL duration") if raw.empty?
      bytes = raw.to_slice
      len = bytes.size
      pos = 0
      total = 0_i64
      while pos < len
        num_start = pos
        num = 0_i64
        while pos < len
          b = bytes[pos]
          break unless b >= 48_u8 && b <= 57_u8
          num = num &* 10_i64 &+ (b - 48_u8).to_i64
          pos += 1
        end
        raise ParseError.new("Invalid PromQL duration: #{raw.inspect}") if pos == num_start || pos >= len

        b0 = bytes[pos]
        unit_ns = if b0 == 'm'.ord.to_u8 && pos + 1 < len && bytes[pos + 1] == 's'.ord.to_u8
                    pos += 2
                    1_000_000_i64
                  else
                    pos += 1
                    case b0
                    when 's'.ord.to_u8 then 1_000_000_000_i64
                    when 'm'.ord.to_u8 then 60_i64 * 1_000_000_000_i64
                    when 'h'.ord.to_u8 then 3_600_i64 * 1_000_000_000_i64
                    when 'd'.ord.to_u8 then 86_400_i64 * 1_000_000_000_i64
                    when 'w'.ord.to_u8 then 7_i64 * 86_400_i64 * 1_000_000_000_i64
                    when 'y'.ord.to_u8 then 365_i64 * 86_400_i64 * 1_000_000_000_i64
                    else                    raise ParseError.new("Invalid PromQL duration: #{raw.inspect}")
                    end
                  end
        total += num * unit_ns
      end
      raise ParseError.new("Empty PromQL duration") if !allow_zero && total <= 0_i64
      total
    end

    # Parses a signed PromQL duration literal (e.g., `5m`, `-1m`, `+30s`, `0s`).
    def self.parse_signed_duration_ns(raw : String) : Int64
      trimmed = raw.strip
      raise ParseError.new("Empty PromQL duration") if trimmed.empty?
      sign = 1_i64
      body = trimmed
      if body.starts_with?('-')
        sign = -1_i64
        body = body[1..]
      elsif body.starts_with?('+')
        body = body[1..]
      end
      sign * parse_duration_ns(body, allow_zero: true)
    end

    # Converts a `JSON::Any` attribute value into a canonical Prometheus label string.
    def self.json_any_to_string(v : JSON::Any) : String
      case raw = v.raw
      when String then raw
      when Bool   then raw ? "true" : "false"
      when Int64  then raw.to_s
      when Float64
        raw.to_s
      when Nil
        ""
      else
        v.to_json
      end
    end

    # Serializes a label map into a canonical key-sorted JSON object string.
    def self.canonical_labels_json(labels : Hash(String, String)) : String
      return "{}" if labels.empty?
      JSON.build do |jb|
        jb.object do
          labels.keys.sort.each do |k|
            jb.field k, labels[k]
          end
        end
      end
    end
  end
end
