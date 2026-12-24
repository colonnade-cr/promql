require "json"
require "promql"
require "querious-engine"

module Querious
  # Pure-Crystal PromQL parser, AST (re-exported from `Qard/promql.cr`),
  # relational `LogicalPlanner` / `ExecutionPlan`, vectorized $O(S + T)$
  # sliding-window evaluator (`Evaluator` / `Engine`), and Prometheus/Grafana
  # HTTP API handler (`HttpApiHandler`).
  #
  # ```
  # require "querious-promql"
  #
  # ast = Querious::PromQL.parse(%{sum by (service_name) (rate(http_requests_total[5m]))})
  # planner = Querious::PromQL::LogicalPlanner.new(session)
  # plan = planner.plan(%{http_requests_total{env="prod"}}, Time.utc.to_unix_f)
  # batches = session.collect(plan)
  # batches.each(&.release)
  # ```
  module PromQL
    DEFAULT_SUBQUERY_STEP_NS = 60_i64 * 1_000_000_000_i64

    alias ParseError = ::PromQL::ParseError
    alias MatchOp = ::PromQL::MatchOp
    alias Matcher = ::PromQL::Matcher
    alias AtModifierKind = ::PromQL::AtModifierKind
    alias AtModifier = ::PromQL::AtModifier
    alias VectorMatchCardinality = ::PromQL::VectorMatchCardinality
    alias VectorMatching = ::PromQL::VectorMatching
    alias Expr = ::PromQL::Expr
    alias NumberLit = ::PromQL::NumberLit
    alias StringLit = ::PromQL::StringLit
    alias UnaryExpr = ::PromQL::UnaryExpr
    alias VectorSelector = ::PromQL::VectorSelector
    alias MatrixSelector = ::PromQL::MatrixSelector
    alias SubqueryExpr = ::PromQL::SubqueryExpr
    alias CallExpr = ::PromQL::CallExpr
    alias AggregateExpr = ::PromQL::AggregateExpr
    alias BinaryExpr = ::PromQL::BinaryExpr
    alias Parser = ::PromQL::Parser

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
      getter timestamp_unit : Arrow::TimeUnit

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
        @timestamp_unit : Arrow::TimeUnit = Arrow::TimeUnit::Nanosecond,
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
          timestamp_unit: Arrow::TimeUnit::Nanosecond,
        )
      end

      # Converts a timestamp in nanoseconds to this table's stored numeric unit.
      def ns_to_table_ts(ns : Int64) : Int64
        case @timestamp_unit
        when Arrow::TimeUnit::Second      then ns // 1_000_000_000_i64
        when Arrow::TimeUnit::Millisecond then ns // 1_000_000_i64
        when Arrow::TimeUnit::Microsecond then ns // 1_000_i64
        else                                   ns
        end
      end

      # Converts a timestamp in nanoseconds to this table's upper bound (ceiling).
      def ns_to_table_ts_ceil(ns : Int64) : Int64
        case @timestamp_unit
        when Arrow::TimeUnit::Second
          (ns + 999_999_999_i64) // 1_000_000_000_i64
        when Arrow::TimeUnit::Millisecond
          (ns + 999_999_i64) // 1_000_000_i64
        when Arrow::TimeUnit::Microsecond
          (ns + 999_i64) // 1_000_i64
        else
          ns
        end
      end

      # Converts a stored table timestamp value into epoch nanoseconds.
      def table_ts_to_ns(raw_ts : Int64) : Int64
        case @timestamp_unit
        when Arrow::TimeUnit::Second      then raw_ts &* 1_000_000_000_i64
        when Arrow::TimeUnit::Millisecond then raw_ts &* 1_000_000_i64
        when Arrow::TimeUnit::Microsecond then raw_ts &* 1_000_i64
        else                                   raw_ts
        end
      end

      # Resolves column aliases and timestamp unit against an actual registered
      # `Arrow::Schema` when available.
      def resolve_against(schema : Arrow::Schema?) : MetricTableSchema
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

    # Single evaluated PromQL instant vector sample (`labels`, `timestamp_sec`, `value`).
    struct InstantSample
      getter labels : Hash(String, String)
      getter timestamp_sec : Float64
      getter value : Float64

      def initialize(@labels : Hash(String, String), @timestamp_sec : Float64, @value : Float64)
      end
    end

    # Evaluated PromQL range matrix series (`labels` paired with `{timestamp_sec, value}` steps).
    struct RangeSeries
      getter labels : Hash(String, String)
      getter values : Array({Float64, Float64})

      def initialize(@labels : Hash(String, String), @values : Array({Float64, Float64}))
      end
    end

    # Parses a PromQL query string into an `Expr` AST.
    def self.parse(input : String) : Expr
      ::PromQL.parse(input)
    end

    # Parses PromQL duration literals such as `5m`, `30s`, `1h30m`, `500ms`.
    def self.parse_duration_ns(raw : String, allow_zero : Bool = false) : Int64
      ::PromQL.parse_duration_ns(raw, allow_zero: allow_zero)
    end

    # Parses a signed PromQL duration literal (e.g., `5m`, `-1m`, `+30s`, `0s`).
    def self.parse_signed_duration_ns(raw : String) : Int64
      ::PromQL.parse_signed_duration_ns(raw)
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
