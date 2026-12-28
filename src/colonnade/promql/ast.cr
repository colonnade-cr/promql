require "json"
require "promql"
require "colonnade-engine"

module Colonnade
  # Pure-Crystal PromQL parser, AST (re-exported from `Qard/promql.cr`),
  # relational `LogicalPlanner` / `ExecutionPlan`, vectorized $O(S + T)$
  # sliding-window evaluator (`Evaluator` / `Engine`), and Prometheus/Grafana
  # HTTP API handler (`HttpApiHandler`).
  #
  # ```
  # require "colonnade-promql"
  #
  # ast = Colonnade::PromQL.parse(%{sum by (service_name) (rate(http_requests_total[5m]))})
  # planner = Colonnade::PromQL::LogicalPlanner.new(session)
  # plan = planner.plan(%{http_requests_total{env="prod"}}, Time.utc.to_unix_f)
  # batches = session.collect(plan)
  # batches.each(&.release)
  # ```
  module PromQL
    # Default subquery evaluation step in nanoseconds (60 seconds) when omitted in a PromQL subquery.
    DEFAULT_SUBQUERY_STEP_NS = 60_i64 * 1_000_000_000_i64

    # Alias for `::PromQL::ParseError`, raised when a PromQL expression cannot be parsed or validated.
    alias ParseError = ::PromQL::ParseError
    # Alias for `::PromQL::MatchOp`, representing label matcher operators (`=`, `!=`, `=~`, `!~`).
    alias MatchOp = ::PromQL::MatchOp
    # Alias for `::PromQL::Matcher`, representing a single label matcher predicate on a selector.
    alias Matcher = ::PromQL::Matcher
    # Alias for `::PromQL::AtModifierKind`, distinguishing `@ <timestamp>`, `@ start()`, and `@ end()`.
    alias AtModifierKind = ::PromQL::AtModifierKind
    # Alias for `::PromQL::AtModifier`, representing a PromQL `@` evaluation timestamp modifier.
    alias AtModifier = ::PromQL::AtModifier
    # Alias for `::PromQL::VectorMatchCardinality`, representing 1:1, many:1, or 1:many binary vector matching.
    alias VectorMatchCardinality = ::PromQL::VectorMatchCardinality
    # Alias for `::PromQL::VectorMatching`, holding `on`/`ignoring`, `group_left`/`group_right`, and `bool` modifiers.
    alias VectorMatching = ::PromQL::VectorMatching
    # Alias for `::PromQL::Expr`, the base AST node type for all PromQL expressions.
    alias Expr = ::PromQL::Expr
    # Alias for `::PromQL::NumberLit`, representing a floating-point scalar literal AST node.
    alias NumberLit = ::PromQL::NumberLit
    # Alias for `::PromQL::StringLit`, representing a string literal AST node.
    alias StringLit = ::PromQL::StringLit
    # Alias for `::PromQL::UnaryExpr`, representing a unary `+` or `-` AST node.
    alias UnaryExpr = ::PromQL::UnaryExpr
    # Alias for `::PromQL::VectorSelector`, representing an instant vector selector AST node.
    alias VectorSelector = ::PromQL::VectorSelector
    # Alias for `::PromQL::MatrixSelector`, representing a range vector selector (`metric[5m]`) AST node.
    alias MatrixSelector = ::PromQL::MatrixSelector
    # Alias for `::PromQL::SubqueryExpr`, representing a subquery expression (`expr[range:step]`) AST node.
    alias SubqueryExpr = ::PromQL::SubqueryExpr
    # Alias for `::PromQL::CallExpr`, representing a PromQL function call AST node.
    alias CallExpr = ::PromQL::CallExpr
    # Alias for `::PromQL::AggregateExpr`, representing an aggregation operator (`sum`, `avg`, `topk`, etc.) AST node.
    alias AggregateExpr = ::PromQL::AggregateExpr
    # Alias for `::PromQL::BinaryExpr`, representing a binary arithmetic, comparison, or set operator AST node.
    alias BinaryExpr = ::PromQL::BinaryExpr
    # Alias for `::PromQL::Parser`, the recursive-descent PromQL parser.
    alias Parser = ::PromQL::Parser

    # Raised when an HTTP request body exceeds configured safety limits.
    class PayloadTooLargeError < Colonnade::Error
      # Configured maximum allowed request body size in bytes.
      getter limit_bytes : Int64

      # Creates a `PayloadTooLargeError` with `message` and the exceeded `limit_bytes`.
      def initialize(message : String, @limit_bytes : Int64)
        super(message)
      end
    end

    # Metric family metadata returned by `/api/v1/metadata`.
    #
    # ```
    # meta = Colonnade::PromQL::MetricMeta.new(
    #   metric_type: "counter",
    #   help: "Total HTTP requests processed",
    #   unit: "requests",
    # )
    # ```
    struct MetricMeta
      # Prometheus metric type string (e.g., `"gauge"`, `"counter"`, `"histogram"`).
      getter metric_type : String
      # Human-readable metric description.
      getter help : String
      # Optional metric unit string (e.g., `"seconds"`, `"bytes"`).
      getter unit : String

      # Creates a `MetricMeta` entry with optional `metric_type`, `help`, and `unit`.
      def initialize(@metric_type : String = "gauge", @help : String = "", @unit : String = "")
      end
    end

    # Configurable metric table schema mapping PromQL concepts onto any Colonnade
    # table (OTel `otel_metrics`, generic `metrics`, or custom metric tables).
    #
    # ```
    # schema = Colonnade::PromQL::MetricTableSchema.new(
    #   table_name: "metrics",
    #   metric_name_column: "metric_name",
    #   timestamp_column: "ts",
    #   value_column: "val",
    #   attributes_column: "labels_json",
    #   label_columns: ["region", "env"],
    #   timestamp_unit: Arrow::TimeUnit::Millisecond,
    # )
    # engine = Colonnade::PromQL::Engine.new(session, table_schema: schema)
    # ```
    struct MetricTableSchema
      # Registered table name (optionally schema/catalog qualified) queried for metric samples.
      getter table_name : String
      # Column storing the Prometheus metric name (`__name__`).
      getter metric_name_column : String
      # Column storing sample timestamps in `#timestamp_unit`.
      getter timestamp_column : String
      # Numeric column storing sample values.
      getter value_column : String
      # Optional JSON string column storing dynamic key-value label attributes.
      getter attributes_column : String?
      # Optional column storing multi-tenant isolation identifiers.
      getter tenant_id_column : String?
      # Optional dedicated column promoted directly as the `service_name` label.
      getter service_name_column : String?
      # Optional column storing precomputed 64-bit series identifiers for inverted index acceleration.
      getter series_id_column : String?
      # Additional top-level UTF-8 columns exposed as Prometheus labels.
      getter label_columns : Array(String)
      # Time resolution of values stored in `#timestamp_column`.
      getter timestamp_unit : Arrow::TimeUnit

      # Creates a `MetricTableSchema` describing how a Colonnade table maps to PromQL columns.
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

      # Default schema matching Colonnade OTel's `otel_metrics` table while also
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
    # specific ingestion store (such as `Colonnade::Otel::SeriesStore`).
    #
    # Implement this module and pass it to `Engine.new(session, series_store: index)`
    # to accelerate `/api/v1/labels`, `/api/v1/series`, and selector `series_id` pruning.
    module SeriesIndex
      # Returns sorted distinct label names present in the index, optionally scoped to `tenant_id`.
      abstract def promql_label_names(tenant_id : String? = nil) : Array(String)
      # Returns sorted distinct values for `label_name`, optionally scoped to `tenant_id`.
      abstract def promql_label_values(label_name : String, tenant_id : String? = nil) : Array(String)
      # Returns label maps for all indexed series, optionally scoped to `tenant_id`.
      abstract def promql_all_series_labels(tenant_id : String? = nil) : Array(Hash(String, String))
      # Evaluates `matchers` against the inverted index and returns matching `{series_id, labels}` pairs.
      abstract def promql_match_series(matchers : Array(Matcher), tenant_id : String? = nil) : Array({UInt64, Hash(String, String)})
      # Returns the total number of indexed series, optionally scoped to `tenant_id`.
      abstract def promql_series_count(tenant_id : String? = nil) : Int64
      # Looks up the label map for `series_id`, returning `nil` if unknown or outside `tenant_id`.
      abstract def promql_labels_for(series_id : UInt64, tenant_id : String? = nil) : Hash(String, String)?
      # Returns `true` if a series with the given `(tenant_id, metric_name, service_name, attributes_json)` tuple exists.
      abstract def promql_has_series_tuple?(tenant_id : String, metric_name : String, service_name : String, attributes_json : String) : Bool
    end

    # Single evaluated PromQL instant vector sample (`labels`, `timestamp_sec`, `value`).
    #
    # ```
    # sample = Colonnade::PromQL::InstantSample.new(
    #   {"__name__" => "up", "job" => "api"},
    #   1_700_000_000.0,
    #   1.0,
    # )
    # ```
    struct InstantSample
      # Label key-value pairs identifying this sample's time series.
      getter labels : Hash(String, String)
      # Evaluation timestamp in Unix seconds.
      getter timestamp_sec : Float64
      # Evaluated floating-point sample value.
      getter value : Float64

      # Creates an `InstantSample` with `labels`, `timestamp_sec`, and `value`.
      def initialize(@labels : Hash(String, String), @timestamp_sec : Float64, @value : Float64)
      end
    end

    # Evaluated PromQL range matrix series (`labels` paired with `{timestamp_sec, value}` steps).
    #
    # ```
    # series = Colonnade::PromQL::RangeSeries.new(
    #   {"job" => "api"},
    #   [{1_700_000_000.0, 12.5}, {1_700_000_060.0, 14.0}],
    # )
    # ```
    struct RangeSeries
      # Label key-value pairs identifying this time series.
      getter labels : Hash(String, String)
      # Ordered `{timestamp_sec, value}` points evaluated across the range query steps.
      getter values : Array({Float64, Float64})

      # Creates a `RangeSeries` with `labels` and step `values`.
      def initialize(@labels : Hash(String, String), @values : Array({Float64, Float64}))
      end
    end

    # Parses a PromQL query string into an `Expr` AST.
    #
    # ```
    # expr = Colonnade::PromQL.parse(%{rate(http_requests_total{status=~"5.."}[5m])})
    # ```
    def self.parse(input : String) : Expr
      ::PromQL.parse(input)
    end

    # Parses PromQL duration literals such as `5m`, `30s`, `1h30m`, `500ms`.
    #
    # ```
    # ns = Colonnade::PromQL.parse_duration_ns("5m") # => 300_000_000_000_i64
    # ```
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
