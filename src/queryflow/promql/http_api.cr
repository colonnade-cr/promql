require "http/server"
require "json"
require "uri"
require "./ast"
require "./engine"

module QueryFlow
  module PromQL
    # Reusable Prometheus/Grafana HTTP API handler mounting:
    # - `GET|POST /api/v1/query`
    # - `GET|POST /api/v1/query_range`
    # - `GET|POST /api/v1/labels`
    # - `GET /api/v1/label/:name/values`
    # - `GET|POST /api/v1/series`
    # - `GET /api/v1/metadata`
    #
    # ```
    # engine = QueryFlow::PromQL::Engine.new(session)
    # prom_api = QueryFlow::PromQL::HttpApiHandler.new(engine)
    # server = HTTP::Server.new do |ctx|
    #   unless prom_api.handle?(ctx.request, ctx.response)
    #     ctx.response.respond_with_status(:not_found)
    #   end
    # end
    # ```
    class HttpApiHandler
      # Default maximum HTTP POST request body size in bytes (4 MiB).
      DEFAULT_MAX_BODY_BYTES = 4_i64 * 1024_i64 * 1024_i64

      # PromQL execution engine backing all HTTP API endpoints.
      getter engine : Engine
      # Maximum allowed request body size in bytes for `POST` form parameters.
      getter max_body_bytes : Int64

      # Creates an `HttpApiHandler` delegating requests to `engine` with an optional
      # `max_body_bytes` cap for `POST` bodies.
      #
      # ```
      # engine = QueryFlow::PromQL::Engine.new(session)
      # handler = QueryFlow::PromQL::HttpApiHandler.new(engine, max_body_bytes: 1_048_576_i64)
      # ```
      def initialize(
        @engine : Engine,
        @max_body_bytes : Int64 = DEFAULT_MAX_BODY_BYTES,
      )
      end

      # Attempts to handle `req`. Returns `true` if the path matched a
      # Prometheus API endpoint, or `false` otherwise.
      #
      # ```
      # if handler.handle?(ctx.request, ctx.response, tenant_id: "acme")
      #   return
      # end
      # ```
      def handle?(
        req : HTTP::Request,
        res : HTTP::Server::Response,
        tenant_id : String? = nil,
        cancellation : CancellationToken = CancellationToken.new,
      ) : Bool
        path = req.path
        case path
        when "/api/v1/query"
          handle_query(req, res, tenant_id, cancellation)
          true
        when "/api/v1/query_range"
          handle_query_range(req, res, tenant_id, cancellation)
          true
        when "/api/v1/labels"
          write_success(res) { |json| json.array { @engine.label_names(tenant_id, cancellation).each { |n| json.string(n) } } }
          true
        when "/api/v1/series"
          params = extract_params(req)
          matches = params.fetch_all("match[]")
          series_list = @engine.series(matches, tenant_id, cancellation)
          write_success(res) do |json|
            json.array do
              series_list.each do |lbls|
                json.object { lbls.each { |k, v| json.field k, v } }
              end
            end
          end
          true
        when "/api/v1/metadata"
          handle_metadata(req, res, tenant_id, cancellation)
          true
        else
          if m = /\A\/api\/v1\/label\/([^\/]+)\/values\z/.match(path)
            label_name = URI.decode(m[1])
            vals = @engine.label_values(label_name, tenant_id, cancellation)
            write_success(res) { |json| json.array { vals.each { |v| json.string(v) } } }
            true
          else
            false
          end
        end
      rescue ex : PayloadTooLargeError
        write_error(res, HTTP::Status::PAYLOAD_TOO_LARGE, "bad_data", ex.message || "request body too large")
        true
      rescue ex : ParseError | ArgumentError
        write_error(res, HTTP::Status::BAD_REQUEST, "bad_data", ex.message || ex.class.name)
        true
      rescue ex : QueryTimeoutError
        write_error(res, HTTP::Status::UNPROCESSABLE_ENTITY, "timeout", ex.message || "query timed out")
        true
      rescue ex : QueryFlow::Error
        write_error(res, HTTP::Status::UNPROCESSABLE_ENTITY, "execution", ex.message || ex.class.name)
        true
      end

      # Handles `GET /api/v1/metadata`, returning Prometheus metric family metadata JSON.
      private def handle_metadata(
        req : HTTP::Request,
        res : HTTP::Server::Response,
        tenant_id : String?,
        cancel : CancellationToken,
      ) : Nil
        params = extract_params(req)
        metric = params["metric"]?.try(&.strip)
        limit : Int32? = nil
        if raw_limit = params["limit"]?.try(&.strip)
          unless raw_limit.empty?
            limit = raw_limit.to_i32? || raise ArgumentError.new("Invalid limit: #{raw_limit.inspect}")
          end
        end
        limit_per_metric : Int32? = nil
        if raw_lpm = params["limit_per_metric"]?.try(&.strip)
          unless raw_lpm.empty?
            limit_per_metric = raw_lpm.to_i32? || raise ArgumentError.new("Invalid limit_per_metric: #{raw_lpm.inspect}")
            raise ArgumentError.new("limit_per_metric must be >= 0") if limit_per_metric < 0
          end
        end

        meta_map = @engine.metadata(metric: metric, limit: limit, tenant_id: tenant_id, cancellation: cancel)
        write_success(res) do |json|
          json.object do
            meta_map.each do |name, entries|
              capped = limit_per_metric ? entries.first(limit_per_metric) : entries
              json.field name do
                json.array do
                  capped.each do |entry|
                    json.object do
                      json.field "type", entry.metric_type
                      json.field "help", entry.help
                      json.field "unit", entry.unit
                    end
                  end
                end
              end
            end
          end
        end
      end

      # Handles `GET|POST /api/v1/query`, evaluating an instant PromQL query and writing a vector JSON response.
      private def handle_query(
        req : HTTP::Request,
        res : HTTP::Server::Response,
        tenant_id : String?,
        cancel : CancellationToken,
      ) : Nil
        params = extract_params(req)
        query = params["query"]?.try(&.strip)
        if query.nil? || query.empty?
          write_error(res, HTTP::Status::BAD_REQUEST, "bad_data", "missing required parameter 'query'")
          return
        end
        eval_time = parse_prom_time(params["time"]?) || Time.utc.to_unix_f
        samples = @engine.query_instant(query, eval_time, cancel, tenant_id: tenant_id)

        write_success(res) do |json|
          json.object do
            json.field "resultType", "vector"
            json.field "result" do
              json.array do
                samples.each do |s|
                  json.object do
                    json.field "metric" do
                      json.object { s.labels.each { |k, v| json.field k, v } }
                    end
                    json.field "value" do
                      json.array do
                        json.number(s.timestamp_sec)
                        json.string(format_prom_value(s.value))
                      end
                    end
                  end
                end
              end
            end
          end
        end
      end

      # Handles `GET|POST /api/v1/query_range`, evaluating a range PromQL query and writing a matrix JSON response.
      private def handle_query_range(
        req : HTTP::Request,
        res : HTTP::Server::Response,
        tenant_id : String?,
        cancel : CancellationToken,
      ) : Nil
        params = extract_params(req)
        query = params["query"]?.try(&.strip)
        if query.nil? || query.empty?
          write_error(res, HTTP::Status::BAD_REQUEST, "bad_data", "missing required parameter 'query'")
          return
        end
        start_t = parse_prom_time(params["start"]?) || raise ArgumentError.new("missing required parameter 'start'")
        end_t = parse_prom_time(params["end"]?) || raise ArgumentError.new("missing required parameter 'end'")
        step_t = parse_prom_step(params["step"]?) || raise ArgumentError.new("missing required parameter 'step'")

        series_list = @engine.query_range(query, start_t, end_t, step_t, cancel, tenant_id: tenant_id)
        write_success(res) do |json|
          json.object do
            json.field "resultType", "matrix"
            json.field "result" do
              json.array do
                series_list.each do |rs|
                  json.object do
                    json.field "metric" do
                      json.object { rs.labels.each { |k, v| json.field k, v } }
                    end
                    json.field "values" do
                      json.array do
                        rs.values.each do |(ts, val)|
                          json.array do
                            json.number(ts)
                            json.string(format_prom_value(val))
                          end
                        end
                      end
                    end
                  end
                end
              end
            end
          end
        end
      end

      # Reads at most `max_bytes` from `io`, raising `PayloadTooLargeError` if the limit is exceeded.
      private def read_bounded(io : IO, max_bytes : Int64) : Bytes
        out = IO::Memory.new
        buf = uninitialized UInt8[16_384]
        total = 0_i64
        loop do
          n = io.read(buf.to_slice)
          break if n == 0
          total += n.to_i64
          if max_bytes > 0 && total > max_bytes
            raise PayloadTooLargeError.new("Request body exceeds maximum size of #{max_bytes} bytes", max_bytes)
          end
          out.write(buf.to_slice[0, n])
        end
        out.to_slice
      end

      # Merges URL query parameters with `application/x-www-form-urlencoded` `POST` body parameters.
      private def extract_params(req : HTTP::Request) : URI::Params
        params = req.query_params.dup
        if req.method == "POST"
          ct = (req.headers["Content-Type"]? || "").downcase
          if ct.includes?("application/x-www-form-urlencoded")
            if body_io = req.body
              body_bytes = read_bounded(body_io, @max_body_bytes)
              URI::Params.parse(String.new(body_bytes)).each { |k, v| params.add(k, v) }
            end
          end
        end
        params
      end

      # Parses a Prometheus timestamp parameter (Unix float seconds or RFC 3339 string) into Unix seconds.
      private def parse_prom_time(raw : String?) : Float64?
        return nil unless raw
        trimmed = raw.strip
        return nil if trimmed.empty?
        return trimmed.to_f64 if trimmed.to_f64?
        Time.parse_rfc3339(trimmed).to_unix_f
      rescue Time::Format::Error
        raise ArgumentError.new("Invalid timestamp: #{raw.inspect}")
      end

      # Parses a Prometheus step parameter (float seconds or PromQL duration literal) into seconds.
      private def parse_prom_step(raw : String?) : Float64?
        return nil unless raw
        trimmed = raw.strip
        return nil if trimmed.empty?
        return trimmed.to_f64 if trimmed.to_f64?
        PromQL.parse_duration_ns(trimmed).to_f64 / 1_000_000_000.0
      end

      # Formats a `Float64` sample value according to Prometheus JSON wire conventions (`"NaN"`, `"+Inf"`, `"-Inf"`, or decimal string).
      private def format_prom_value(v : Float64) : String
        return "NaN" if v.nan?
        return v > 0 ? "+Inf" : "-Inf" if v.infinite?
        return "0" if v == 0.0
        if v == v.trunc && v.abs <= 9_007_199_254_740_992.0
          v.to_i64.to_s
        else
          v.to_s
        end
      end

      # Writes a `200 OK` Prometheus JSON envelope with `"status": "success"` and yielded `"data"`.
      private def write_success(res : HTTP::Server::Response, & : JSON::Builder ->) : Nil
        res.status = HTTP::Status::OK
        res.content_type = "application/json"
        JSON.build(res) do |json|
          json.object do
            json.field "status", "success"
            json.field "data" do
              yield json
            end
          end
        end
      end

      # Writes an error Prometheus JSON envelope with `status`, `error_type`, and `msg`.
      private def write_error(res : HTTP::Server::Response, status : HTTP::Status, error_type : String, msg : String) : Nil
        res.status = status
        res.content_type = "application/json"
        JSON.build(res) do |json|
          json.object do
            json.field "status", "error"
            json.field "errorType", error_type
            json.field "error", msg
          end
        end
      end
    end
  end
end
