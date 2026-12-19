require "./ast"

module Querious
  module PromQL
    # Recursive-descent PromQL parser supporting selectors, regex matchers,
    # range vectors, subqueries, `offset`/`@` modifiers, range & instant functions,
    # aggregations (`by`/`without`, `topk`/`bottomk`/`quantile`),
    # `histogram_quantile`, binary operators with `bool`/`on`/`ignoring`/`group_left`/`group_right`,
    # and set operators (`and`/`or`/`unless`) with standard PromQL precedence.
    class Parser
      AGG_OPS                  = {"sum", "avg", "min", "max", "count", "stddev", "stdvar", "group", "topk", "bottomk", "quantile"}
      PARAM_AGG_OPS            = {"topk", "bottomk", "quantile"}
      DEFAULT_SUBQUERY_STEP_NS = 60_i64 * 1_000_000_000_i64

      @src : String
      @pos = 0

      def initialize(@src : String)
      end

      def self.parse(query : String) : Expr
        p = new(query)
        expr = p.parse_expr
        p.skip_ws
        unless p.eof?
          raise ParseError.new("Unexpected trailing token in PromQL near #{query[p.pos..].inspect}")
        end
        expr
      end

      protected getter pos : Int32

      protected def eof? : Bool
        @pos >= @src.size
      end

      protected def skip_ws : Nil
        while @pos < @src.size && @src[@pos].ascii_whitespace?
          @pos += 1
        end
      end

      def parse_expr : Expr
        parse_or
      end

      private def parse_or : Expr
        lhs = parse_and_unless
        loop do
          skip_ws
          if try_match_keyword("or")
            matching = parse_vector_matching(allow_bool: false)
            rhs = parse_and_unless
            lhs = BinaryExpr.new("or", lhs, rhs, matching)
          else
            break
          end
        end
        lhs
      end

      private def parse_and_unless : Expr
        lhs = parse_comparison
        loop do
          skip_ws
          op = if try_match_keyword("and")
                 "and"
               elsif try_match_keyword("unless")
                 "unless"
               else
                 nil
               end
          break unless op
          matching = parse_vector_matching(allow_bool: false)
          rhs = parse_comparison
          lhs = BinaryExpr.new(op, lhs, rhs, matching)
        end
        lhs
      end

      private def parse_comparison : Expr
        lhs = parse_additive
        loop do
          skip_ws
          op = match_any_op(["==", "!=", "<=", ">=", "<", ">"])
          break unless op
          matching = parse_vector_matching(allow_bool: true)
          rhs = parse_additive
          lhs = BinaryExpr.new(op, lhs, rhs, matching)
        end
        lhs
      end

      private def parse_additive : Expr
        lhs = parse_multiplicative
        loop do
          skip_ws
          op = match_any_op(["+", "-"])
          break unless op
          matching = parse_vector_matching(allow_bool: false)
          rhs = parse_multiplicative
          lhs = BinaryExpr.new(op, lhs, rhs, matching)
        end
        lhs
      end

      private def parse_multiplicative : Expr
        lhs = parse_unary
        loop do
          skip_ws
          op = match_any_op(["*", "/", "%"])
          break unless op
          matching = parse_vector_matching(allow_bool: false)
          rhs = parse_unary
          lhs = BinaryExpr.new(op, lhs, rhs, matching)
        end
        lhs
      end

      private def parse_unary : Expr
        skip_ws
        if peek == '-'
          @pos += 1
          operand = parse_unary
          if operand.is_a?(NumberLit)
            return NumberLit.new(-operand.value)
          end
          return UnaryExpr.new("-", operand)
        elsif peek == '+'
          @pos += 1
          return parse_unary
        end
        parse_power
      end

      private def parse_power : Expr
        lhs = parse_postfix(parse_primary)
        skip_ws
        if peek == '^'
          @pos += 1
          matching = parse_vector_matching(allow_bool: false)
          rhs = parse_unary
          return BinaryExpr.new("^", lhs, rhs, matching)
        end
        lhs
      end

      private def parse_primary : Expr
        skip_ws
        raise ParseError.new("Unexpected end of PromQL expression") if eof?

        ch = @src[@pos]
        if ch == '('
          @pos += 1
          inner = parse_expr
          skip_ws
          expect_char(')')
          return inner
        end

        if ch.ascii_number? || (ch == '.' && @pos + 1 < @src.size && @src[@pos + 1].ascii_number?)
          return parse_number
        end

        if ch == '"' || ch == '\'' || ch == '`'
          return StringLit.new(read_quoted_string)
        end

        if ch == '{'
          matchers = parse_matchers
          return VectorSelector.new("", matchers)
        end

        ident = read_ident
        raise ParseError.new("Expected identifier or literal at position #{@pos}") if ident.empty?

        low = ident.downcase
        skip_ws

        # Aggregation operator: `sum by (a, b) (expr)`, `sum(expr) by (a, b)`,
        # `topk(2, expr)`, `topk by (s) (2, expr)`, `topk(2, expr) by (s)`
        if AGG_OPS.includes?(low)
          saved = @pos
          grouping, without, has_prefix_clause = try_parse_grouping_clause
          skip_ws
          if peek == '('
            @pos += 1
            param : Expr? = nil
            if PARAM_AGG_OPS.includes?(low)
              param = parse_expr
              skip_ws
              expect_char(',')
            end
            arg = parse_expr
            skip_ws
            expect_char(')')
            unless has_prefix_clause
              grouping, without, _ = try_parse_grouping_clause
            end
            return AggregateExpr.new(low, arg, grouping, without, param)
          else
            @pos = saved
          end
        end

        # Function call: `rate(m[5m])`, `histogram_quantile(0.95, ...)`, `absent(m)`
        if peek == '('
          @pos += 1
          args = [] of Expr
          skip_ws
          unless peek == ')'
            loop do
              args << parse_expr
              skip_ws
              break unless peek == ','
              @pos += 1
            end
          end
          expect_char(')')
          return CallExpr.new(low, args)
        end

        # Special floating-point literals `Inf` and `NaN`
        if (low == "inf" || low == "nan") && peek != '{' && peek != '['
          return NumberLit.new(low == "inf" ? Float64::INFINITY : Float64::NAN)
        end

        # Vector selector (matrix/subquery/offset/@ handled by `parse_postfix`)
        matchers = peek == '{' ? parse_matchers : [] of Matcher
        VectorSelector.new(ident, matchers)
      end

      private def parse_postfix(expr : Expr) : Expr
        loop do
          skip_ws
          if peek == '['
            @pos += 1
            start = @pos
            while @pos < @src.size && @src[@pos] != ']'
              @pos += 1
            end
            expect_char(']')
            inside = @src[start...(@pos - 1)].strip
            if colon_idx = inside.index(':')
              range_str = inside[0...colon_idx].strip
              step_str = inside[(colon_idx + 1)..].strip
              range_ns = PromQL.parse_duration_ns(range_str)
              step_ns = step_str.empty? ? DEFAULT_SUBQUERY_STEP_NS : PromQL.parse_duration_ns(step_str)
              offset_ns, at_mod = parse_optional_time_modifiers
              expr = SubqueryExpr.new(expr, range_ns, step_ns, offset_ns, at_mod)
            else
              unless expr.is_a?(VectorSelector)
                raise ParseError.new("Range selector [#{inside}] requires a vector selector (use [range:step] for subqueries)")
              end
              unless expr.offset_ns == 0_i64 && expr.at_modifier.none?
                raise ParseError.new("Cannot apply range selector after offset/@ modifier")
              end
              range_ns = PromQL.parse_duration_ns(inside)
              offset_ns, at_mod = parse_optional_time_modifiers
              expr = MatrixSelector.new(expr, range_ns, offset_ns, at_mod)
            end
          elsif expr.is_a?(VectorSelector) && expr.offset_ns == 0_i64 && expr.at_modifier.none? && has_time_modifier_ahead?
            offset_ns, at_mod = parse_optional_time_modifiers
            expr = VectorSelector.new(expr.metric_name, expr.matchers, offset_ns, at_mod)
          else
            break
          end
        end
        expr
      end

      private def has_time_modifier_ahead? : Bool
        skip_ws
        return true if peek == '@'
        peek_keyword?("offset")
      end

      private def parse_optional_time_modifiers : {Int64, AtModifier}
        offset_ns = 0_i64
        at_mod = AtModifier.new
        seen_offset = false
        seen_at = false

        2.times do
          skip_ws
          if !seen_offset && try_match_keyword("offset")
            skip_ws
            dur_start = @pos
            if peek == '-' || peek == '+'
              @pos += 1
            end
            while @pos < @src.size && @src[@pos].ascii_alphanumeric?
              @pos += 1
            end
            dur_raw = @src[dur_start...@pos]
            offset_ns = PromQL.parse_signed_duration_ns(dur_raw)
            seen_offset = true
          elsif !seen_at && peek == '@'
            @pos += 1
            skip_ws
            if try_match_keyword("start")
              skip_ws
              expect_char('(')
              skip_ws
              expect_char(')')
              at_mod = AtModifier.new(AtModifierKind::Start)
            elsif try_match_keyword("end")
              skip_ws
              expect_char('(')
              skip_ws
              expect_char(')')
              at_mod = AtModifier.new(AtModifierKind::End)
            else
              sign = 1.0
              if peek == '-'
                sign = -1.0
                @pos += 1
              elsif peek == '+'
                @pos += 1
              end
              skip_ws
              ts_sec = sign * parse_number.value
              at_mod = AtModifier.new(AtModifierKind::Timestamp, (ts_sec * 1_000_000_000.0).to_i64)
            end
            seen_at = true
          else
            break
          end
        end

        {offset_ns, at_mod}
      end

      private def parse_vector_matching(allow_bool : Bool) : VectorMatching
        return_bool = false
        if allow_bool
          skip_ws
          if try_match_keyword("bool")
            return_bool = true
          end
        end

        is_on = false
        matching_labels = [] of String
        skip_ws
        if try_match_keyword("on")
          is_on = true
          matching_labels = parse_label_list
        elsif try_match_keyword("ignoring")
          is_on = false
          matching_labels = parse_label_list
        end

        cardinality = VectorMatchCardinality::OneToOne
        include_labels = [] of String
        skip_ws
        if try_match_keyword("group_left")
          cardinality = VectorMatchCardinality::ManyToOne
          include_labels = try_parse_optional_group_label_list
        elsif try_match_keyword("group_right")
          cardinality = VectorMatchCardinality::OneToMany
          include_labels = try_parse_optional_group_label_list
        end

        VectorMatching.new(
          on: is_on,
          matching_labels: matching_labels,
          cardinality: cardinality,
          include_labels: include_labels,
          return_bool: return_bool,
        )
      end

      private def parse_label_list : Array(String)
        skip_ws
        expect_char('(')
        cols = [] of String
        skip_ws
        unless peek == ')'
          loop do
            skip_ws
            c = read_ident
            raise ParseError.new("Expected label name in label list at position #{@pos}") if c.empty?
            cols << c
            skip_ws
            break unless peek == ','
            @pos += 1
            skip_ws
            break if peek == ')'
          end
        end
        expect_char(')')
        cols
      end

      private def try_parse_optional_group_label_list : Array(String)
        skip_ws
        return [] of String unless peek == '('
        saved = @pos
        begin
          cols = parse_label_list
          skip_ws
          # If nothing valid follows for the RHS expression, this `(...)` was
          # actually the parenthesized RHS expression itself (e.g. `a * on(x) group_left (b)`).
          if eof? || peek == ')' || peek == ',' || peek == ']'
            @pos = saved
            return [] of String
          end
          cols
        rescue ParseError
          @pos = saved
          [] of String
        end
      end

      private def try_parse_grouping_clause : {Array(String), Bool, Bool}
        skip_ws
        saved = @pos
        word = read_ident.downcase
        if word == "by" || word == "without"
          skip_ws
          expect_char('(')
          cols = [] of String
          skip_ws
          unless peek == ')'
            loop do
              skip_ws
              c = read_ident
              cols << c unless c.empty?
              skip_ws
              break unless peek == ','
              @pos += 1
              skip_ws
              break if peek == ')'
            end
          end
          expect_char(')')
          return {cols, word == "without", true}
        end
        @pos = saved
        {[] of String, false, false}
      end

      private def parse_matchers : Array(Matcher)
        expect_char('{')
        matchers = [] of Matcher
        skip_ws
        unless peek == '}'
          loop do
            skip_ws
            break if peek == '}'
            name = read_ident
            raise ParseError.new("Expected label name in matcher") if name.empty?
            skip_ws
            op_str = match_any_op(["=~", "!~", "!=", "="]) || raise ParseError.new("Expected matcher operator after #{name}")
            op = case op_str
                 when "="  then MatchOp::Eq
                 when "!=" then MatchOp::Neq
                 when "=~" then MatchOp::Regex
                 when "!~" then MatchOp::NotRegex
                 else           raise ParseError.new("Unsupported matcher op #{op_str}")
                 end
            skip_ws
            val = read_quoted_string
            matchers << Matcher.new(name, op, val)
            skip_ws
            break unless peek == ','
            @pos += 1
          end
        end
        expect_char('}')
        matchers
      end

      private def parse_number : NumberLit
        start = @pos
        while @pos < @src.size && (@src[@pos].ascii_number? || @src[@pos] == '.')
          @pos += 1
        end
        if @pos < @src.size && (@src[@pos] == 'e' || @src[@pos] == 'E')
          @pos += 1
          @pos += 1 if @pos < @src.size && (@src[@pos] == '+' || @src[@pos] == '-')
          while @pos < @src.size && @src[@pos].ascii_number?
            @pos += 1
          end
        end
        raw = @src[start...@pos]
        val = raw.to_f64? || raise ParseError.new("Invalid number literal: #{raw.inspect}")
        NumberLit.new(val)
      end

      private def ident_char?(c : Char) : Bool
        c.ascii_alphanumeric? || c == '_' || c == ':' || c == '.'
      end

      private def peek_keyword?(kw : String) : Bool
        return false if @pos + kw.size > @src.size
        slice = @src[@pos, kw.size]
        return false unless slice.compare(kw, case_insensitive: true) == 0
        after = @pos + kw.size
        return true if after >= @src.size
        !ident_char?(@src[after])
      end

      private def try_match_keyword(kw : String) : Bool
        if peek_keyword?(kw)
          @pos += kw.size
          true
        else
          false
        end
      end

      private def read_ident : String
        start = @pos
        while @pos < @src.size && ident_char?(@src[@pos])
          @pos += 1
        end
        @src[start...@pos]
      end

      private def read_quoted_string : String
        q = peek
        unless q == '"' || q == '\'' || q == '`'
          raise ParseError.new("Expected quoted string in PromQL at pos #{@pos}")
        end
        @pos += 1
        closed = false
        res = String.build do |io|
          while @pos < @src.size
            c = @src[@pos]
            @pos += 1
            if c == q
              closed = true
              break
            end
            if c == '\\' && q != '`' && @pos < @src.size
              esc = @src[@pos]
              @pos += 1
              case esc
              when 'n'  then io << '\n'
              when 't'  then io << '\t'
              when 'r'  then io << '\r'
              when '\\' then io << '\\'
              when '"'  then io << '"'
              when '\'' then io << '\''
              else           io << esc
              end
            else
              io << c
            end
          end
        end
        raise ParseError.new("Unterminated string literal in PromQL") unless closed
        res
      end

      private def match_any_op(ops : Array(String)) : String?
        ops.each do |op|
          if @src[@pos, op.size]? == op
            @pos += op.size
            return op
          end
        end
        nil
      end

      private def peek : Char?
        @pos < @src.size ? @src[@pos] : nil
      end

      private def expect_char(ch : Char) : Nil
        if peek != ch
          raise ParseError.new("Expected #{ch.inspect} at position #{@pos} in PromQL")
        end
        @pos += 1
      end
    end
  end
end
