defmodule UpstatePhoenix.SqlText do
  @moduledoc false

  # Reduces a statement to its shape (no literals, no bind values) for performance spans and
  # N+1 hints, or withholds it. Everything is decided in this VM and fails closed: a statement
  # this scanner cannot read with certainty is replaced by `@withheld`, and so is any text
  # that does not pass the output check afterwards.

  @withheld "[query withheld]"
  @max_scan 4096
  @dialects [:postgres, :mysql, :sqlite]

  def withheld, do: @withheld

  @doc "`:postgres`, `:mysql`, `:sqlite` or `:other` from an Ecto repo or adapter module."
  def dialect_of(repo) when is_atom(repo) and not is_nil(repo) do
    key = {__MODULE__, :dialect, repo}

    case :persistent_term.get(key, nil) do
      nil ->
        dialect = classify(adapter_name(repo))
        :persistent_term.put(key, dialect)
        dialect

      dialect ->
        dialect
    end
  rescue
    _ -> :other
  end

  def dialect_of(_), do: :other

  defp adapter_name(repo) do
    adapter =
      if function_exported?(repo, :__adapter__, 0), do: repo.__adapter__(), else: repo

    Atom.to_string(adapter)
  end

  @doc false
  def classify(name) when is_binary(name) do
    cond do
      Regex.match?(~r/postg/i, name) -> :postgres
      Regex.match?(~r/mysql|myxql|trilogy/i, name) -> :mysql
      Regex.match?(~r/sqlite|exqlite/i, name) -> :sqlite
      true -> :other
    end
  end

  @doc "The statement with every value removed, or the withheld marker. Unknown dialects get no text."
  def normalize(sql, dialect) when dialect in @dialects, do: scan(sql, dialect)
  def normalize(_sql, _dialect), do: @withheld

  @doc """
  The text for one trace step: `{name, withheld_reason, shown_more}`. `loose` is `nil`, `:project`
  or `:app`: which switch turned on the looser rule (it drops the non-ASCII input check and allows non-ASCII letters in identifiers;
  every literal is still replaced; the ambiguity, `$`, backslash, single-statement and output checks still apply).
  `shown_more` is that switch's name when the text is shown only because of it.
  """
  def step_text(sql, dialect, loose) do
    case scan_reason(sql, dialect, loose != nil) do
      {:ok, text} ->
        text = UpstatePhoenix.Scrubber.message(text)

        if safe_output?(text, loose != nil) do
          {text, nil, if(loose && strict_reason(sql, dialect) != nil, do: loose)}
        else
          {@withheld, "unsafe_output", nil}
        end

      {:withheld, reason} ->
        {@withheld, reason, nil}
    end
  end

  # One statement at most. Strings and comments are already gone from `text`, so a `;` inside
  # quotes (`'&nbsp;'`) is not counted; any other `;` but a single trailing one withholds.
  defp finish(@withheld), do: {:withheld, "unsafe_output"}

  defp finish(text) do
    if String.contains?(Regex.replace(rx(:trailing_semicolon), text, ""), ";"),
      do: {:withheld, "multiple_statements"},
      else: {:ok, text}
  end

  defp strict_reason(sql, dialect) do
    case scan_reason(sql, dialect, false) do
      {:ok, _} -> nil
      {:withheld, reason} -> reason
    end
  end

  defp scan_reason(_sql, dialect, _loose) when dialect not in @dialects,
    do: {:withheld, "unknown_database"}

  defp scan_reason(sql, dialect, loose) do
    s = sql |> to_string() |> clip() |> hex_literals(dialect)

    cond do
      loose and not String.valid?(s) ->
        {:withheld, "unclear_quoting"}

      # The looser rule drops the non-ASCII check only. A `$` that is not a placeholder still
      # withholds (it can join an identifier and a quoted value into a false delimiter), and so
      # does a backslash (it can escape a quote and leave a value outside the scan).
      loose and Regex.match?(~r/\$(?!\d)|\\/, s) ->
        {:withheld, "unclear_quoting"}

      not loose and (not ascii?(s) or Regex.match?(rx(:raw_gate), s)) ->
        {:withheld, "unclear_quoting"}

      true ->
        s = strip_edge_comments(s)

        cond do
          not Regex.match?(rx(:data_statement), s) ->
            {:withheld, "not_a_query"}

          ambiguous?(s, dialect) ->
            {:withheld, "unclear_quoting"}

          true ->
            finish(reduce(s, dialect, loose))
        end
    end
  end

  @doc "The same scan for an unknown dialect, used only to tell shapes apart locally (never sent)."
  def shape_text(sql, dialect),
    do: scan(sql, if(dialect in @dialects, do: dialect, else: :sqlite))

  @doc "Normalised, scrubbed and checked again: the text a span or hint may carry."
  def text(sql, dialect) do
    text = sql |> normalize(dialect) |> UpstatePhoenix.Scrubber.message()
    if safe_output?(text), do: text, else: @withheld
  end

  ## Scanning

  defp scan(sql, dialect) do
    case scan_reason(sql, dialect, false) do
      {:ok, text} -> text
      {:withheld, _reason} -> @withheld
    end
  end

  # A bytea hex literal ('\x41..') cannot be misread in either standard_conforming_strings mode:
  # the backslash is followed only by `x` and hex digits, so it never escapes a quote. It is
  # replaced first, on PostgreSQL only; any other backslash still withholds the statement.
  defp hex_literals(s, :postgres), do: Regex.replace(rx(:bytea_hex), s, "?")
  defp hex_literals(s, _dialect), do: s

  defp clip(s) do
    if byte_size(s) > @max_scan, do: binary_part(s, 0, @max_scan), else: s
  end

  defp ascii?(<<>>), do: true
  defp ascii?(<<c, rest::binary>>) when c < 128, do: ascii?(rest)
  defp ascii?(_), do: false

  defp literal_key(true), do: :literals_unicode
  defp literal_key(_), do: :literals

  defp reduce(s, dialect, loose) do
    s =
      Regex.replace(rx({literal_key(loose), dialect}), s, fn m ->
        cond do
          String.starts_with?(m, ["-", "#", "/*"]) ->
            " "

          String.starts_with?(m, "\x22") and dialect == :postgres and
              Regex.match?(rx(:plain_identifier), m) ->
            m

          String.starts_with?(m, ["`", "["]) and Regex.match?(rx(:plain_quoted_name), m) ->
            m

          true ->
            "?"
        end
      end)

    s =
      s
      |> then(&Regex.replace(rx(:placeholder_list), &1, "?"))
      |> then(&Regex.replace(rx(:whitespace), &1, " "))
      |> String.trim()

    if safe_output?(s, loose), do: s, else: @withheld
  end

  # A leading or trailing comment with plain text in it (the usual query-tag comment) reads
  # the same on every dialect, so it can go without ruling the statement ambiguous.
  defp strip_edge_comments(s) do
    s
    |> then(&Regex.replace(rx(:leading_comment), &1, "", global: false))
    |> then(&Regex.replace(rx(:trailing_block_comment), &1, "", global: false))
    |> then(&Regex.replace(rx(:trailing_line_comment), &1, "", global: false))
  end

  # A statement with a quote and also anything one dialect could read differently (comment
  # markers, backticks, brackets, `$tag`, control characters, a double quote that is not a plain
  # identifier) is withheld whole rather than guessed at.
  #
  # `#`, backtick and `[` open a comment or a quoted name only on MySQL and SQLite. On PostgreSQL
  # they are ordinary characters inside a string literal (`'[]'`, `'#tag'`), so there they only
  # count outside a literal, except `[` in a balanced `ARRAY[...]` (array syntax); a malformed statement could
  # otherwise be read two ways.
  defp postgres_marked_outside_literal?(s) do
    # A literal leaves a `?`, so the text on either side cannot join into one token.
    bare = Regex.replace(rx(:postgres_literal), s, "?")

    # A quote left over is an unterminated literal: brackets near it cannot be trusted.
    (String.contains?(bare, "'") and String.contains?(bare, "[")) or
      Regex.match?(rx(:postgres_outside_literal), bare) or
      String.contains?(Regex.replace(rx(:postgres_array), bare, ""), "[")
  end

  defp ambiguous?(s, dialect) do
    marked? =
      Regex.match?(rx({:ambiguity_markers, dialect}), s) or
        (dialect == :postgres and postgres_marked_outside_literal?(s))

    marked? and
      (String.contains?(s, "'") or
         String.contains?(Regex.replace(rx(:plain_double_quoted), s, ""), "\x22"))
  end

  @doc "Output gate: ASCII identifiers, `?`, operators, punctuation (brackets only for `ARRAY[..]`, with nothing but gate-passing text inside) and plain quoted names."
  def safe_output?(text) when is_binary(text) do
    ascii?(text) and Regex.match?(rx(:safe_output), text) and
      not Regex.match?(rx(:digit_outside_name), text)
  end

  def safe_output?(_), do: false

  @doc false
  # The looser rule allows non-ASCII letters in identifiers; nothing else changes.
  def safe_output?(text, true) when is_binary(text) do
    String.valid?(text) and Regex.match?(rx(:safe_output_loose), text) and
      not Regex.match?(rx(:digit_outside_name_loose), text)
  end

  def safe_output?(text, _), do: safe_output?(text)

  ## Regular expressions (compiled once, kept in :persistent_term)

  defp rx(key) do
    case :persistent_term.get({__MODULE__, key}, nil) do
      nil ->
        regex = build(key)
        :persistent_term.put({__MODULE__, key}, regex)
        regex

      regex ->
        regex
    end
  end

  # A `$` that is not `$<digits>`, a backslash, or any non-ASCII byte.
  defp build(:raw_gate), do: Regex.compile!(~S"\$(?!\d)|\\|[^\x00-\x7f]", "s")

  # A quote not preceded by a word character, quote or backslash (so not E'..', x'..' or an
  # escaped quote), then `\x`, hex digits only, and the closing quote.
  defp build(:bytea_hex), do: Regex.compile!(~S"(?<![A-Za-z0-9_$'\\])'\\x[0-9A-Fa-f]*'(?!')")

  defp build(:data_statement),
    do:
      Regex.compile!(
        ~S"\A\s*\(*\s*(?:select|insert|update|delete|with|merge)(?![A-Za-z0-9_])",
        "i"
      )

  defp build(:trailing_semicolon), do: Regex.compile!(~S";\s*\z")

  defp build({:ambiguity_markers, :postgres}),
    do: Regex.compile!(~S"--|/\*|\*/|\$[^\d\s]|[\r\f\x0b\x00-\x08\x0e-\x1f]")

  defp build({:ambiguity_markers, _}),
    do: Regex.compile!(~S"--|/\*|\*/|#|`|\[|\$[^\d\s]|[\r\f\x0b\x00-\x08\x0e-\x1f]")

  defp build(:postgres_literal), do: Regex.compile!(~S"'(?:[^']|'')*'", "s")
  defp build(:postgres_outside_literal), do: Regex.compile!(~S"#|`")

  # A PostgreSQL array, checked as a whole once literals are marked `?`: elements are `?`,
  # numbers, placeholders, null/true/false, parenthesised values or nested arrays, each with
  # optional `::type` casts, separated by commas. Anything else inside the brackets (a bare
  # word, two values with no comma) means the quotes did not line up the way the statement
  # was written (`ARRAY[1'b], '::x'`), so the array is not trusted and the statement is withheld.
  defp build(:postgres_array),
    do:
      Regex.compile!(
        ~S"ARRAY\s*(?<arr>\[\s*(?:(?<e>(?:\(\s*(?&e)\s*\)|\?|-?\d[\d.]*|\$\d+|null|true|false|(?&arr))(?:\s*::\s*[a-z_]\w*(?:\s+(?:varying|precision))?)*)(?:\s*,\s*(?&e))*)?\s*\])",
        "i"
      )

  defp build(:plain_double_quoted), do: Regex.compile!(~S'"[A-Za-z_][A-Za-z0-9_$]*"')
  defp build(:plain_identifier), do: Regex.compile!(~S'\A"[A-Za-z_][A-Za-z0-9_$]*"\z')

  defp build(:plain_quoted_name),
    do: Regex.compile!(~S"\A(?:`[A-Za-z_][A-Za-z0-9_$]*`|\[[A-Za-z_][A-Za-z0-9_$]*\])\z")

  defp build(:placeholder_list), do: Regex.compile!(~S"\?(?:\s*,\s*\?)+")
  defp build(:whitespace), do: Regex.compile!(~S"\s+")

  # The comment body is plain text or single-quoted values of plain text (sqlcommenter format,
  # such as `/*application='App',action='create'*/`). A value holding a quote, backslash, slash
  # or star does not match, so the statement is still withheld. Stripping only removes text, and
  # what remains still goes through the literal scan and the output gate. The body cannot
  # contain `/*`, so a match cannot begin inside an earlier string literal and still end the
  # statement.
  @comment_body ~S"(?:[^'\x22\\/*]*+|\s*[A-Za-z0-9_.~%-]+='[^'\x22\\/*]*'(?:\s*,\s*[A-Za-z0-9_.~%-]+='[^'\x22\\/*]*')*+\s*)"

  defp build(:leading_comment), do: Regex.compile!(~S"\A\s*/\*" <> @comment_body <> ~S"\*/\s*")

  defp build(:trailing_block_comment),
    do: Regex.compile!(~S"\s*/\*" <> @comment_body <> ~S"\*/\s*;?\s*\z")

  defp build(:trailing_line_comment), do: Regex.compile!(~S"\s*--[ \t][^\r\n'\x22\\]*\z")

  defp build(:digit_outside_name), do: Regex.compile!(~S"(?<![A-Za-z0-9_])\d")

  # Identifiers (a letter or `_`, then letters, digits, `_`), operators and punctuation, and
  # plain quoted names. Possessive, so a failing text is rejected without backtracking.
  defp build(:safe_output) do
    Regex.compile!(
      ~S"\A(?:[A-Za-z_][A-Za-z0-9_]*+|[?\s(),.;*=<>!+\-/%|&^~:@\[\]]|\x22[A-Za-z_][A-Za-z0-9_]*\x22|`[A-Za-z_][A-Za-z0-9_]*`|\[[A-Za-z_][A-Za-z0-9_]*\])*+\z"
    )
  end

  defp build(:digit_outside_name_loose), do: Regex.compile!(~S"(?<![\p{L}\p{N}_])\d", "u")

  defp build(:safe_output_loose) do
    Regex.compile!(
      ~S"\A(?:[\p{L}_][\p{L}\p{N}_]*+|[?\s(),.;*=<>!+\-/%|&^~:@\[\]]|\x22[\p{L}_][\p{L}\p{N}_]*\x22|`[\p{L}_][\p{L}\p{N}_]*`|\[[\p{L}_][\p{L}\p{N}_]*\])*+\z",
      "u"
    )
  end

  # What is removed, by dialect. Strings run to the end of the text when unterminated. Double
  # quotes are an identifier only on PostgreSQL (on MySQL and SQLite they can be a string, so
  # they go). Block comments nest on PostgreSQL only. Backticks quote on MySQL and SQLite,
  # square brackets on SQLite only. PostgreSQL `--` ends at CR or LF; MySQL `--` needs
  # whitespace after it and ends at LF. Dollar quoting never reaches here: the raw-input gate
  # withholds any `$` that is not a placeholder.
  defp build({:literals, dialect}), do: Regex.compile!(literal_source(dialect), "s")

  # The same scan with Unicode-aware word boundaries, so a digit that ends a non-ASCII identifier
  # (`café2`) is not mistaken for a number. Used only by the looser rule.
  defp build({:literals_unicode, dialect}), do: Regex.compile!(literal_source(dialect), "su")

  defp literal_source(dialect) do
    nested = ~S"(?<c>/\*(?:(?!/\*|\*/).|(?&c))*+(?:\*/|\z))"
    flat = ~S"/\*.*?(?:\*/|\z)"
    single = ~S"'(?:[^']++|'')*+(?:'|\z)"
    double = ~S'"(?:[^"]++|"")*+(?:"|\z)'
    backtick = ~S"`(?:[^`]++|``)*+(?:`|\z)"
    bracket = ~S"\[[^\]]*+(?:\]|\z)"

    common =
      ~S"\$\d+|\b(?:0[xXbBoO][0-9a-fA-F_]+|\d[\d_]*(?:\.[\d_]*)?(?:[eE][+-]?\d[\d_]*)?)\b|(?<!\w)\.\d[\d_]*(?:[eE][+-]?\d[\d_]*)?\b"

    source =
      case dialect do
        :postgres ->
          Enum.join([~S"--[^\r\n]*", nested, single, double, common], "|")

        :mysql ->
          Enum.join(
            [
              ~S"--(?=[\s\x00-\x1f]|\z)[^\n]*",
              ~S"#[^\n]*",
              flat,
              backtick,
              single,
              double,
              common
            ],
            "|"
          )

        :sqlite ->
          Enum.join([~S"--[^\n]*", flat, backtick, bracket, single, double, common], "|")
      end

    source
  end
end
