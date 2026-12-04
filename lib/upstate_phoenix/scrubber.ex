defmodule UpstatePhoenix.Scrubber do
  @moduledoc """
  Masks secrets in exception messages before anything is queued for Upstate.

  A message is scrubbed in this order:

    1. Control characters other than newline and tab are removed.
    2. Values of `key=value`, `"key": "value"`, `key: value` and `key => value` shapes (and
       Postgres `Key (key)=(value)` details) are replaced by `[FILTERED]` when the key matches
       a filter. Filters are the host's `config :phoenix, :filter_parameters` (a list;
       the `{:keep, keys}` form is ignored here), `config :upstate_phoenix, :filter_parameters`
       and a built-in list of credential words (`password`, `secret`, `token`, `api_key`,
       `authorization`, `cookie`, `session`, `card`, ...). A filter matches when the key
       contains it, ignoring case, like Rails' `filter_parameters`.
    3. Credential-shaped text is replaced wherever it appears: `user:password@` in URLs, bearer
       and basic authorization values, JWTs, well-known API key prefixes (`sk_live_`, `ghp_`,
       `AKIA`, `xoxb-`), email addresses, card-like digit runs and long hex or base64 runs
       (20 or more characters).
    4. The result is cut to 1,024 bytes at a character boundary.

  Scrubbing never raises: if anything fails, the message becomes `[UNSCRUBBABLE]`.
  """

  @filtered "[FILTERED]"
  @max_message_bytes 1_024
  @default_keys ~w(password passwd pwd secret token api_key apikey api-key access_key private_key
                   signing_key encryption_key auth authorization bearer credential cookie session
                   csrf otp pin ssn cvv cvc card_number cardnumber credit_card iban routing_number
                   account_number)

  @doc "The replacement text for masked values."
  def filtered, do: @filtered

  @doc "The built-in filter words."
  def default_keys, do: @default_keys

  @doc "Scrubs a message and cuts it to 1,024 bytes."
  def message(text, extra_keys \\ nil)

  def message(text, extra_keys) when is_binary(text) do
    text
    |> printable()
    |> mask_authorization()
    |> mask_structured(extra_keys || filter_keys())
    |> mask_keyed(extra_keys || filter_keys())
    |> mask_patterns()
    |> cut(@max_message_bytes)
  rescue
    _ -> "[UNSCRUBBABLE]"
  end

  def message(_text, _keys), do: ""

  @doc "The filter words in effect: built-in, Phoenix's and this package's, lowercased."
  def filter_keys do
    phoenix =
      case Application.get_env(:phoenix, :filter_parameters, []) do
        list when is_list(list) -> list
        _ -> []
      end

    ours =
      case Application.get_env(:upstate_phoenix, :filter_parameters, []) do
        list when is_list(list) -> list
        _ -> []
      end

    (@default_keys ++ phoenix ++ ours)
    |> Enum.flat_map(fn
      key when is_binary(key) -> [key]
      key when is_atom(key) and not is_nil(key) -> [Atom.to_string(key)]
      _ -> []
    end)
    |> Enum.map(&String.downcase/1)
    |> Enum.reject(&(&1 == ""))
    |> Enum.uniq()
  end

  @doc "Cuts to at most `limit` bytes without splitting a character."
  def cut(text, limit) when is_binary(text) do
    if byte_size(text) <= limit do
      text
    else
      text |> binary_part(0, limit) |> trim_partial()
    end
  end

  defp trim_partial(<<>>), do: <<>>

  defp trim_partial(binary) do
    if String.valid?(binary) do
      binary
    else
      trim_partial(binary_part(binary, 0, byte_size(binary) - 1))
    end
  end

  @doc "Removes invalid UTF-8 and control characters except newline and tab."
  def printable(text) do
    text
    |> to_valid_utf8()
    |> String.replace(~r/[\x00-\x08\x0B\x0C\x0D-\x1F\x7F]/u, "")
  end

  defp to_valid_utf8(text) do
    if String.valid?(text), do: text, else: String.replace_invalid(text, "")
  end

  ## Key-value shapes

  # A filtered key whose value is an inspected map, struct, tuple or list: the whole
  # container is masked, however deeply it nests (an unbalanced one is masked to the end).
  defp mask_structured(text, []), do: text
  defp mask_structured(text, keys), do: mask_structured(text, structured_regex(keys), 0)

  defp mask_structured(text, _regex, 100), do: text

  defp mask_structured(text, regex, round) do
    case Regex.run(regex, text, return: :index) do
      [{start, length} | _] ->
        value_start = start + length
        # Under an escaped key the string quotes are escaped too, so a bracket inside a value
        # cannot be told from the container's end: mask the rest of the message.
        value_end =
          if binary_part(text, start, length) =~ ~r/\\+["']/,
            do: byte_size(text),
            else: container_end(text, value_start)

        mask_structured(
          binary_part(text, 0, value_start) <>
            @filtered <> binary_part(text, value_end, byte_size(text) - value_end),
          regex,
          round + 1
        )

      nil ->
        text
    end
  end

  defp structured_regex(keys) do
    cached(:structured, keys, fn alternation ->
      Regex.compile!(
        "(?:^|[^A-Za-z0-9_])\\\\*[\"':]?[\\w.\\-\\[\\]]*(?:" <>
          alternation <>
          ")[\\w.\\-\\[\\]]*(?:\\\\*[\"'])?\\s*(?:=>|[:=])\\s*(?=%[\\w.]*\\{|\\{|\\[(?!FILTERED\\]))",
        "iu"
      )
    end)
  end

  # Byte offset just past the container starting at `from` (skips `%Module`), counting
  # brackets outside string literals.
  defp container_end(text, from) do
    rest = binary_part(text, from, byte_size(text) - from)
    scan(rest, 0, 0, nil) + from
  end

  defp scan(<<>>, _depth, offset, _quote), do: offset

  defp scan(<<?\\, _, rest::binary>>, depth, offset, quote),
    do: scan(rest, depth, offset + 2, quote)

  defp scan(<<char, rest::binary>>, depth, offset, quote) when quote != nil do
    scan(rest, depth, offset + 1, if(char == quote, do: nil, else: quote))
  end

  defp scan(<<char, rest::binary>>, depth, offset, nil) when char in [?", ?'],
    do: scan(rest, depth, offset + 1, char)

  defp scan(<<char, rest::binary>>, depth, offset, nil) when char in [?{, ?[],
    do: scan(rest, depth + 1, offset + 1, nil)

  defp scan(<<char, rest::binary>>, depth, offset, nil) when char in [?}, ?]] do
    if depth <= 1, do: offset + 1, else: scan(rest, depth - 1, offset + 1, nil)
  end

  defp scan(<<_, rest::binary>>, depth, offset, nil), do: scan(rest, depth, offset + 1, nil)

  defp mask_keyed(text, []), do: text

  defp mask_keyed(text, keys) do
    text
    |> then(
      &Regex.replace(keyed_regex(keys), &1, fn _, lead, key, sep, _value ->
        lead <> key <> sep <> @filtered
      end)
    )
    |> then(
      &Regex.replace(pg_detail_regex(keys), &1, fn _, key ->
        "(" <> key <> ")=(" <> @filtered <> ")"
      end)
    )
  end

  # `"key": "value"`, `key=value`, `key: value`, `:key => value`, `key=>"value"`. The key may
  # be surrounded by quotes or a colon (Elixir atoms in inspected maps) and may carry an
  # index suffix. The value is a quoted string or a run up to a delimiter.
  # A value inside JSON that was itself put in a string (\"a b\") ends at the matching \";
  # inside it \\\" is an escaped quote and \\\\ an escaped backslash.
  @escaped_value ~S<\\"(?:[^\\]|\\\\(?:\\"|\\\\|.)|\\(?!"))*+(?:\\")?>

  # Escaped twice or more (\\\"a b\\\"): where the value ends cannot be told reliably when it
  # holds quotes, so the rest of the message is masked.
  @deep_escaped_value ~S<\\{2,}"(?s:.*)>

  defp keyed_regex(keys) do
    cached(:keyed, keys, fn alternation ->
      Regex.compile!(
        "(^|[^A-Za-z0-9_])(" <>
          ~S<\\*["':]?[\w.\-\[\]]*(?:> <>
          alternation <>
          ~S<)[\w.\-\[\]]*(?:\\*["'])?)> <>
          "(\\s*(?:=>|[:=])\\s*)" <>
          "(" <>
          @deep_escaped_value <>
          "|" <>
          @escaped_value <>
          ~S<|(?:~[A-Za-z])?"(?:[^"\\]|\\.)*"|(?:~[A-Za-z])?'(?:[^'\\]|\\.)*'|[^\s,&;)}\]]+)>,
        "iu"
      )
    end)
  end

  defp pg_detail_regex(keys) do
    cached(:pg, keys, fn alternation ->
      Regex.compile!("\\(([\\w, ]*(?:" <> alternation <> ")[\\w, ]*)\\)=\\([^\\n]*\\)", "iu")
    end)
  end

  defp cached(kind, keys, build) do
    cache_key = {__MODULE__, kind, :erlang.phash2(keys)}

    case :persistent_term.get(cache_key, nil) do
      nil ->
        regex = keys |> Enum.map_join("|", &Regex.escape/1) |> build.()
        :persistent_term.put(cache_key, regex)
        regex

      regex ->
        regex
    end
  end

  ## Credential-shaped patterns

  # Authorization schemes in any case. `Bearer` is always a credential; `Basic` and `Token`
  # are also ordinary words, so they are masked only when followed by something that looks
  # like a credential (a digit, `=` padding or mixed case).
  defp mask_authorization(text) do
    Regex.replace(bearer_re(), text, fn _all, scheme, space, credential ->
      if String.downcase(scheme) == "bearer" or credential_like?(credential),
        do: scheme <> space <> @filtered,
        else: scheme <> space <> credential
    end)
  end

  defp credential_like?(text) do
    String.match?(text, ~r/\d|=|[a-z].*[A-Z]|[A-Z].*[a-z]/u) and
      not String.match?(text, ~r/\A(?:[A-Z][a-z]+)+\z/u)
  end

  defp url_credentials_re, do: ~r{([A-Za-z][A-Za-z0-9+.\-]*://)[^\s/@:]*:[^\s/@]+@}u
  defp bearer_re, do: ~r/\b(Bearer|Basic|Token)(\s+)([A-Za-z0-9\-._~+\/]{6,}=*)/iu
  defp jwt_re, do: ~r/\beyJ[A-Za-z0-9_\-]{5,}\.[A-Za-z0-9_\-]{5,}(?:\.[A-Za-z0-9_\-]*)?/u

  defp prefixed_re,
    do:
      ~r/\b(?:(?:sk|pk|rk|whsec)_(?:live|test)?_?[A-Za-z0-9]{8,}|AKIA[0-9A-Z]{12,}|gh[pousr]_[A-Za-z0-9]{16,}|github_pat_[A-Za-z0-9_]{20,}|xox[abprs]-[A-Za-z0-9\-]{8,}|glpat-[A-Za-z0-9_\-]{12,}|SG\.[A-Za-z0-9_\-]{10,})/u

  defp email_re, do: ~r/[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}/u
  defp card_re, do: ~r/(?<![\d])(?:\d[ \-]?){12,18}\d(?![\d])/u
  defp long_run_re, do: ~r/[A-Za-z0-9+\/_\-]{20,}={0,2}/u

  defp mask_patterns(text) do
    text
    |> then(&Regex.replace(url_credentials_re(), &1, "\\1#{@filtered}@"))
    |> mask_authorization()
    |> then(&Regex.replace(jwt_re(), &1, @filtered))
    |> then(&Regex.replace(prefixed_re(), &1, @filtered))
    |> then(&Regex.replace(email_re(), &1, @filtered))
    |> then(&Regex.replace(card_re(), &1, @filtered))
    |> then(
      &Regex.replace(long_run_re(), &1, fn run -> if secretish?(run), do: @filtered, else: run end)
    )
  end

  # A long run is masked when it has a digit, or mixes upper and lower case without being a
  # plain CamelCase or snake_case identifier. Long lowercase snake_case names stay readable.
  defp secretish?(run) do
    cond do
      run == @filtered -> false
      String.contains?(run, "[") -> false
      String.match?(run, ~r/\d/) -> true
      String.match?(run, ~r/\A(?:[A-Z][a-z]+)+\z/) -> false
      String.match?(run, ~r/[a-z]/) and String.match?(run, ~r/[A-Z]/) -> true
      true -> false
    end
  end
end
