using System.Text;

namespace OtelLite.Config;

/// <summary>
/// A YAML subset parser for OpenTelemetry Collector configuration files (a port of cpp/src/yaml.cpp):
/// block mappings and sequences, flow [a, b] and {a: b}, quoted and plain scalars, comments, and
/// environment substitution in scalars (${env:NAME}, ${env:NAME:-default}, ${NAME}; "$$" is "$").
/// </summary>
public sealed class YamlNode
{
    public enum Kinds { Null, Scalar, Map, Seq }

    public Kinds Kind;
    public string Value = "";
    public readonly List<KeyValuePair<string, YamlNode>> Map = [];
    public readonly List<YamlNode> Seq = [];
    public int Line;
    public bool Quoted;

    // Keep scalar types intact when passing resolved component settings across the native boundary.
    internal string Flow()
    {
        static string Quote(string s) => "\"" + s.Replace("\\", "\\\\").Replace("\"", "\\\"")
            .Replace("\n", "\\n").Replace("\r", "\\r").Replace("\t", "\\t") + "\"";
        return Kind switch
        {
            Kinds.Map => "{" + string.Join(", ", Map.Select(kv => Quote(kv.Key) + ": " + kv.Value.Flow())) + "}",
            Kinds.Seq => "[" + string.Join(", ", Seq.Select(x => x.Flow())) + "]",
            Kinds.Scalar when !Quoted && (Value is "true" or "false" ||
                double.TryParse(Value, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out _)) => Value,
            Kinds.Scalar => Quote(Value),
            _ => "null",
        };
    }

    internal void Merge(YamlNode overlay)
    {
        if (!IsMap || !overlay.IsMap) throw new YamlException(overlay.Line, "expected configuration mapping");
        foreach (var (key, value) in overlay.Map)
        {
            int i = Map.FindIndex(kv => kv.Key == key);
            if (i < 0) Map.Add(new(key, value));
            else if (Map[i].Value.IsMap && value.IsMap) Map[i].Value.Merge(value);
            else Map[i] = new(key, value);
        }
    }


    public YamlNode? Get(string key)
    {
        foreach (var kv in Map)
            if (kv.Key == key) return kv.Value;
        return null;
    }

    public bool IsMap => Kind == Kinds.Map;
    public bool IsSeq => Kind == Kinds.Seq;
    public bool IsScalar => Kind == Kinds.Scalar;
}

public sealed class YamlException(int line, string message) : Exception($"line {line}: {message}");

public static class Yaml
{
    private sealed record Line(int Number, int Indent, string Text);

    public static YamlNode Parse(string text)
    {
        var lines = new List<Line>();
        int number = 0;
        foreach (string rawLine in text.Split('\n'))
        {
            number++;
            string raw = rawLine.TrimEnd('\r');
            int indent = 0;
            while (indent < raw.Length && raw[indent] == ' ') indent++;
            if (indent < raw.Length && raw[indent] == '\t') throw new YamlException(number, "tabs are not allowed for indentation");
            string body = StripComment(raw[indent..]).Trim(' ', '\t');
            if (body.Length == 0 || body == "---") continue;
            string value = body.StartsWith("- ", StringComparison.Ordinal) ? body[2..].Trim() : body;
            int colon = KeyColon(value);
            if (colon >= 0) value = value[(colon + 1)..].Trim();
            if ((value.Length > 0 && "|>&*".Contains(value[0])) || body.Contains(" *") || body.Contains(" &") || body.Contains("[*"))
                return Value(Pipeline.NativeComponent.NormalizeYaml(text), 1);
            lines.Add(new Line(number, indent, body));
        }
        if (lines.Count == 0) return new YamlNode { Kind = YamlNode.Kinds.Map };
        if (lines.Count == 1 && lines[0].Text[0] is '{' or '[') return Value(lines[0].Text, lines[0].Number);
        int i = 0;
        YamlNode root = Block(lines, ref i, lines[0].Indent);
        if (i < lines.Count) throw new YamlException(lines[i].Number, "unexpected content (check the indentation)");
        return root;
    }

    private static bool IsDash(string t) => t == "-" || t.StartsWith("- ", StringComparison.Ordinal);

    private static YamlNode Block(List<Line> lines, ref int i, int indent)
    {
        var node = new YamlNode { Line = lines[i].Number };
        bool isSeq = IsDash(lines[i].Text);
        node.Kind = isSeq ? YamlNode.Kinds.Seq : YamlNode.Kinds.Map;
        while (i < lines.Count && lines[i].Indent == indent)
        {
            Line l = lines[i];
            if (isSeq)
            {
                if (!IsDash(l.Text)) throw new YamlException(l.Number, "expected '- ' sequence item");
                string rest = l.Text[1..].Trim();
                YamlNode item;
                if (rest.Length == 0)
                {
                    i++;
                    item = i < lines.Count && lines[i].Indent > indent ? Block(lines, ref i, lines[i].Indent) : new YamlNode();
                }
                else if (KeyColon(rest) >= 0 && rest[0] != '[' && rest[0] != '{')
                {
                    lines[i] = new Line(l.Number, indent + 2, rest); // "- key: v": the map starts on the dash line
                    item = Block(lines, ref i, indent + 2);
                }
                else
                {
                    item = Value(rest, l.Number);
                    i++;
                }
                node.Seq.Add(item);
                continue;
            }
            int c = KeyColon(l.Text);
            if (c < 0) throw new YamlException(l.Number, "expected 'key: value'");
            string key = Unquote(l.Text[..c]);
            string restV = l.Text[(c + 1)..].Trim();
            if (node.Get(key) != null) throw new YamlException(l.Number, $"duplicate key '{key}'");
            i++;
            YamlNode value;
            if (restV.Length == 0)
            {
                value = new YamlNode { Line = l.Number };
                if (i < lines.Count && (lines[i].Indent > indent || (lines[i].Indent == indent && IsDash(lines[i].Text))))
                    value = Block(lines, ref i, lines[i].Indent);
            }
            else value = Value(restV, l.Number);
            node.Map.Add(new(key, value));
        }
        if (i < lines.Count && lines[i].Indent > indent) throw new YamlException(lines[i].Number, "unexpected indentation");
        return node;
    }

    private static string StripComment(string s)
    {
        char quote = '\0';
        for (int i = 0; i < s.Length; i++)
        {
            char c = s[i];
            if (quote != '\0')
            {
                if (c == quote) quote = '\0';
                else if (c == '\\' && quote == '"') i++;
            }
            else if (c is '"' or '\'') quote = c;
            else if (c == '#' && (i == 0 || s[i - 1] is ' ' or '\t')) return s[..i];
        }
        return s;
    }

    private static int KeyColon(string s)
    {
        char quote = '\0';
        int depth = 0;
        for (int i = 0; i < s.Length; i++)
        {
            char c = s[i];
            if (quote != '\0')
            {
                if (c == quote) quote = '\0';
                else if (c == '\\' && quote == '"') i++;
            }
            else if (c is '"' or '\'') quote = c;
            else if (c is '[' or '{') depth++;
            else if (c is ']' or '}') depth--;
            else if (c == ':' && depth == 0 && (i + 1 == s.Length || s[i + 1] == ' ')) return i;
        }
        return -1;
    }

    private static List<string> SplitFlow(string s)
    {
        var parts = new List<string>();
        char quote = '\0';
        int depth = 0, start = 0;
        for (int i = 0; i < s.Length; i++)
        {
            char c = s[i];
            if (quote != '\0')
            {
                if (c == quote) quote = '\0';
                else if (c == '\\' && quote == '"') i++;
            }
            else if (c is '"' or '\'') quote = c;
            else if (c is '[' or '{') depth++;
            else if (c is ']' or '}') depth--;
            else if (c == ',' && depth == 0)
            {
                parts.Add(s[start..i].Trim());
                start = i + 1;
            }
        }
        string last = s[start..].Trim();
        if (last.Length > 0) parts.Add(last);
        return parts;
    }

    private static string Unquote(string s)
    {
        s = s.Trim();
        if (s.Length >= 2 && s[0] == '\'' && s[^1] == '\'') return s[1..^1].Replace("''", "'");
        if (s.Length >= 2 && s[0] == '"' && s[^1] == '"')
        {
            var sb = new StringBuilder();
            for (int i = 1; i < s.Length - 1; i++)
            {
                if (s[i] == '\\' && i + 2 < s.Length)
                {
                    char e = s[++i];
                    sb.Append(e switch { 'n' => '\n', 't' => '\t', 'r' => '\r', '0' => '\0', _ => e });
                }
                else sb.Append(s[i]);
            }
            return sb.ToString();
        }
        return s;
    }

    internal static YamlNode Value(string v, int line)
    {
        v = v.Trim();
        var n = new YamlNode { Line = line };
        if (v.Length == 0 || v is "~" or "null") return n;
        if (v[0] == '[')
        {
            if (v[^1] != ']') throw new YamlException(line, "unterminated flow sequence");
            n.Kind = YamlNode.Kinds.Seq;
            foreach (string part in SplitFlow(v[1..^1])) n.Seq.Add(Value(part, line));
            return n;
        }
        if (v[0] == '{')
        {
            if (v[^1] != '}') throw new YamlException(line, "unterminated flow mapping");
            n.Kind = YamlNode.Kinds.Map;
            foreach (string part in SplitFlow(v[1..^1]))
            {
                int c = KeyColon(part);
                if (c < 0) throw new YamlException(line, "expected key: value in flow mapping");
                string key = Unquote(part[..c]);
                if (n.Get(key) != null) throw new YamlException(line, $"duplicate key '{key}'");
                n.Map.Add(new(key, Value(part[(c + 1)..], line)));
            }
            return n;
        }
        if (v is "|" or ">" || v[0] is '&' or '*') throw new YamlException(line, "unexpected YAML indicator");
        n.Kind = YamlNode.Kinds.Scalar;
        n.Quoted = v[0] is (char)34 or (char)39;
        n.Value = ExpandEnv(Unquote(v));
        return n;
    }

    public static string ExpandEnv(string s)
    {
        var sb = new StringBuilder();
        for (int i = 0; i < s.Length; i++)
        {
            if (s[i] == '$' && i + 1 < s.Length && s[i + 1] == '$')
            {
                sb.Append('$');
                i++;
                continue;
            }
            if (s[i] == '$' && i + 1 < s.Length && s[i + 1] == '{')
            {
                int close = s.IndexOf('}', i + 2);
                if (close >= 0)
                {
                    string r = s[(i + 2)..close];
                    if (r.StartsWith("env:", StringComparison.Ordinal)) r = r[4..];
                    string def = "";
                    int d = r.IndexOf(":-", StringComparison.Ordinal);
                    if (d >= 0)
                    {
                        def = r[(d + 2)..];
                        r = r[..d];
                    }
                    string? v = Environment.GetEnvironmentVariable(r);
                    sb.Append(string.IsNullOrEmpty(v) ? def : v);
                    i = close;
                    continue;
                }
            }
            sb.Append(s[i]);
        }
        return sb.ToString();
    }
}
