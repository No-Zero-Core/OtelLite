using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace OtelLite.Pipeline;

internal sealed class ListenerOptions
{
    public ReceiverTls? Tls;
    public long Limit;
    public string? Auth;
    public bool IncludeMetadata;
    public Dictionary<string, Proto.Signal>? Paths;
    public HashSet<Codec>? Codecs;
    public string? ResponseHeaders;
    public string[] Origins = [], AllowedHeaders = [], ExposedHeaders = [];
    public long MaxAge;

    public bool TryGetSignal(string path, out Proto.Signal signal) =>
        Paths == null ? Proto.Otlp.TryGetSignal(path, out signal) : Paths.TryGetValue(path, out signal);

    public bool ApplyCors(Http.Request req, Http.Response resp, string? metadata)
    {
        bool preflight = req.Method == Http.HttpMethod.Options;
        var origin = metadata?.Split('\n').FirstOrDefault(x => x.StartsWith("origin:", StringComparison.Ordinal))?[7..];
        if (!string.IsNullOrEmpty(origin) && !origin.Any(char.IsControl) && Origins.Any(pattern => Matches(pattern, origin)))
        {
            resp.ExtraHeaders = $"Access-Control-Allow-Origin: {origin}\r\nVary: Origin\r\n";
            if (ExposedHeaders.Length > 0) resp.ExtraHeaders += "Access-Control-Expose-Headers: " + string.Join(", ", ExposedHeaders) + "\r\n";
            if (preflight)
            {
                resp.ExtraHeaders += "Access-Control-Allow-Methods: POST\r\nAccess-Control-Allow-Headers: " +
                    string.Join(", ", new[] { "Content-Type", "Content-Encoding", "Authorization", "X-Requested-With" }.Concat(AllowedHeaders)) + "\r\n";
                if (MaxAge > 0) resp.ExtraHeaders += $"Access-Control-Max-Age: {MaxAge}\r\n";
            }
        }
        if (preflight) resp.Status = 204;
        return preflight;
    }

    private static bool Matches(string pattern, string origin)
    {
        int star = pattern.IndexOf('*');
        return star < 0 ? pattern == origin : origin.Length >= pattern.Length - 1 &&
            origin.StartsWith(pattern[..star], StringComparison.Ordinal) && origin.EndsWith(pattern[(star + 1)..], StringComparison.Ordinal);
    }
}

internal sealed record ReceiverTls(string Certificate, string Key, string ClientCA, string Minimum, string Maximum)
{
    public SslServerAuthenticationOptions Create()
    {
        var options = new SslServerAuthenticationOptions
        {
            ServerCertificate = X509Certificate2.CreateFromPemFile(Certificate, Key),
            ApplicationProtocols = [SslApplicationProtocol.Http2, SslApplicationProtocol.Http11],
            EnabledSslProtocols = (Minimum == "1.2" ? SslProtocols.Tls12 : 0) | (Maximum == "1.3" ? SslProtocols.Tls13 : 0),
        };
        if (ClientCA.Length == 0) return options;
        var roots = new X509Certificate2Collection();
        roots.ImportFromPemFile(ClientCA);
        if (roots.Count == 0) throw new ArgumentException($"no client CA certificates in {ClientCA}");
        options.ClientCertificateRequired = true;
        options.CertificateChainPolicy = new X509ChainPolicy
        {
            TrustMode = X509ChainTrustMode.CustomRootTrust,
            RevocationMode = X509RevocationMode.NoCheck,
            DisableCertificateDownloads = true,
            ApplicationPolicy = { new Oid("1.3.6.1.5.5.7.3.2") },
        };
        options.CertificateChainPolicy.CustomTrustStore.AddRange(roots);
        return options;
    }
}
