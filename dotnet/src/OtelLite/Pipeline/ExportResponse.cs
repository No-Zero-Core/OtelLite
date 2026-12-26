using System.Buffers.Binary;
using System.Text;
using System.Text.Json;
using OtelLite.Proto;

namespace OtelLite.Pipeline;

// All four Export*ServiceResponse messages use the same field numbers.
// A partial acknowledgement is final. Retrying would duplicate the accepted items.
internal readonly record struct ExportResponse(long Rejected, string? Message)
{
    internal static ExportResponse Read(ReadOnlyMemory<byte> body, Signal signal, bool json, bool grpc = false)
    {
        if (body.IsEmpty) return default;
        if (json)
        {
            if (body.Span.SequenceEqual("{}"u8)) return default;
            try
            {
                using var doc = JsonDocument.Parse(body);
                if (doc.RootElement.ValueKind != JsonValueKind.Object) return default;
                if (!doc.RootElement.TryGetProperty("partialSuccess", out var partial) &&
                    !doc.RootElement.TryGetProperty("partial_success", out partial)) return default;
                if (partial.ValueKind != JsonValueKind.Object) return default;
                var (camel, snake) = signal switch
                {
                    Signal.Traces => ("rejectedSpans", "rejected_spans"),
                    Signal.Metrics => ("rejectedDataPoints", "rejected_data_points"),
                    Signal.Logs => ("rejectedLogRecords", "rejected_log_records"),
                    _ => ("rejectedProfiles", "rejected_profiles"),
                };
                long count = 0;
                if (partial.TryGetProperty(camel, out var n) || partial.TryGetProperty(snake, out n))
                    long.TryParse(n.ToString(), out count);
                if (!partial.TryGetProperty("errorMessage", out var msg)) partial.TryGetProperty("error_message", out msg);
                return new ExportResponse(count, msg.ValueKind == JsonValueKind.String ? msg.GetString() : null);
            }
            catch (JsonException) { return default; }
        }

        var payload = body.Span;
        if (grpc)
        {
            if (payload.Length < 5 || payload[0] != 0 || BinaryPrimitives.ReadUInt32BigEndian(payload[1..]) != payload.Length - 5)
                return default;
            payload = payload[5..];
        }
        int pos = 0;
        while (pos < payload.Length && Wire.NextField(payload, ref pos, out var field))
        {
            if (field.Number != 1 || field.WireType != Wire.Len) continue;
            var sub = payload.Slice(field.Data, field.PayloadSize);
            int offset = 0;
            long count = 0;
            string? message = null;
            while (offset < sub.Length && Wire.NextField(sub, ref offset, out var value))
            {
                if (value.Number == 1 && value.WireType == Wire.Varint) count = (long)value.Value;
                if (value.Number == 2 && value.WireType == Wire.Len) message = Encoding.UTF8.GetString(sub.Slice(value.Data, value.PayloadSize));
            }
            return new ExportResponse(count, message);
        }
        return default;
    }
}
