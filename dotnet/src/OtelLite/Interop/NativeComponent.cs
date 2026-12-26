using System.Runtime.InteropServices;
using System.Text;
using OtelLite.Config;
using OtelLite.Proto;

namespace OtelLite.Pipeline;

internal sealed record Component(string Name, YamlNode Settings);

/// <summary>Owns one component. Native buffers are borrowed only during the callback.</summary>
internal sealed unsafe partial class NativeComponent : IDisposable
{
    private const string Library = "otel_components";
    internal delegate bool Output(Signal signal, ReadOnlySpan<byte> data, string? targets, string? metadata);
    private nint _handle;
    private GCHandle _callback;
    internal int Port { get; private set; }

    [LibraryImport(Library, StringMarshalling = StringMarshalling.Utf8)]
    private static partial nint otlc_create(string group, string name, string settings, int signal,
        delegate* unmanaged<nint, int, byte*, nuint, byte*, byte*, int> callback, nint context, byte* error, int capacity);

    [LibraryImport(Library)]
    private static partial int otlc_start(nint component, byte* error, int capacity);

    [LibraryImport(Library, StringMarshalling = StringMarshalling.Utf8)]
    private static partial int otlc_push(nint component, int signal, byte* data, nuint size, string? headers, byte* error, int capacity, out long filtered);

    [LibraryImport(Library)]
    private static partial void otlc_destroy(nint component);

    [LibraryImport(Library, StringMarshalling = StringMarshalling.Utf8)]
    private static partial nint otlc_yaml(string text, byte* error, int capacity);

    [LibraryImport(Library)]
    private static partial void otlc_free_yaml(nint text);

    internal static string NormalizeYaml(string text)
    {
        byte* error = stackalloc byte[2048];
        nint flow = otlc_yaml(text, error, 2048);
        if (flow == 0) throw new YamlException(1, Marshal.PtrToStringUTF8((nint)error)!);
        try { return Marshal.PtrToStringUTF8(flow)!; }
        finally { otlc_free_yaml(flow); }
    }

    [UnmanagedCallersOnly]
    private static int Emit(nint context, int signal, byte* data, nuint size, byte* names, byte* headers)
    {
        try
        {
            var output = (Output)GCHandle.FromIntPtr(context).Target!;
            return output((Signal)signal, new ReadOnlySpan<byte>(data, checked((int)size)), Marshal.PtrToStringUTF8((nint)names),
                Marshal.PtrToStringUTF8((nint)headers)) ? 1 : 0;
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"component output failed: {e.Message}");
            return 0;
        }
    }

    internal NativeComponent(string group, Component component, Output? output = null, Signal signal = Signal.Traces)
    {
        byte* error = stackalloc byte[2048];
        _callback = GCHandle.Alloc(output);
        try
        {
            _handle = otlc_create(group, component.Name, component.Settings.Flow(), (int)signal,
                &Emit, GCHandle.ToIntPtr(_callback), error, 2048);
            if (_handle == 0) throw new ArgumentException(Marshal.PtrToStringUTF8((nint)error));
            Port = otlc_start(_handle, error, 2048);
            if (Port < 0) throw new ArgumentException($"{component.Name}: {Marshal.PtrToStringUTF8((nint)error)}");
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    internal int Push(Signal signal, ReadOnlySpan<byte> data, string? metadata, out string message) =>
        Push(signal, data, metadata, out message, out _);

    internal int Push(Signal signal, ReadOnlySpan<byte> data, string? metadata, out string message, out long filtered)
    {
        byte* error = stackalloc byte[2048];
        *error = 0;
        fixed (byte* p = data)
        {
            int result = otlc_push(_handle, (int)signal, p, (nuint)data.Length, metadata, error, 2048, out filtered);
            message = *error == 0 ? "" : Marshal.PtrToStringUTF8((nint)error)!;
            return result;
        }
    }

    public void Dispose()
    {
        // Destroy joins the native threads, which may emit a final sampled trace on shutdown.
        if (_handle != 0) otlc_destroy(_handle);
        _handle = 0;
        if (_callback.IsAllocated) _callback.Free();
    }
}
