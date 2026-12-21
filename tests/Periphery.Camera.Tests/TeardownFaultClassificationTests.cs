using Microsoft.Extensions.Logging;
using Periphery.Camera.Internal;
using Periphery.Camera.Testing;

namespace Periphery.Camera.Tests;

/// <summary>
/// Teardown-time backend errors: once a stop has been requested, a backend
/// error from the in-flight read is part of shutdown, not a capture fault.
/// </summary>
[Collection("Camera")]
public sealed class TeardownFaultClassificationTests
{
    [Fact]
    public async Task StopCapture_BackendErrorAfterStopRequested_IsCleanShutdown()
    {
        var (session, backend, logger) = await CreateAsync();
        await using (session)
        {
            await session.StartCaptureAsync();
            await backend.ReadEntered.WaitAsync(TimeSpan.FromSeconds(5));

            var pendingRead = session.ReadFrameAsync();
            await session.StopCaptureAsync();

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => pendingRead);
            Assert.Contains("Capture has ended", ex.Message);
            Assert.DoesNotContain(
                logger.Entries,
                e => e.Level >= LogLevel.Error && e.Message.Contains("Backend producer faulted"));
        }
    }

    [Fact]
    public async Task BackendError_BeforeStop_IsStillReportedAsFault()
    {
        var (session, backend, logger) = await CreateAsync();
        backend.ParkReads = false;
        await using (session)
        {
            await Assert.ThrowsAsync<CameraException>(async () =>
            {
                await foreach (var frame in session.CaptureAsync())
                    frame.Dispose();
            });

            Assert.Contains(
                logger.Entries,
                e => e.Level == LogLevel.Error && e.Message.Contains("Backend producer faulted"));
        }
    }

    private static async Task<(CameraSession Session, TeardownErrorBackend Backend, CapturingLogger Logger)> CreateAsync()
    {
        var backend = new TeardownErrorBackend();
        var io = (ICameraBackend)backend;
        await io.OpenAsync(default);
        var config = new CameraConfiguration(CameraTestFormats.Vga);
        await io.ConfigureAsync(config, default);
        var logger = new CapturingLogger();
        var device = new CameraDevice(CameraTestFormats.CreateDeviceInfo(), backend);
        var session = new CameraSession(
            device, ownsDevice: true, backend, config, new CameraSessionOptions(), logger, TimeProvider.System);
        return (session, backend, logger);
    }

    private sealed class CapturingLogger : ILogger<CameraSession>
    {
        public readonly record struct Entry(LogLevel Level, string Message);

        public List<Entry> Entries { get; } = [];

        public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullScope.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
            => Entries.Add(new Entry(logLevel, formatter(state, exception)));

        private sealed class NullScope : IDisposable
        {
            public static readonly NullScope Instance = new();
            public void Dispose() { }
        }
    }

    private sealed class TeardownErrorBackend : ICameraBackend
    {
        private readonly InMemoryCameraBackend _inner = new();
        private readonly ICameraBackend _io;
        private readonly TaskCompletionSource _readEntered =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<RawCameraFrame> _readGate =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TeardownErrorBackend() => _io = _inner;

        public bool ParkReads { get; set; } = true;

        public Task ReadEntered => _readEntered.Task;

        public Exception Error { get; } = new CameraException("Backend error during teardown", "test");

        public string NativeEndpointId => _io.NativeEndpointId;
        public Task OpenAsync(CancellationToken ct) => _io.OpenAsync(ct);
        public Task<IReadOnlyList<CameraFormat>> GetFormatsAsync(CancellationToken ct) => _io.GetFormatsAsync(ct);
        public Task<IReadOnlyList<CameraControlInfo>> GetControlsAsync(CancellationToken ct) => _io.GetControlsAsync(ct);
        public Task<CameraControlState?> GetControlAsync(CameraControlKind control, CancellationToken ct) => _io.GetControlAsync(control, ct);
        public Task SetControlAsync(CameraControlKind control, double value, CancellationToken ct) => _io.SetControlAsync(control, value, ct);
        public Task ResetControlAsync(CameraControlKind control, CancellationToken ct) => _io.ResetControlAsync(control, ct);
        public Task ConfigureAsync(CameraConfiguration configuration, CancellationToken ct) => _io.ConfigureAsync(configuration, ct);
        public Task StartCaptureAsync(CancellationToken ct) => _io.StartCaptureAsync(ct);

        public Task<RawCameraFrame> ReadRawFrameAsync(CancellationToken ct)
        {
            if (!ParkReads)
                return Task.FromException<RawCameraFrame>(Error);
            _readEntered.TrySetResult();
            return _readGate.Task;
        }

        public Task StopCaptureAsync()
        {
            _readGate.TrySetException(Error);
            return _io.StopCaptureAsync();
        }

        public ValueTask DisposeAsync() => _io.DisposeAsync();
    }
}
