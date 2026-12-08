using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ClinicAVT.App.Core.Ports;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;

namespace ClinicAVT.App.Adapters;

public sealed class McpTelemetryClient : ITelemetryFeed, IDisposable
{
    private readonly Uri _endpoint = new("http://127.0.0.1:8765/mcp");
    private McpClient? _client;
    private CancellationTokenSource? _loopCts;
    private Task? _pollTask;

    public bool IsConnected { get; private set; }
    public VitalsFrame? LatestVitals { get; private set; }
    public IReadOnlyList<EcgPoint> RecentEcg { get; private set; } = Array.Empty<EcgPoint>();

    public event EventHandler? Updated;

    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        if (_pollTask is not null)
            return Task.CompletedTask;

        _loopCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _pollTask = Task.Run(() => PollLoopAsync(_loopCts.Token), _loopCts.Token);
        return Task.CompletedTask;
    }

    private async Task PollLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (_client is null)
                {
                    var transport = new HttpClientTransport(new HttpClientTransportOptions
                    {
                        Endpoint = _endpoint,
                        TransportMode = HttpTransportMode.StreamableHttp
                    });
                    _client = await McpClient.CreateAsync(transport, cancellationToken: ct);
                    IsConnected = true;
                }

                var vitalsRes = await _client.ReadResourceAsync("medical://telemetry/vitals/latest", cancellationToken: ct);
                var vitalsJson = vitalsRes.Contents.OfType<TextResourceContents>().FirstOrDefault()?.Text;
                if (!string.IsNullOrWhiteSpace(vitalsJson))
                {
                    LatestVitals = ParseVitals(vitalsJson);
                }

                var ecgRes = await _client.ReadResourceAsync("medical://telemetry/cardiac/stream", cancellationToken: ct);
                var ecgJson = ecgRes.Contents.OfType<TextResourceContents>().FirstOrDefault()?.Text;
                if (!string.IsNullOrWhiteSpace(ecgJson))
                {
                    RecentEcg = ParseEcg(ecgJson);
                }

                Updated?.Invoke(this, EventArgs.Empty);
                await Task.Delay(100, ct); // 10 Hz UI refresh
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                IsConnected = false;
                LastError = $"{ex.GetType().Name}: {ex.Message}";
                System.Diagnostics.Debug.WriteLine($"[BDRE MCP] {ex}");
                if (_client is not null)
                {
                    await _client.DisposeAsync();
                    _client = null;
                }
                Updated?.Invoke(this, EventArgs.Empty);
                await Task.Delay(2000, ct);
            }
        }
    }

    public async Task SetScenarioAsync(string scenario, CancellationToken cancellationToken = default)
    {
        if (_client is null) return;
        await _client.CallToolAsync(
            "set_clinical_scenario",
            new Dictionary<string, object?> { ["scenario"] = scenario },
            cancellationToken: cancellationToken);
    }

    public async Task<string> TriggerReadingAsync(string deviceType, CancellationToken cancellationToken = default)
    {
        if (_client is null) return "Hardware daemon offline";
        var res = await _client.CallToolAsync(
            "trigger_device_reading",
            new Dictionary<string, object?> { ["device_type"] = deviceType },
            cancellationToken: cancellationToken);
        return res.Content.OfType<TextContentBlock>().FirstOrDefault()?.Text ?? "OK";
    }

    public string? LastError { get; private set; }

    public void Dispose() => _loopCts?.Cancel();

    private static VitalsFrame ParseVitals(string json)
{
    using var doc = JsonDocument.Parse(json);
    var root = doc.RootElement;
    var alerts = new List<ClinicalAlertItem>();
    if (root.TryGetProperty("alerts", out var alertsEl) && alertsEl.ValueKind == JsonValueKind.Array)
    {
        foreach (var a in alertsEl.EnumerateArray())
        {
            alerts.Add(new ClinicalAlertItem(
                a.TryGetProperty("severity", out var sev) ? sev.GetString() ?? "WARNING" : "WARNING",
                a.TryGetProperty("condition", out var cond) ? cond.GetString() ?? "Anomaly detected" : "Anomaly detected",
                GetLong(a, "t_mono_us", "timestamp_us")));
        }
    }

    var scenario = root.TryGetProperty("scenario", out var sc) ? sc.GetString() ?? "normal" : "normal";
    return new VitalsFrame(
        GetLong(root, "t_mono_us", "timestamp_us"),
        scenario,
        GetInt(root, "HR", "hr"),
        GetInt(root, "SpO2", "spo2"),
        GetInt(root, "BP_sys", "bp_sys"),
        GetInt(root, "BP_dia", "bp_dia"),
        GetDouble(root, "SQI", "sqi"),
        alerts);
}

private static List<EcgPoint> ParseEcg(string json)
{
    using var doc = JsonDocument.Parse(json);
    var root = doc.RootElement;
    var samples = root.ValueKind == JsonValueKind.Array
        ? root
        : root.TryGetProperty("samples", out var sEl) ? sEl : root.GetProperty("points");

    var list = new List<EcgPoint>(samples.GetArrayLength());
    foreach (var s in samples.EnumerateArray())
    {
        list.Add(new EcgPoint(
            GetLong(s, "t_mono_us", "timestamp_us"),
            GetDouble(s, "mv", "voltage_mv"),
            GetDouble(s, "sqi", "SQI", 1.0)));
    }
    return list;
}

private static int GetInt(JsonElement el, string k1, string k2, int fallback = 0)
{
    if (el.TryGetProperty(k1, out var p) && p.TryGetInt32(out var v1)) return v1;
    if (el.TryGetProperty(k2, out p) && p.TryGetInt32(out var v2)) return v2;
    return fallback;
}

private static double GetDouble(JsonElement el, string k1, string k2, double fallback = 0.0)
{
    if (el.TryGetProperty(k1, out var p) && p.TryGetDouble(out var v1)) return v1;
    if (el.TryGetProperty(k2, out p) && p.TryGetDouble(out var v2)) return v2;
    return fallback;
}

private static long GetLong(JsonElement el, string k1, string k2, long fallback = 0)
{
    if (el.TryGetProperty(k1, out var p) && p.TryGetInt64(out var v1)) return v1;
    if (el.TryGetProperty(k2, out p) && p.TryGetInt64(out var v2)) return v2;
    return fallback;
}

    public async ValueTask DisposeAsync()
    {
        if (_loopCts is not null)
        {
            await _loopCts.CancelAsync();
            _loopCts.Dispose();
        }
        if (_client is not null)
        {
            await _client.DisposeAsync();
        }
    }
}