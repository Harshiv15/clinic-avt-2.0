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
    private IMcpClient? _client;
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
            catch
            {
                // Server not started yet or restarted; retry cleanly every 2s
                IsConnected = false;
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
                    a.GetProperty("severity").GetString() ?? "WARNING",
                    a.GetProperty("condition").GetString() ?? "Anomaly detected",
                    a.GetProperty("t_mono_us").GetInt64()));
            }
        }

        return new VitalsFrame(
            root.GetProperty("t_mono_us").GetInt64(),
            root.GetProperty("scenario").GetString() ?? "normal",
            root.GetProperty("HR").GetInt32(),
            root.GetProperty("SpO2").GetInt32(),
            root.GetProperty("BP_sys").GetInt32(),
            root.GetProperty("BP_dia").GetInt32(),
            root.GetProperty("SQI").GetDouble(),
            alerts);
    }

    private static IReadOnlyList<EcgPoint> ParseEcg(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var samples = doc.RootElement.GetProperty("samples");
        var list = new List<EcgPoint>(samples.GetArrayLength());
        foreach (var s in samples.EnumerateArray())
        {
            list.Add(new EcgPoint(
                s.GetProperty("t_mono_us").GetInt64(),
                s.GetProperty("mv").GetDouble(),
                s.GetProperty("sqi").GetDouble()));
        }
        return list;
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