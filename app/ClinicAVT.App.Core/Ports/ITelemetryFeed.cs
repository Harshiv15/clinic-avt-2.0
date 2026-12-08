using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace ClinicAVT.App.Core.Ports;

public sealed record ClinicalAlertItem(
    string Severity,
    string Condition,
    long TMonoUs);

public sealed record VitalsFrame(
    long TMonoUs,
    string Scenario,
    int HrBpm,
    int SpO2Pct,
    int BpSys,
    int BpDia,
    double Sqi,
    IReadOnlyList<ClinicalAlertItem> Alerts);

public sealed record EcgPoint(long TMonoUs, double Mv, double Sqi);

public interface ITelemetryFeed : IAsyncDisposable
{
    bool IsConnected { get; }
    VitalsFrame? LatestVitals { get; }
    IReadOnlyList<EcgPoint> RecentEcg { get; }

    event EventHandler? Updated;

    Task StartAsync(CancellationToken cancellationToken = default);
    Task SetScenarioAsync(string scenario, CancellationToken cancellationToken = default);
    Task<string> TriggerReadingAsync(string deviceType, CancellationToken cancellationToken = default);

    string? LastError { get; }
}