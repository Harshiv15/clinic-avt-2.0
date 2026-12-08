using Microsoft.UI.Xaml;
using Microsoft.UI.Xaml.Controls;
using ClinicAVT.App.Core.Features.Consultation;

namespace ClinicAVT.App.Features.Consultation;

public sealed partial class TelemetryStripView : UserControl
{
    public TelemetryViewModel ViewModel { get; }

    public TelemetryStripView(TelemetryViewModel viewModel)
    {
        ViewModel = viewModel;
        InitializeComponent();
    }

    private async void OnMeasureBpClick(object sender, RoutedEventArgs e)
    {
        await ViewModel.TriggerBpAsync();
    }
}