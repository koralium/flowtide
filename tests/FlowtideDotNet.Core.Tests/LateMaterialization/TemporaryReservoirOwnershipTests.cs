using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirOwnershipTests
{
    [Fact]
    public async Task DisposingDefaultStorageUnpublishesItsInstruments()
    {
        var name = "temporary-reservoir-ownership-" + Guid.NewGuid().ToString("N");
        var storageMeterName = $"flowtide.{name}.storage";
        var publishedAfterDisposal = new List<Instrument>();
        using (var manager = new StateManagerSync<object>(
            new StateManagerOptions(), NullLoggerFactory.Instance,
            new Meter(name), name, GlobalMemoryManager.Instance))
        {
            await manager.InitializeAsync();
        }

        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, _) =>
        {
            if (instrument.Meter.Name == storageMeterName)
            {
                publishedAfterDisposal.Add(instrument);
            }
        };
        listener.Start();

        Assert.Empty(publishedAfterDisposal);
    }
}
