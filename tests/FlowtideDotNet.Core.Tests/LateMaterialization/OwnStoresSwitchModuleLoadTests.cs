using FlowtideDotNet.Core.Engine.LateMaterialization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.Loader;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

[Collection(nameof(OwnStoresSwitchCollection))]
public class OwnStoresSwitchModuleLoadTests
{
    private sealed class AcceptanceContext() : AssemblyLoadContext(isCollectible: true)
    {
        protected override Assembly? Load(AssemblyName assemblyName)
        {
            return Default.LoadFromAssemblyName(assemblyName);
        }
    }

    [Fact]
    public void LoadingAcceptanceModulePreservesTheCoreOwnStoresRunDefault()
    {
        var coreVariable = Environment.GetEnvironmentVariable("FLOWTIDE_TEST_OWN_STORES");
        var acceptanceVariable = Environment.GetEnvironmentVariable("FLOWTIDE_TEST_LATE_MATERIALIZATION");
        var defaultField = typeof(LateMaterializationPass).GetField("_ownStoresOnlyDefault", BindingFlags.Static | BindingFlags.NonPublic)!;
        var previousDefault = (bool)defaultField.GetValue(null)!;
        var context = new AcceptanceContext();
        try
        {
            Environment.SetEnvironmentVariable("FLOWTIDE_TEST_OWN_STORES", "1");
            Environment.SetEnvironmentVariable("FLOWTIDE_TEST_LATE_MATERIALIZATION", null);
            OwnStoresSwitch.Apply();
            Assert.True(LateMaterializationPass.OwnStoresOnlyForTests);
            var path = Path.Combine(AppContext.BaseDirectory, "FlowtideDotNet.AcceptanceTests.dll");
            var acceptance = context.LoadFromAssemblyPath(path);
            RuntimeHelpers.RunModuleConstructor(acceptance.ManifestModule.ModuleHandle);
            Assert.True(LateMaterializationPass.OwnStoresOnlyForTests, "Loading the referenced acceptance module disabled the Core own-stores run.");
        }
        finally
        {
            Environment.SetEnvironmentVariable("FLOWTIDE_TEST_OWN_STORES", coreVariable);
            Environment.SetEnvironmentVariable("FLOWTIDE_TEST_LATE_MATERIALIZATION", acceptanceVariable);
            LateMaterializationPass.SetOwnStoresOnlyDefaultForTests(previousDefault);
            context.Unload();
        }
    }
}
