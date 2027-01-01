// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//  
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using FlowtideDotNet.AcceptanceTests.Entities;
using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal.StateMachine;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.ObjectConverter;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Operators.Set;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Substrait.Sql;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Debug;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using Serilog;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using System.Buffers;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.AcceptanceTests.Entities.tpcdi;

namespace FlowtideDotNet.AcceptanceTests.Internal
{
    public class FlowtideTestStream : IAsyncDisposable
    {
        private MockDatabase _db;
        private DatasetGenerator generator;
        private SqlPlanBuilder sqlPlanBuilder;
        private Base.Engine.DataflowStream? _stream;
        private readonly object _lock = new object();
        private readonly string testName;
        private readonly List<ILoggerProvider> _addedLoggerProviders = new List<ILoggerProvider>();
        private EventBatchData? _actualData;
        // A test was given the current batch and may still read it, so the garbage collector frees it
        private bool _actualDataHandedOut;
        int updateCounter = 0;
        int waitCounter = 0;
        FlowtideBuilder flowtideBuilder;
        private int _egressCrashOnCheckpointCount;
        private IPersistentStorage? _persistentStorage;
        private ConnectorManager? _connectorManager;
        private bool _dataUpdated;
        private NotificationReciever? _notificationReciever;
        private Watermark? _lastWatermark;

        public string TestName => testName;

        /// <summary>
        /// When set, join chains are run as multi joins with at most this many inputs each.
        /// </summary>
        public int? MultiJoinMaxInputs { get; set; }

        /// <summary>
        /// When set, the stream's late materialization mode, over the environment's.
        /// </summary>
        public LateMaterializationMode? LateMaterialization { get; set; }

        // What the planner decided when the stream was built
        internal Core.Engine.LateMaterialization.LateMaterializationReport? LateMaterializationReport { get; private set; }

        public int MultiJoinGroupsMarked { get; private set; }

        /// <summary>
        /// The version of the stream is the hash of its plan, set before StartStream.
        /// </summary>
        public bool VersionFromPlanHash { get; set; }

        public bool CheckPlanRoundTrip { get; set; } = true;

        public string StreamName => testName.Replace("/", "_");

        public IReadOnlyList<User> Users => generator.Users;

        public IReadOnlyList<Order> Orders => generator.Orders;

        public IReadOnlyList<Company> Companies => generator.Companies;

        public IReadOnlyList<Project> Projects => generator.Projects;

        public IReadOnlyList<ProjectMember> ProjectMembers => generator.ProjectMembers;

        public IReadOnlyList<Entities.GraphNode> GraphNodes => generator.GraphNodes;

        public IReadOnlyList<Security> Securities => generator.Securities;

        public IReadOnlyList<DailyMarket> DailyMarkets => generator.DailyMarkets;

        public IFunctionsRegister FunctionsRegister => flowtideBuilder.FunctionsRegister;

        public ISqlFunctionRegister SqlFunctionRegister => sqlPlanBuilder.FunctionRegister;

        public SqlPlanBuilder SqlPlanBuilder => sqlPlanBuilder;

        public int CachePageCount { get; set; } = 100_000;

        /// <summary>
        /// The floor the cache is never evicted below. Set to 0 to let the cache empty completely.
        /// </summary>
        public int MinCachePageCount { get; set; } = 1000;

        public Storage.Tree.Diagnostics.TreeDiagnosticsRecorder? TreeDiagnostics { get; set; }

        /// <summary>
        /// Enables the stream option that takes a checkpoint right after initial data, which
        /// installs a checkpoint placeholder during startup. Set before starting the stream.
        /// </summary>
        public bool WaitForCheckpointAfterInitialData { get; set; }

        /// <summary>
        /// Delays every source's initial data send by this amount, keeping the stream in its
        /// starting phase so a test can act while startup is still in progress. Set before
        /// starting the stream.
        /// </summary>
        public TimeSpan? InitialDataDelay { get; set; }

        /// <summary>
        /// Overrides the mock source's batch flush size. Set before starting the stream.
        /// </summary>
        public int? SourceBatchSize { get; set; }

        /// <summary>
        /// Asked on every source initialization attempt, true makes it throw. Set before starting the stream.
        /// </summary>
        public Func<bool>? FailSourceInitializeWhen { get; set; }

        /// <summary>
        /// Asked on every source initialization attempt, true makes it await a rollback of its own stream. Set before starting the stream.
        /// </summary>
        public Func<bool>? RollbackSourceInitializeWhen { get; set; }

        /// <summary>
        /// Called with the rollback version whenever a source gets OnFailure. Set before starting the stream.
        /// </summary>
        public Action<long>? SourceOnFailure { get; set; }

        /// <summary>
        /// Also sends the stream's logs to this provider. Set before starting the stream.
        /// </summary>
        public void AddLoggerProvider(ILoggerProvider provider)
        {
            _addedLoggerProviders.Add(provider);
            flowtideBuilder.WithLoggerFactory(new LoggerFactory(_addedLoggerProviders.Prepend(new DebugLoggerProvider())));
        }

        /// <summary>
        /// Also notifies this listener of state changes. Set before starting the stream.
        /// </summary>
        public void AddStateChangeListener(IStreamStateChangeListener listener)
        {
            flowtideBuilder.WithStateChangeListener(listener);
        }

        /// <summary>
        /// Sets the minimum time between checkpoint triggers. Set before starting the stream.
        /// </summary>
        public TimeSpan? MinimumTimeBetweenCheckpoints { get; set; }

        /// <summary>
        /// Sets the stop drain timeout, which also bounds a stop deferred behind an
        /// in-progress checkpoint. Set before starting the stream.
        /// </summary>
        public TimeSpan? StopDrainTimeout { get; set; }

        public int BPlusTreePageSizeBytes { get; set; } = 32 * 1024;

        /// <summary>
        /// Overrides the column store mode of the stream. Set before starting the stream.
        /// </summary>
        public bool? UseColumnStore { get; set; }

        /// <summary>
        /// Runs every dataflow task on this scheduler. Set before starting the stream.
        /// </summary>
        public TaskScheduler? TaskScheduler { get; set; }

        public Watermark? LastWatermark => _lastWatermark;

        public StreamStateValue State => _stream!.State;

        // A rising count means the stream restarts itself
        public int FailureNotificationCount => _notificationReciever == null ? 0 : Volatile.Read(ref _notificationReciever._failureNotifications);

        public FlowtideTestStream(string testName)
        {
            var streamName = testName.Replace("/", "_");
            _db = new Internal.MockDatabase();
            generator = new DatasetGenerator(_db);
            sqlPlanBuilder = new SqlPlanBuilder();
            flowtideBuilder = new FlowtideBuilder(streamName)
                .WithLoggerFactory(new LoggerFactory(new List<ILoggerProvider>() { new DebugLoggerProvider() }));
            this.testName = testName;
        }

        public void EnterDataWriteLock()
        {
            for (int i = 0; i < 10; i++)
            {
                _db.RwLock.Wait();
            }
        }

        // As EnterDataWriteLock, without blocking an async test
        public async Task EnterDataWriteLockAsync()
        {
            for (int i = 0; i < 10; i++)
            {
                await _db.RwLock.WaitAsync();
            }
        }

        public void ExitDataWriteLock()
        {
            for (int i = 0; i < 10; i++)
            {
                _db.RwLock.Release();
            }
        }

        public virtual void RegisterTableProviders(Action<SqlPlanBuilder> action)
        {
            action(sqlPlanBuilder);
        }

        public virtual void Generate(int count = 1000)
        {
            generator.Generate(count);
        }

        // Tests that need a change no generator makes
        internal MockDatabase MockDatabaseForTests => _db;

        public void GenerateUsers(int count = 1000)
        {
            generator.GenerateUsers(count);
        }

        public void GenerateOrders(int count = 1000)
        {
            generator.GenerateOrders(count);
        }

        public void GenerateCompanies(int count = 1)
        {
            generator.GenerateCompanies(count);
        }

        public void GenerateProjects(int count = 1000)
        {
            generator.GenerateProjects(count);
        }

        public void GenerateProjectMembers(int count = 1000)
        {
            generator.GenerateProjectMembers(count);
        }

        public void GenerateGraphNodes(int count = 1000)
        {
            generator.GenerateGraphNodes(count);
        }

        public void AddOrUpdateUser(User user)
        {
            generator.AddOrUpdateUser(user);
        }

        public void DeleteUser(User user)
        {
            generator.DeleteUser(user);
        }

        public void DeleteUsers(IReadOnlyCollection<User> users)
        {
            generator.DeleteUsers(users);
        }

        public void AddUsers(IReadOnlyCollection<User> users)
        {
            generator.AddUsers(users);
        }

        public void DeleteOrder(Order order)
        {
            generator.DeleteOrder(order);
        }

        public void DeleteProject(Project project)
        {
            generator.DeleteProject(project);
        }

        public void AddOrUpdateCompany(Company company)
        {
            generator.AddOrUpdateCompany(company);
        }

        public void AddOrUpdateOrder(Order order)
        {
            generator.AddOrUpdateOrder(order);
        }

        public void AddUser(User user)
        {
            generator.AddUser(user);
        }

        public void AddOrder(Order order)
        {
            generator.AddOrder(order);
        }

        public void AddProjectMembers(params ProjectMember[] projectMembers)
        {
            generator.AddProjectMembers(projectMembers);
        }

        public void AddProjects(params Project[] projects)
        {
            generator.AddProjects(projects);
        }

        public void AddOrUpdateProject(Project project)
        {
            generator.AddOrUpdateProject(project);
        }

        public void AddOrUpdateProjectMember(ProjectMember projectMember)
        {
            generator.AddOrUpdateProjectMember(projectMember);
        }

        public void AddOrUpdateGraphNode(Entities.GraphNode graphNode)
        {
            generator.AddOrUpdateGraphNode(graphNode);
        }

        public void DeleteGraphNode(Entities.GraphNode graphNode)
        {
            generator.DeleteGraphNode(graphNode);
        }

        public void GenerateTpcDi(int securityCount, int dailyMarketDays)
        {
            generator.GenerateTpcDi(securityCount, dailyMarketDays);
        }

        public void GenerateDailyMarkets(int dailyMarketDays)
        {
            generator.GenerateDailyMarkets(dailyMarketDays);
        }


        [MemberNotNull(nameof(_connectorManager))]
        public void SetupConnectorManager()
        {
            if (_connectorManager == null)
            {
                _connectorManager = new ConnectorManager();
                AddReadResolvers(_connectorManager);
                AddWriteResolvers(_connectorManager);
            }
        }

        public Task CreateStream(
            string sql,
            int parallelism = 1,
            StateSerializeOptions? stateSerializeOptions = default,
            TimeSpan? timestampInterval = default,
            int pageSize = 1024,
            bool ignoreSameDataCheck = false,
            ICheckFailureListener? checkFailureListener = default,
            PlanOptimizerSettings? planOptimizerSettings = default,
            string? version = default,
            DistributedOptions? distributedOptions = default,
            ICheckStatusListener? checkStatusListener = default)
        {
            if (stateSerializeOptions == null)
            {
                stateSerializeOptions = new StateSerializeOptions();
            }

            if (timestampInterval == null)
            {
                timestampInterval = TimeSpan.FromSeconds(1);
            }

            SetupConnectorManager();
            foreach (var tableProvider in _connectorManager.GetTableProviders())
            {
                sqlPlanBuilder.AddTableProvider(tableProvider);
            }
            sqlPlanBuilder.AddTableProvider(new DatasetTableProvider(_db));

            sqlPlanBuilder.Sql(sql);
            var plan = sqlPlanBuilder.GetPlan();




#if DEBUG_WRITE

            var loggerFactory = LoggerFactory.Create(b =>
            {
                var logger = new LoggerConfiguration()
                    .MinimumLevel.Debug()
                    .WriteTo.File($"debugwrite/{testName.Replace("/", "_")}.log")
                    .CreateLogger();
                b.AddSerilog(logger);
                b.AddDebug();
                // This factory replaces the one AddLoggerProvider set, keep its providers at every level.
                foreach (var provider in _addedLoggerProviders)
                {
                    b.AddProvider(provider);
                }
                b.SetMinimumLevel(LogLevel.Trace);
            });
#endif

            _persistentStorage = CreatePersistentStorage(testName, ignoreSameDataCheck);
            _notificationReciever = new NotificationReciever(CheckpointComplete)
            {
                ExpectedFailure = e => ExpectedFailure?.Invoke(e) == true
            };

            // A stream says how many inputs a multi join may take, or the environment does for the whole suite
            int? multiJoinMaxInputs = MultiJoinMaxInputs;
            if (multiJoinMaxInputs == null && int.TryParse(Environment.GetEnvironmentVariable("FLOWTIDE_TEST_MULTIJOIN"), out var fromEnvironment))
            {
                multiJoinMaxInputs = fromEnvironment;
            }
            if (multiJoinMaxInputs != null)
            {
                planOptimizerSettings ??= new Core.Optimizer.PlanOptimizerSettings();
                // Zero keeps a stream on ordinary joins whatever the environment says
                planOptimizerSettings.MultiJoin = multiJoinMaxInputs.Value > 0;
                if (multiJoinMaxInputs.Value > 0)
                {
                    planOptimizerSettings.MultiJoinMaxInputs = multiJoinMaxInputs.Value;
                }
            }

            plan = Core.Optimizer.PlanOptimizer.Optimize(plan, planOptimizerSettings);
            if (CheckPlanRoundTrip)
            {
                // Orleans sends plans as text, so every plan must survive that
                PlanRoundTrip.AssertSurvives(plan);
            }
            MultiJoinGroupsMarked = Core.Operators.Join.MultiJoin.MultiJoinMarker.Count(plan);

            // Test harness only: collects which joins of the suite's plans a multi join would take
            var multiJoinReportFile = Environment.GetEnvironmentVariable("FLOWTIDE_TEST_MULTIJOIN_REPORT");
            if (!string.IsNullOrEmpty(multiJoinReportFile))
            {
                var report = Core.Operators.Join.MultiJoin.MultiJoinReport.Create(plan, 5);
                lock (typeof(FlowtideTestStream))
                {
                    File.AppendAllText(multiJoinReportFile, "=== plan" + Environment.NewLine + report + Environment.NewLine);
                }
            }

            var emitValidationVisitor = new EmitLengthValidatorVisitor();
            foreach (var relation in plan.Relations)
            {
                emitValidationVisitor.Visit(relation, default!);
            }

            flowtideBuilder
                .AddPlan(plan, false, planOptimizerSettings)
                .SetParallelism(parallelism)
#if DEBUG_WRITE
                .WithLoggerFactory(loggerFactory)
#endif
                .AddConnectorManager(_connectorManager)
                .WithCheckpointListener(_notificationReciever)
                .WithStateChangeListener(_notificationReciever)
                .WithFailureListener(_notificationReciever)
                .SetGetTimestampUpdateInterval(timestampInterval.Value)
                .WithStateOptions(new Storage.StateManager.StateManagerOptions()
                {
                    CachePageCount = CachePageCount,
                    MinCachePageCount = MinCachePageCount,
                    SerializeOptions = stateSerializeOptions,
                    PersistentStorage = _persistentStorage,
                    DefaultBPlusTreePageSize = pageSize,
                    DefaultBPlusTreePageSizeBytes = BPlusTreePageSizeBytes,
                    TreeDiagnostics = TreeDiagnostics,
                    TemporaryStorageOptions = new Storage.FileCacheOptions()
                    {
                        DirectoryPath = $"./data/tempFiles/{testName}/tmp"
                    }
                });

            if (!string.IsNullOrWhiteSpace(version))
            {
                flowtideBuilder.SetVersion(version);
            }
            if (VersionFromPlanHash)
            {
                flowtideBuilder.SetVersionParts(new (string?, bool?)[] { (null, true) });
            }

            if (UseColumnStore.HasValue)
            {
                flowtideBuilder.ColumnStore(UseColumnStore.Value);
            }

            // The environment sets the mode for the whole suite
            if (LateMaterialization != null)
            {
                flowtideBuilder.SetLateMaterialization(LateMaterialization.Value);
            }
            else
            {
                flowtideBuilder.WithSuiteLateMaterialization();
            }

            if (TaskScheduler != null)
            {
                flowtideBuilder.SetTaskScheduler(TaskScheduler);
            }

            if (distributedOptions != null)
            {
                flowtideBuilder.SetDistributedOptions(distributedOptions);
            }

            if (checkFailureListener != null)
            {
                flowtideBuilder.WithCheckFailureListener(checkFailureListener);
            }

            if (checkStatusListener != null)
            {
                flowtideBuilder.WithCheckStatusListener(checkStatusListener);
            }

            if (WaitForCheckpointAfterInitialData)
            {
                flowtideBuilder.WaitForCheckpointAfterInitialData(true);
            }

            if (MinimumTimeBetweenCheckpoints.HasValue)
            {
                flowtideBuilder.SetMinimumTimeBetweenCheckpoint(MinimumTimeBetweenCheckpoints.Value);
            }

            // Per stream, never a mutated process wide default.
            flowtideBuilder.SetStopDrainTimeout(StopDrainTimeout ?? FastEngineTimings.StopDrainTimeout);

            var stream = flowtideBuilder.Build();
            LateMaterializationReport = flowtideBuilder.LateMaterializationReport;
            _stream = stream;
            return Task.CompletedTask;
        }

        public async Task StartStream(
            string sql,
            int parallelism = 1,
            StateSerializeOptions? stateSerializeOptions = default,
            TimeSpan? timestampInterval = default,
            int pageSize = 1024,
            bool ignoreSameDataCheck = false,
            ICheckFailureListener? checkFailureListener = default,
            PlanOptimizerSettings? planOptimizerSettings = default,
            string? version = default,
            DistributedOptions? distributedOptions = default,
            ICheckStatusListener? checkStatusListener = default)
        {
            await CreateStream(sql, parallelism, stateSerializeOptions, timestampInterval, pageSize, ignoreSameDataCheck, checkFailureListener, planOptimizerSettings, version, distributedOptions, checkStatusListener);
            await _stream!.StartAsync();
        }

        protected virtual IPersistentStorage CreatePersistentStorage(string testName, bool ignoreSameDataCheck)
        {
            return new ReservoirPersistentStorage(new Storage.Persistence.Reservoir.ReservoirStorageOptions() { FileProvider = new MemoryFileProvider()});
        }

        protected virtual void OnDataUpdate(EventBatchData actualData)
        {
            lock (_lock)
            {
                if (_actualData != actualData)
                {
                    if (!_actualDataHandedOut)
                    {
                        _actualData?.Dispose();
                    }
                    _actualData = actualData;
                    _actualDataHandedOut = false;
                }
                _dataUpdated = true;
                _publishedWatermark = _lastWatermark;
                _runsAtPublish = RunningCount;
            }
        }

        private Watermark? _publishedWatermark;
        private int _runsAtPublish;

        private int RunningCount => _notificationReciever == null ? 0 : Volatile.Read(ref _notificationReciever._runningNotifications);

        // A stream that failed has not come back until it has reached running again
        private bool HasRecovered => _notificationReciever == null || Volatile.Read(ref _notificationReciever._failuresAtRunning) == FailureNotificationCount;

        /// <summary>
        /// The offsets the sink last published and the ones the source tables are at, for a failure message.
        /// </summary>
        public string DescribePublishedOffsets()
        {
            Watermark? watermark;
            lock (_lock)
            {
                watermark = _publishedWatermark;
            }
            string published = watermark == null ? "nothing" : string.Join(", ", watermark.Watermarks.Select(x => x.Key + "=" + (x.Value is LongWatermarkValue offset ? offset.Value.ToString() : "unknown")));
            return $"published {published}; tables {string.Join(", ", _db.Tables.Select(x => $"{x.Key}={x.Value.CurrentOffset}"))}";
        }

        /// <summary>
        /// True when the rows the sink last published include every change made to the source tables so far.
        /// </summary>
        public bool PublishedDataIsCurrent()
        {
            Watermark? watermark;
            int runsAtPublish;
            lock (_lock)
            {
                watermark = _publishedWatermark;
                runsAtPublish = _runsAtPublish;
            }
            // Rows the sink of a failed run still published say nothing about the stream that comes back:
            // they count only when published in the run the stream is in now, and that run began after the last failure
            if (watermark == null || !HasRecovered || runsAtPublish != RunningCount)
            {
                return false;
            }
            foreach (var entry in watermark.Watermarks)
            {
                if (entry.Value is not LongWatermarkValue offset || !_db.Tables.TryGetValue(entry.Key, out var table) || offset.Value < table.CurrentOffset)
                {
                    return false;
                }
            }
            return true;
        }

        private int _changeRowsReceived;

        /// <summary>
        /// Rows sent to the sink, not the state.
        /// </summary>
        public int ChangeRowsReceived
        {
            get
            {
                lock (_lock)
                {
                    return _changeRowsReceived;
                }
            }
        }

        public void ResetChangeRowsReceived()
        {
            lock (_lock)
            {
                _changeRowsReceived = 0;
            }
        }

        private void OnChangeRowsReceived(int count)
        {
            lock (_lock)
            {
                _changeRowsReceived += count;
            }
        }

        private bool _waitForUpdateDoesNotRequireDataChange = false;

        public void WaitForUpdateDoesNotRequireDataChange(bool enabled = true)
        {
            _waitForUpdateDoesNotRequireDataChange = enabled;
        }

        private void CheckpointComplete()
        {
            lock (_lock)
            {
                if (_dataUpdated || _waitForUpdateDoesNotRequireDataChange)
                {
                    updateCounter++;
                }
                _dataUpdated = false;
            }
        }

        /// <summary>
        /// Simulate a crash on the stream, waits until the stream has failed.
        /// </summary>
        /// <returns></returns>
        public async Task Crash()
        {
            Debug.Assert(_notificationReciever != null);
            int failuresBefore = Volatile.Read(ref _notificationReciever._failureNotifications);
            lock (_lock)
            {
                // What was published before the crash says nothing about the stream that comes back
                _publishedWatermark = null;
            }
            await _stream!.CallTrigger("crash", default);

            var scheduler = _stream.Scheduler as DefaultStreamScheduler;
            while (Volatile.Read(ref _notificationReciever._failureNotifications) == failuresBefore)
            {
                await scheduler!.Tick();
                await Task.Delay(TimeSpan.FromMilliseconds(10));
                CheckForErrors();
            }
        }

        /// <summary>
        /// Fires the crash trigger without waiting for the stream to reach the failure
        /// state, so a test can control scheduler ticks around the crash itself.
        /// </summary>
        public Task FireCrashTrigger()
        {
            return _stream!.CallTrigger("crash", default);
        }

        public async Task StopMockIngressAutocompleteDependencies()
        {
            await _stream!.CallTrigger("ingress_no_autocomplete_dependencies", default);
        }

        public async Task MockIngressFailAndRollback(long restoreVersion)
        {
            await _stream!.CallTrigger("ingress_fail_and_rollback", restoreVersion);
        }

        public async Task MockIngressSetDependenciesDone()
        {
            await _stream!.CallTrigger("ingress_dependencies_done", default);
        }

        public async Task HealthyFor(TimeSpan time)
        {
            Debug.Assert(_stream != null);
            var graph = _stream.GetDiagnosticsGraph();
            var scheduler = _stream.Scheduler as DefaultStreamScheduler;

            Stopwatch stopwatch = new Stopwatch();
            stopwatch.Start();
            while (_stream.State == StreamStateValue.Running && graph.State != StreamStateValue.Failure)
            {
                if (stopwatch.Elapsed.CompareTo(time) > 0)
                {
                    break;
                }
                graph = _stream.GetDiagnosticsGraph();
                await scheduler!.Tick();
                await Task.Delay(TimeSpan.FromMilliseconds(10));
                CheckForErrors();
            }
            if (graph.State != StreamStateValue.Running || graph.State != StreamStateValue.Running)
            {
                Assert.Fail("Stream failed");
            }
        }

        public void EgressCrashOnCheckpoint(int times)
        {
            _egressCrashOnCheckpointCount = times;
        }

        public async Task SchedulerTick()
        {
            if (_stream == null)
            {
                throw new InvalidOperationException("Stream must be started first.");
            }
            var scheduler = _stream.Scheduler as DefaultStreamScheduler;
            await scheduler!.Tick();
            CheckForErrors();
        }

        /// <summary>
        /// When true, stream failures without an exception do not fail the test.
        /// Used by tests that expect a fail and recover, for example distributed tests
        /// where substreams recover to a common checkpoint version.
        /// </summary>
        public bool AllowFailureAndRecover { get; set; }

        /// <summary>
        /// When set, stream failures with an exception it returns true for do not fail the test.
        /// </summary>
        public Func<Exception, bool>? ExpectedFailure { get; set; }

        private void CheckForErrors()
        {
            if (_notificationReciever != null && Volatile.Read(ref _notificationReciever._error))
            {
                var exception = Volatile.Read(ref _notificationReciever._exception);
                if (exception != null)
                {
                    throw exception;
                }
                else if (!AllowFailureAndRecover)
                {
                    throw new Exception("Unknown error occured in stream without exception");
                }
            }

        }

        public virtual async Task WaitForUpdate()
        {
            Debug.Assert(_stream != null);
            int currentCounter = waitCounter;

            var scheduler = _stream.Scheduler as DefaultStreamScheduler;
            while (updateCounter == currentCounter)
            {
                await scheduler!.Tick();
                await Task.Delay(10);
                CheckForErrors();
            }
            waitCounter = updateCounter;
        }

        /// <summary>
        /// Waits until the sink has published every change made to the source tables.
        /// </summary>
        public async Task WaitForCurrentData()
        {
            var watch = Stopwatch.StartNew();
            var sinceAsked = Stopwatch.StartNew();
            while (!CurrentDataCheckpointed())
            {
                Assert.True(watch.Elapsed < TimeSpan.FromSeconds(60), $"The changes did not reach the sink: {DescribePublishedOffsets()}");
                await SchedulerTick();
                await Task.Delay(10);
                if (sinceAsked.Elapsed > TimeSpan.FromMilliseconds(500))
                {
                    // A restarted source reports its offset only when it has changes
                    sinceAsked.Restart();
                    await Trigger("send_watermark");
                }
            }
        }

        // The sink publishes inside its checkpoint, the update counter moves when that checkpoint completes
        private bool CurrentDataCheckpointed()
        {
            lock (_lock)
            {
                if (_dataUpdated || !PublishedDataIsCurrent())
                {
                    return false;
                }
                waitCounter = updateCounter;
                return true;
            }
        }

        private bool _immutableSource = false;

        public void SourceImmutable()
        {
            _immutableSource = true;
        }

        protected virtual void AddReadResolvers(IConnectorManager connectorManger)
        {
            connectorManger.AddSource(new MockSourceFactory("*", _db, _immutableSource, InitialDataDelay, batchSize: SourceBatchSize, failInitializeWhen: FailSourceInitializeWhen, rollbackInitializeWhen: RollbackSourceInitializeWhen, onFailure: SourceOnFailure));
        }

        /// <summary>
        /// Makes the sinks DeleteAsync throw this many times, simulating a storage delete
        /// that fails transiently, or permanently when set above the delete retry budget.
        /// </summary>
        public int SinkDeleteFailCount { get; set; }

        private long _sinkLastCheckpointDone = -1;
        private long _sinkLastCompacted = -1;

        // Versions the sinks last saw in CheckpointDone and Compact.
        public long SinkLastCheckpointDoneVersion => Volatile.Read(ref _sinkLastCheckpointDone);

        public long SinkLastCompactedVersion => Volatile.Read(ref _sinkLastCompacted);

        protected virtual void AddWriteResolvers(IConnectorManager connectorManger)
        {
            connectorManger.AddSink(new MockSinkFactory(
                "*",
                OnDataUpdate,
                _egressCrashOnCheckpointCount,
                OnWatermark,
                deleteFailCount: SinkDeleteFailCount,
                onChangeRowsReceived: OnChangeRowsReceived,
                onCheckpointDone: version => Volatile.Write(ref _sinkLastCheckpointDone, version),
                onCompact: version => Volatile.Write(ref _sinkLastCompacted, version)));
        }

        protected virtual void OnWatermark(Watermark watermark)
        {
            _lastWatermark = watermark;
        }

        public void AssertCurrentDataEqual<T>(IEnumerable<T> data)
        {
            using var expectedBatch = BatchConverter.ConvertToBatchSorted(data, GlobalMemoryManager.Instance);
            // The next publish disposes the batch, so it waits for the compare
            lock (_lock)
            {
                EventBatchAssertion.Equal(expectedBatch, _actualData!);
            }
        }

        public EventBatchData GetActualRowsAsVectors()
        {
            lock (_lock)
            {
                Assert.NotNull(_actualData);
                _actualDataHandedOut = true;
                return _actualData;
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (_stream != null)
            {
                await _stream.DisposeAsync();
            }
            if (_persistentStorage != null)
            {
                _persistentStorage.Dispose();
            }
        }

        public async Task Trigger(string triggerName, object? state = default)
        {
            await _stream!.CallTrigger(triggerName, state);
        }

        public StreamGraph GetDiagnosticsGraph()
        {
            return _stream!.GetDiagnosticsGraph();
        }

        public void Pause()
        {
            _stream!.Pause();
        }

        public void Resume()
        {
            _stream!.Resume();
        }

        public Task StopStream()
        {
            return _stream!.StopAsync();
        }

        /// <summary>
        /// Injects a failure as if a block had faulted, so a test can drive the failure
        /// paths at a precise moment, for example while a state manager write is held in
        /// flight by a test hook.
        /// </summary>
        public Task InjectFailure(Exception exception)
        {
            return _stream!.InjectFailureForTests(exception);
        }

        /// <summary>
        /// Delivers an egress checkpoint done into the stream as if an egress vertex fired it,
        /// so a test can reproduce a spurious or stale acknowledgement arriving at a precise
        /// moment.
        /// </summary>
        public void InjectEgressCheckpointDone(string operatorName, ILockingEvent? lockingEvent)
        {
            _stream!.InjectEgressCheckpointDoneForTests(operatorName, lockingEvent);
        }

        public void TryScheduleCheckpoint(TimeSpan t)
        {
            _stream!.TryScheduleCheckpoint(t);
        }

        public Task TriggerCheckpoint()
        {
            return _stream!.TriggerCheckpoint();
        }

        public Task WaitForCheckpointsToSettle()
        {
            return CheckpointSettle.WaitForCheckpointsToSettle(_stream!);
        }

        public Task StartStream()
        {
            return _stream!.StartAsync();
        }

        public Task DeleteStream()
        {
            return _stream!.DeleteAsync();
        }
    }
}
