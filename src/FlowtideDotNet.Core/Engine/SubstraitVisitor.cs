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

using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Exceptions;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Operators.Aggregate;
using FlowtideDotNet.Core.Operators.Aggregate.Column;
using FlowtideDotNet.Core.Operators.Buffer;
using FlowtideDotNet.Core.Operators.Check;
using FlowtideDotNet.Core.Operators.Filter;
using FlowtideDotNet.Core.Operators.Iteration;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.Join.NestedLoopJoin;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Core.Operators.Partition;
using FlowtideDotNet.Core.Operators.Project;
using FlowtideDotNet.Core.Operators.Set;
using FlowtideDotNet.Core.Operators.TableFunction;
using FlowtideDotNet.Core.Operators.TimestampProvider;
using FlowtideDotNet.Core.Operators.TopN;
using FlowtideDotNet.Core.Operators.VirtualTable;
using FlowtideDotNet.Core.Operators.Window;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using System.Threading.Tasks.Dataflow;
using FlowtideDotNet.Core.Operators.Exchange;
using FlowtideDotNet.Core.Operators.Aggregate.Bulk;
using Microsoft.Extensions.Logging;

namespace FlowtideDotNet.Core.Engine
{
    internal class SubstraitVisitor : RelationVisitor<IStreamVertex, ITargetBlock<IStreamEvent>?>
    {
        private class RelationTree
        {
            public RelationTree(ISourceBlock<IStreamEvent>? sourceBlock, IStreamVertex streamVertex)
            {
                SourceBlock = sourceBlock;
                StreamVertex = streamVertex;
            }

            public ISourceBlock<IStreamEvent>? SourceBlock { get; }

            public IStreamVertex StreamVertex { get; }
        }

        private readonly Plan plan;
        private readonly DataflowStreamBuilder dataflowStreamBuilder;
        private readonly IConnectorManager? connectorManager;
        private readonly IReadWriteFactory? readWriteFactory;
        private readonly FunctionsRegister functionsRegister;
        private readonly int parallelism;
        private readonly TimeSpan getTimestampInterval;
        private readonly bool _useColumnStore;
        private int _operatorId = 0;
        private readonly List<(CheckRelation Relation, IReadOnlyList<string> CheckIds)> _builtChecks = new List<(CheckRelation Relation, IReadOnlyList<string> CheckIds)>();
        private Dictionary<int, RelationTree> _doneRelations;
        private int _relationIndex;
        private int _loopPlanDepth;
        private HashSet<int>? _multiJoinLoopBodies;
        private Dictionary<string, ColumnIterationOperator> _iterationOperators = new Dictionary<string, ColumnIterationOperator>();
        private readonly TaskScheduler? _taskScheduler;
        private readonly DistributedOptions? _distributedOptions;
        private readonly int _queueSize;
        private readonly Dictionary<string, RowStoreHandle> _rowStoreHandles = new Dictionary<string, RowStoreHandle>();
        private readonly SubstreamCommunicationPointFactory _communicationPointFactory;

        private ExecutionDataflowBlockOptions DefaultBlockOptions
        {
            get
            {
                var options = new ExecutionDataflowBlockOptions()
                {
                    BoundedCapacity = _queueSize,
                    MaxDegreeOfParallelism = 1
                };
                if (_taskScheduler != null)
                {
                    options.TaskScheduler = _taskScheduler;
                }
                return options;
            }
        }

        public void BuildPlan()
        {
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                GetOrBuildRelation(i);
            }
            foreach (var handle in _rowStoreHandles.Values)
            {
                if (!handle.HasHost)
                {
                    throw new InvalidOperationException($"A fetch reads from row store '{handle.Name}', no relation of the plan hosts it.");
                }
            }
        }

        // One handle per store, for its host and fetches
        // Sized by the builder to what the cache can hold
        internal int RowStoreWriteQueuePages { get; set; } = 16;

        private RowStoreHandle GetRowStoreHandle(string name)
        {
            if (!_rowStoreHandles.TryGetValue(name, out var handle))
            {
                handle = new RowStoreHandle(name) { WriteQueuePages = RowStoreWriteQueuePages };
                _rowStoreHandles.Add(name, handle);
            }
            return handle;
        }

        private void AttachRowStore(IStreamVertex vertex, RowStoreDefinition rowStore, string relationName)
        {
            if (vertex is not IRowStoreHostVertex host)
            {
                throw new NotSupportedException($"{relationName} asks for row store '{rowStore.Name}', its operator '{vertex.GetType().Name}' cannot keep columns in a row store.");
            }
            var handle = GetRowStoreHandle(rowStore.Name);
            if (handle.HasHost)
            {
                throw new InvalidOperationException($"Row store '{rowStore.Name}' is hosted by more than one relation.");
            }
            handle.HasHost = true;
            host.AttachRowStoreHandle(handle);
        }

        // Every check relation built in this stream with the ids its operator reports, filled by BuildPlan.
        internal IReadOnlyList<(CheckRelation Relation, IReadOnlyList<string> CheckIds)> BuiltChecks => _builtChecks;

        private RelationTree GetOrBuildRelation(int index)
        {
            if (index >= plan.Relations.Count)
            {
                throw new NotSupportedException("Relation index is higher than the number of relations.");
            }
            if (_doneRelations.TryGetValue(index, out var tree))
            {
                return tree;
            }
            int relationBefore = _relationIndex;
            int loopDepthBefore = _loopPlanDepth;
            _relationIndex = index;
            _loopPlanDepth = 0;
            var block = Visit(plan.Relations[index], null);
            _relationIndex = relationBefore;
            _loopPlanDepth = loopDepthBefore;

            RelationTree? relationTree = null;
            if (block is ISourceBlock<IStreamEvent> sourceBlock)
            {
                relationTree = new RelationTree(sourceBlock, block);
                _doneRelations.Add(index, relationTree);
            }
            else
            {
                relationTree = new RelationTree(null, block);
                _doneRelations.Add(index, relationTree);
            }
            return relationTree;
        }

        public SubstraitVisitor(
            Plan plan,
            DataflowStreamBuilder dataflowStreamBuilder,
            IConnectorManager? connectorManager,
            IReadWriteFactory? readWriteFactory,
            int queueSize,
            FunctionsRegister functionsRegister,
            int parallelism,
            TimeSpan getTimestampInterval,
            bool useColumnStore,
            ILoggerFactory? loggerFactory,
            TaskScheduler? taskScheduler = default,
            DistributedOptions? distributedOptions = default)
        {
            this.plan = plan;
            this.dataflowStreamBuilder = dataflowStreamBuilder;
            this.connectorManager = connectorManager;
            this.readWriteFactory = readWriteFactory;
            this.functionsRegister = functionsRegister;
            this.parallelism = parallelism;
            this.getTimestampInterval = getTimestampInterval;
            _useColumnStore = useColumnStore;
            _queueSize = queueSize;
            _taskScheduler = taskScheduler;
            _distributedOptions = distributedOptions;
            _doneRelations = new Dictionary<int, RelationTree>();
            if (distributedOptions != null && distributedOptions.CommunicationHandlerFactory != null)
            {
                // From the full plan, the blocks built below only show this substream's part.
                var group = SubstreamGroupResolver.Resolve(plan, distributedOptions.SubstreamName);
                if (group.GroupSize > 1)
                {
                    dataflowStreamBuilder.RequireDistributedCheckpointRecovery();
                }
                _communicationPointFactory = new SubstreamCommunicationPointFactory(loggerFactory, distributedOptions.SubstreamName, distributedOptions.CommunicationHandlerFactory, distributedOptions.AnnounceCleanHandoff, group);
            }
            else
            {
                // Factory without a communication handler, it throws a descriptive error
                // if a communication point is requested without distributed options.
                _communicationPointFactory = new SubstreamCommunicationPointFactory(loggerFactory);
            }
        }

        //private ExecutionDataflowBlockOptions CreateBlockOptions()
        //{
        //    var options = new ExecutionDataflowBlockOptions()
        //    {
        //        BoundedCapacity = _queueSize,
        //        MaxDegreeOfParallelism = 1
        //    };
        //    if (taskScheduler != null)
        //    {
        //        options.TaskScheduler = taskScheduler;
        //    }
        //}

        public override IStreamVertex VisitFilterRelation(FilterRelation filterRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            UnaryVertex<StreamEventBatch>? op;

            if (_useColumnStore)
            {
                op = new ColumnFilterOperator(filterRelation, functionsRegister, DefaultBlockOptions);
            }
            else
            {
                op = new FilterOperator(filterRelation, functionsRegister, DefaultBlockOptions);
            }

            if (state != null)
            {
                op.LinkTo(state);
            }

            filterRelation.Input.Accept(this, op);
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitProjectRelation(ProjectRelation projectRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;

            UnaryVertex<StreamEventBatch>? op;

            if (_useColumnStore)
            {
                op = new ColumnProjectOperator(projectRelation, functionsRegister, DefaultBlockOptions);
            }
            else
            {
                op = new ProjectOperator(projectRelation, functionsRegister, DefaultBlockOptions);
            }

            if (state != null)
            {
                op.LinkTo(state);
            }

            projectRelation.Input.Accept(this, op);
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitAggregateRelation(AggregateRelation aggregateRelation, ITargetBlock<IStreamEvent>? state)
        {
            if (aggregateRelation.Groupings != null && aggregateRelation.Groupings.Count == 1 && parallelism > 1)
            {

                var partitionOperatorId = _operatorId++;
                var partitionOperator = new PartitionOperator(new PartitionOperatorOptions(aggregateRelation.Groupings[0].GroupingExpressions), functionsRegister, parallelism, DefaultBlockOptions);
                dataflowStreamBuilder.AddPropagatorBlock(partitionOperatorId.ToString(), partitionOperator);

                var partitionCombinerId = _operatorId++;
                var partitionCombiner = new PartitionedOutputVertex<StreamEventBatch>(parallelism, DefaultBlockOptions);
                dataflowStreamBuilder.AddPropagatorBlock(partitionCombinerId.ToString(), partitionCombiner);

                for (int i = 0; i < parallelism; i++)
                {
                    var aggregateOperatorId = _operatorId++;
                    var aggregateOperator = new AggregateOperator(aggregateRelation, functionsRegister, DefaultBlockOptions);
                    // Link partition output to the aggregate operator
                    partitionOperator.Sources[i].LinkTo(aggregateOperator);
                    dataflowStreamBuilder.AddPropagatorBlock(aggregateOperatorId.ToString(), aggregateOperator);

                    // Link aggregate output to the combiner
                    aggregateOperator.LinkTo(partitionCombiner.Targets[i]);
                }
                if (state != null)
                {
                    partitionCombiner.LinkTo(state);
                }
                aggregateRelation.Input.Accept(this, partitionOperator);
                return partitionOperator;
            }
            else
            {
                var id = _operatorId++;

                UnaryVertex<StreamEventBatch>? op;
                if (_useColumnStore)
                {
                    op = new BulkAggregateOperator(aggregateRelation, functionsRegister, DefaultBlockOptions);
                }
                else
                {
                    op = new AggregateOperator(aggregateRelation, functionsRegister, DefaultBlockOptions);
                }

                if (state != null)
                {
                    op.LinkTo(state);
                }

                aggregateRelation.Input.Accept(this, op);
                dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
                return op;
            }
        }

        public override IStreamVertex VisitMergeJoinRelation(MergeJoinRelation mergeJoinRelation, ITargetBlock<IStreamEvent>? state)
        {
            if (mergeJoinRelation.MultiJoinGroup != null)
            {
                // The root of a marked group, the other joins of the group are consumed by it and never visited
                _multiJoinLoopBodies ??= Operators.Join.MultiJoin.MultiJoinLoopBodies.Find(plan);
                if (_loopPlanDepth > 0 || _multiJoinLoopBodies.Contains(_relationIndex))
                {
                    throw new NotSupportedException("A multi join cannot run inside a loop.");
                }
                if (!_useColumnStore)
                {
                    throw new NotSupportedException("A multi join needs the column store.");
                }
                var multiJoinPlan = Operators.Join.MultiJoin.MultiJoinPlanBuilder.Build(mergeJoinRelation);
                var multiJoinId = _operatorId++;
                var multiJoin = Operators.Join.MultiJoin.MultiJoinOperator.Create(multiJoinPlan, functionsRegister, DefaultBlockOptions);
                if (state != null)
                {
                    multiJoin.LinkTo(state);
                }
                for (int i = 0; i < multiJoinPlan.Inputs.Count; i++)
                {
                    multiJoinPlan.Inputs[i].Relation.Accept(this, multiJoin.Targets[i]);
                }
                dataflowStreamBuilder.AddPropagatorBlock(multiJoinId.ToString(), multiJoin);
                return multiJoin;
            }
            if (parallelism > 1)
            {
                var leftPartitionOperatorId = _operatorId++;
                var leftPartitionOperator = new PartitionOperator(new PartitionOperatorOptions(mergeJoinRelation.LeftKeys.ToList<Substrait.Expressions.Expression>()), functionsRegister, parallelism, DefaultBlockOptions);
                dataflowStreamBuilder.AddPropagatorBlock(leftPartitionOperatorId.ToString(), leftPartitionOperator);
                var rightPartitionOperatorId = _operatorId++;
                var rightPartitionOperator = new PartitionOperator(new PartitionOperatorOptions(mergeJoinRelation.RightKeys.Select(x =>
                {
                    if (x is DirectFieldReference direct && direct.ReferenceSegment is StructReferenceSegment structReference)
                    {
                        return new DirectFieldReference()
                        {
                            ReferenceSegment = new StructReferenceSegment()
                            {
                                Field = structReference.Field - mergeJoinRelation.Left.OutputLength,
                            }
                        };
                    }
                    return x;
                }).ToList<Substrait.Expressions.Expression>()), functionsRegister, parallelism, DefaultBlockOptions);
                dataflowStreamBuilder.AddPropagatorBlock(rightPartitionOperatorId.ToString(), rightPartitionOperator);

                var partitionCombinerId = _operatorId++;
                var partitionCombiner = new PartitionedOutputVertex<StreamEventBatch>(parallelism, DefaultBlockOptions);
                dataflowStreamBuilder.AddPropagatorBlock(partitionCombinerId.ToString(), partitionCombiner);

                for (int i = 0; i < parallelism; i++)
                {
                    var id = _operatorId++;
                    MultipleInputVertex<StreamEventBatch> op;
                    if (_useColumnStore)
                    {
                        op = ColumnBulkMergeJoin.Create(mergeJoinRelation, functionsRegister, DefaultBlockOptions);
                    }
                    else
                    {
                        op = new MergeJoinOperatorBase(mergeJoinRelation, functionsRegister, DefaultBlockOptions);
                    }
                    leftPartitionOperator.Sources[i].LinkTo(op.Targets[0]);
                    rightPartitionOperator.Sources[i].LinkTo(op.Targets[1]);
                    op.LinkTo(partitionCombiner.Targets[i]);
                    dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
                }

                if (state != null)
                {
                    partitionCombiner.LinkTo(state);
                }

                mergeJoinRelation.Left.Accept(this, leftPartitionOperator);
                mergeJoinRelation.Right.Accept(this, rightPartitionOperator);
                return partitionCombiner;
            }
            else
            {
                var id = _operatorId++;

                MultipleInputVertex<StreamEventBatch> op;
                if (_useColumnStore)
                {
                    op = ColumnBulkMergeJoin.Create(mergeJoinRelation, functionsRegister, DefaultBlockOptions);
                }
                else
                {
                    op = new MergeJoinOperatorBase(mergeJoinRelation, functionsRegister, DefaultBlockOptions);
                }

                if (state != null)
                {
                    op.LinkTo(state);
                }

                mergeJoinRelation.Left.Accept(this, op.Targets[0]);
                mergeJoinRelation.Right.Accept(this, op.Targets[1]);
                dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);

                return op;
            }
        }

        public override IStreamVertex VisitJoinRelation(JoinRelation joinRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;

            if (joinRelation.Type == JoinType.Left || joinRelation.Type == JoinType.Inner || joinRelation.Type == JoinType.Right || joinRelation.Type == JoinType.Outer || joinRelation.Type == JoinType.LeftMark)
            {
                //throw new NotSupportedException();
                var op = new BlockNestedJoinOperator(joinRelation, functionsRegister, DefaultBlockOptions);

                if (state != null)
                {
                    op.LinkTo(state, new DataflowLinkOptions()
                    {
                        PropagateCompletion = true
                    });
                }

                joinRelation.Left.Accept(this, op.Targets[0]);
                joinRelation.Right.Accept(this, op.Targets[1]);
                dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);

                return op;
            }
            else
            {
                throw new NotSupportedException("Join type is not yet supported");
            }
        }

        public override IStreamVertex VisitSetRelation(SetRelation setRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            var op = ColumnSetOperatorFactory.CreateColumnSetOperator(setRelation, DefaultBlockOptions); // new SetOperator(setRelation, DefaultBlockOptions);

            if (state != null)
            {
                op.LinkTo(state);
            }

            for (int i = 0; i < setRelation.Inputs.Count; i++)
            {
                setRelation.Inputs[i].Accept(this, op.Targets[i]);
            }
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
            return op;
        }

        private IStreamVertex VisitGetTimestampTable(ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            var op = new TimestampProviderOperator(TimeProvider.System, getTimestampInterval, DefaultBlockOptions);
            if (op is ISourceBlock<IStreamEvent> sourceBlock)
            {
                if (state != null)
                {
                    sourceBlock.LinkTo(state);
                }
            }
            else
            {
                throw new NotSupportedException("Read relation operator must implement ISourceBlock<IStreamEvent>");
            }
            dataflowStreamBuilder.AddIngressBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitReadRelation(ReadRelation readRelation, ITargetBlock<IStreamEvent>? state)
        {
            if (readRelation.NamedTable.DotSeperated == "__gettimestamp")
            {
                return VisitGetTimestampTable(state);
            }
            IStreamIngressVertex? op;
            ITargetBlock<IStreamEvent>? previousState;
            IStreamVertex? normalized = null;
            // TODO: Remove this if statement after readwritefactory is removed
            if (connectorManager != null)
            {
                var sourceFactory = connectorManager.GetSourceFactory(readRelation);
                op = sourceFactory.CreateSource(readRelation, functionsRegister, DefaultBlockOptions);
                previousState = state;
            }
            #region ReadwriteFactory obsolete
            else if (readWriteFactory != null)
            {
                var info = readWriteFactory.GetReadOperator(readRelation, functionsRegister, DefaultBlockOptions);

                previousState = state;
                if (info.NormalizationRelation != null)
                {
                    var normId = _operatorId++;
                    UnaryVertex<StreamEventBatch> normOp;
                    if (_useColumnStore)
                    {
                        normOp = new ColumnNormalizationOperator(info.NormalizationRelation, functionsRegister, DefaultBlockOptions);
                    }
                    else
                    {
                        normOp = new NormalizationOperator(info.NormalizationRelation, functionsRegister, DefaultBlockOptions);
                    }

                    if (state != null)
                    {
                        normOp.LinkTo(state);
                    }
                    previousState = normOp;
                    // A read that is referenced is read behind its normalization
                    normalized = normOp;
                    dataflowStreamBuilder.AddPropagatorBlock(normId.ToString(), normOp);
                }
                op = info.IngressVertex;
            }
            #endregion
            else
            {
                throw new InvalidOperationException("No ConnectorManager or ReadWriteFactory");
            }


            var id = _operatorId++;
            if (op is ISourceBlock<IStreamEvent> sourceBlock)
            {
                if (previousState != null)
                {
                    sourceBlock.LinkTo(previousState);
                }
            }
            else
            {
                throw new NotSupportedException("Read relation operator must implement ISourceBlock<IStreamEvent>");
            }
            if (readRelation.RowStore != null)
            {
                AttachRowStore(op, readRelation.RowStore, $"The read of '{readRelation.NamedTable.DotSeperated}'");
            }
            if (readRelation.ContentStore != null)
            {
                AttachRowStore(op, readRelation.ContentStore, $"The read of '{readRelation.NamedTable.DotSeperated}'");
            }
            dataflowStreamBuilder.AddIngressBlock(id.ToString(), op);
            return normalized ?? op;
        }

        public override IStreamVertex VisitWriteRelation(WriteRelation writeRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;

            IStreamEgressVertex? op = default;
            // Without a connector nothing declares the sink's keys
            bool fetchAtSink = false;
            if (connectorManager != null)
            {
                var sinkFactory = connectorManager.GetSinkFactory(writeRelation);
                // Asked only with a fetch below, keys may cost a lookup
                fetchAtSink = writeRelation.Input is FetchRequiredColumnsRelation && !writeRelation.EmitSet
                    && LateMaterialization.RowStoreRoles.FetchesAtSink(writeRelation, LateMaterialization.LateMaterializationPass.AskConnector(writeRelation.NamedObject.DotSeperated, () => sinkFactory.GetRowStoreFetchKeyColumns(writeRelation)));
                if (writeRelation.PrimaryKeyNames != null && !sinkFactory.SupportsPrimaryKeyDeclaration)
                {
                    throw new FlowtidePrimaryKeyDeclarationNotSupportedException(
                        $"The connector writing to '{writeRelation.NamedObject.DotSeperated}' cannot use primary keys declared in the plan. Remove the 'PRIMARY KEY' declaration from the insert statement, the connector would otherwise write the data with other primary keys than the declared ones.");
                }
                op = sinkFactory.CreateSink(writeRelation, functionsRegister, DefaultBlockOptions);
            }
            else if (readWriteFactory != null)
            {
                if (writeRelation.PrimaryKeyNames != null)
                {
                    throw new FlowtidePrimaryKeyDeclarationNotSupportedException(
                        $"Primary keys declared in the plan for '{writeRelation.NamedObject.DotSeperated}' are only supported by connectors registered in a connector manager. Remove the 'PRIMARY KEY' declaration from the insert statement or register the connector with a connector manager.");
                }
                op = readWriteFactory.GetWriteOperator(writeRelation, functionsRegister, DefaultBlockOptions);
            }
            else
            {
                throw new InvalidOperationException("No ConnectorManager or ReadWriteFactory");
            }

            if (op is ITargetBlock<IStreamEvent> target)
            {
                if (fetchAtSink && writeRelation.Input is FetchRequiredColumnsRelation fetch && op is IRowStoreFetchHostVertex fetchHost &&
                    fetchHost.TryAttachFetch(fetch, fetch.Fetches.Select(x => GetRowStoreHandle(x.StoreName)).ToList()))
                {
                    // The sink fetches at upload, the fetch's id stays unused
                    _operatorId++;
                    fetch.Input.Accept(this, target);
                }
                else
                {
                    writeRelation.Input.Accept(this, target);
                }
            }
            else
            {
                throw new NotSupportedException("Write operator must be an ITargetBlock<IStreamEvent>");
            }

            dataflowStreamBuilder.AddEgressBlock(id.ToString(), op);
            return op;
        }

        /// <summary>
        /// Handles reference relations in the DAG. It builds the relation if its not already created, and connects the output to the node
        /// that references it.
        /// </summary>
        /// <param name="referenceRelation"></param>
        /// <param name="state"></param>
        /// <returns></returns>
        public override IStreamVertex VisitReferenceRelation(ReferenceRelation referenceRelation, ITargetBlock<IStreamEvent>? state)
        {
            var relation = GetOrBuildRelation(referenceRelation.RelationId);

            if (state != null && relation.SourceBlock != null)
            {
                relation.SourceBlock.LinkTo(state);
            }

            return relation.StreamVertex;
        }

        public override IStreamVertex VisitNormalizationRelation(NormalizationRelation normalizationRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            UnaryVertex<StreamEventBatch> op;
            if (_useColumnStore)
            {
                op = new ColumnNormalizationOperator(normalizationRelation, functionsRegister, DefaultBlockOptions);
            }
            else
            {
                op = new NormalizationOperator(normalizationRelation, functionsRegister, DefaultBlockOptions);
            }

            if (state != null)
            {
                op.LinkTo(state);
            }

            if (normalizationRelation.RowStore != null)
            {
                AttachRowStore(op, normalizationRelation.RowStore, "A normalization");
            }
            normalizationRelation.Input.Accept(this, op);
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitVirtualTableReadRelation(VirtualTableReadRelation virtualTableReadRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            VirtualTableOperator op = new VirtualTableOperator(virtualTableReadRelation, functionsRegister, DefaultBlockOptions);

            if (state != null)
            {
                op.LinkTo(state);
            }
            dataflowStreamBuilder.AddIngressBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitRootRelation(RootRelation rootRelation, ITargetBlock<IStreamEvent>? state)
        {
            return Visit(rootRelation.Input, state);
        }

        public override IStreamVertex VisitIterationRelation(IterationRelation iterationRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            var op = new ColumnIterationOperator(iterationRelation, functionsRegister, DefaultBlockOptions);
            if (state != null)
            {
                op.EgressSource.LinkTo(state);
            }
            if (iterationRelation.Input == null)
            {
                var ingressId = _operatorId++;
                var readDummy = new IterationDummyRead(DefaultBlockOptions);
                readDummy.LinkTo(op.IngressTarget);
                dataflowStreamBuilder.AddIngressBlock(ingressId.ToString(), readDummy);
            }
            else
            {
                Visit(iterationRelation.Input, op.IngressTarget);
            }
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);

            // Name only lives inside its loop plan
            var iterationName = iterationRelation.IterationName;
            _iterationOperators.TryGetValue(iterationName, out var outerOp);
            _iterationOperators[iterationName] = op;
            _loopPlanDepth++;
            Visit(iterationRelation.LoopPlan, op.FeedbackTarget);
            _loopPlanDepth--;
            if (outerOp != null)
            {
                _iterationOperators[iterationName] = outerOp;
            }
            else
            {
                _iterationOperators.Remove(iterationName);
            }

            return (op.EgressSource as IStreamVertex)!;
        }

        public override IStreamVertex VisitIterationReferenceReadRelation(IterationReferenceReadRelation iterationReferenceReadRelation, ITargetBlock<IStreamEvent>? state)
        {
            if (_iterationOperators.TryGetValue(iterationReferenceReadRelation.IterationName, out var op))
            {
                if (state != null)
                {
                    op.LoopSource.LinkTo(state);
                }
                return op;
            }
            throw new InvalidOperationException($"Iteration operator {iterationReferenceReadRelation.IterationName} not found");
        }

        public override IStreamVertex VisitBufferRelation(BufferRelation bufferRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            var op = new BufferOperator(bufferRelation, DefaultBlockOptions);
            if (state != null)
            {
                op.LinkTo(state);
            }
            bufferRelation.Input.Accept(this, op);
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitFetchRequiredColumnsRelation(FetchRequiredColumnsRelation fetchRequiredColumnsRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            var handles = new List<RowStoreHandle>(fetchRequiredColumnsRelation.Fetches.Count);
            foreach (var fetch in fetchRequiredColumnsRelation.Fetches)
            {
                handles.Add(GetRowStoreHandle(fetch.StoreName));
            }
            var op = new FetchRequiredColumnsOperator(fetchRequiredColumnsRelation, handles, DefaultBlockOptions);
            if (state != null)
            {
                op.LinkTo(state);
            }
            fetchRequiredColumnsRelation.Input.Accept(this, op);
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitStoreDataColumnsRelation(StoreDataColumnsRelation storeDataColumnsRelation, ITargetBlock<IStreamEvent>? state)
        {
            if (storeDataColumnsRelation.RowStore == null)
            {
                throw new InvalidOperationException("A store data columns relation has no row store, the stream builder should have placed one or taken the relation out.");
            }
            var id = _operatorId++;
            var op = new StoreDataColumnsOperator(storeDataColumnsRelation, DefaultBlockOptions);
            if (state != null)
            {
                op.LinkTo(state);
            }
            AttachRowStore(op, storeDataColumnsRelation.RowStore, "A store data columns relation");
            storeDataColumnsRelation.Input.Accept(this, op);
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitTopNRelation(TopNRelation topNRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            var op = new TopNOperator(topNRelation, functionsRegister, DefaultBlockOptions);
            if (state != null)
            {
                op.LinkTo(state);
            }
            topNRelation.Input.Accept(this, op);
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitFetchRelation(FetchRelation fetchRelation, ITargetBlock<IStreamEvent>? state)
        {
            throw new NotSupportedException("Fetch operation (top or limit) is not supported without an order by");
        }

        public override IStreamVertex VisitCheckRelation(CheckRelation checkRelation, ITargetBlock<IStreamEvent>? state)
        {
            if (!_useColumnStore)
            {
                throw new NotSupportedException("Check functions are only supported with the column store.");
            }

            var id = _operatorId++;

            // Prefix keeps check ids unique across substreams
            var prefix = _distributedOptions != null ? $"{_distributedOptions.SubstreamName}/" : string.Empty;
            var checkIds = new string[checkRelation.Checks.Count];
            for (int i = 0; i < checkIds.Length; i++)
            {
                checkIds[i] = $"{prefix}{id}:{i}";
            }
            _builtChecks.Add((checkRelation, checkIds));

            var op = new ColumnCheckOperator(checkRelation, functionsRegister, dataflowStreamBuilder.StreamNotificationReceiver, checkIds, DefaultBlockOptions);
            if (state != null)
            {
                op.LinkTo(state);
            }
            checkRelation.Input.Accept(this, op);
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitTableFunctionRelation(TableFunctionRelation tableFunctionRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;

            if (tableFunctionRelation.Input == null)
            {
                // Used as a root for data such as in FROM func()
                var op = new TableFunctionReadOperator(tableFunctionRelation, functionsRegister, DefaultBlockOptions);
                if (state != null)
                {
                    op.LinkTo(state);
                }

                dataflowStreamBuilder.AddIngressBlock(id.ToString(), op);
                return op;
            }
            else
            {
                // Used in a join or similar
                var op = new TableFunctionJoinOperator(tableFunctionRelation, functionsRegister, DefaultBlockOptions);

                if (state != null)
                {
                    op.LinkTo(state);
                }

                tableFunctionRelation.Input.Accept(this, op);
                dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
                return op;
            }
        }

        public override IStreamVertex VisitConsistentPartitionWindowRelation(ConsistentPartitionWindowRelation consistentPartitionWindowRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            UnaryVertex<StreamEventBatch> op;
            if (_useColumnStore)
            {
                if (!Operators.Window.Bulk.BulkWindowOperator.TryCreate(consistentPartitionWindowRelation, functionsRegister, DefaultBlockOptions, out var bulkWindowOperator))
                {
                    if (consistentPartitionWindowRelation.WindowFunctions.Count == 0)
                    {
                        throw new NotSupportedException("The window relation contains no window functions.");
                    }
                    throw new NotSupportedException(
                        "The window relation contains a window function without a bulk window implementation " +
                        $"(functions: {string.Join(", ", consistentPartitionWindowRelation.WindowFunctions.Select(x => x.ExtensionName))}). " +
                        "Custom window functions must be registered with RegisterBulkWindowFunction.");
                }
                op = bulkWindowOperator;
            }
            else
            {
                op = new WindowOperator(consistentPartitionWindowRelation, functionsRegister, DefaultBlockOptions);
            }
            if (state != null)
            {
                op.LinkTo(state);
            }
            consistentPartitionWindowRelation.Input.Accept(this, op);
            dataflowStreamBuilder.AddPropagatorBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitExchangeRelation(ExchangeRelation exchangeRelation, ITargetBlock<IStreamEvent>? state)
        {
            var id = _operatorId++;
            var op = new ExchangeOperator(exchangeRelation, _communicationPointFactory, functionsRegister, DefaultBlockOptions);

            exchangeRelation.Input.Accept(this, op);
            dataflowStreamBuilder.AddEgressBlock(id.ToString(), op);
            return op;
        }

        /// <summary>
        /// Links exchange operators to their standard output, no special operator is required.
        /// It just links the partition output the the linking block.
        /// </summary>
        /// <param name="standardOutputExchangeReferenceRelation"></param>
        /// <param name="state"></param>
        /// <returns></returns>
        /// <exception cref="InvalidOperationException"></exception>
        public override IStreamVertex VisitStandardOutputExchangeReferenceRelation(StandardOutputExchangeReferenceRelation standardOutputExchangeReferenceRelation, ITargetBlock<IStreamEvent>? state)
        {
            // Fetch exchange 
            var relTree = GetOrBuildRelation(standardOutputExchangeReferenceRelation.RelationId);
            if (relTree.StreamVertex is ExchangeOperator exchangeOperator)
            {
                if (state != null)
                {
                    int sourceTargetId = 0;
                    for (int i = 0; i < exchangeOperator.exchangeRelation.Targets.Count && i < standardOutputExchangeReferenceRelation.TargetId; i++)
                    {
                        var target = exchangeOperator.exchangeRelation.Targets[i];
                        if (target.Type == ExchangeTargetType.StandardOutput)
                        {
                            sourceTargetId++;
                        }
                    }
                    exchangeOperator.Sources[sourceTargetId].LinkTo(state);
                }
                return exchangeOperator;
            }
            else
            {
                throw new InvalidOperationException("StandardOutputExchangeReferenceRelation must reference an ExchangeOperator");
            }
        }

        public override IStreamVertex VisitSubStreamRootRelation(SubStreamRootRelation subStreamRootRelation, ITargetBlock<IStreamEvent>? state)
        {
            if (_distributedOptions == null)
            {
                return Visit(subStreamRootRelation.Input, state);
            }
            else
            {
                if (_distributedOptions.SubstreamName == subStreamRootRelation.Name)
                {
                    return Visit(subStreamRootRelation.Input, state);
                }
                // Substream roots that belong to other substreams are not built in this stream
                return null!;
            }
        }

        public override IStreamVertex VisitPullExchangeReferenceRelation(PullExchangeReferenceRelation pullExchangeReferenceRelation, ITargetBlock<IStreamEvent>? state)
        {
            if(_distributedOptions == null)
            {
                throw new InvalidOperationException("PullExchangeReferenceRelation is not supported without DistributedOptions");
            }
            if (_distributedOptions.PullBucketExchangeReadFactory == null)
            {
                throw new InvalidOperationException("PullExchangeReferenceRelation is not supported without a PullBucketExchangeReadFactory in the DistributedOptions");
            }
            var op = _distributedOptions.PullBucketExchangeReadFactory.GetOperator(pullExchangeReferenceRelation, DefaultBlockOptions);
            var id = _operatorId++;
            if (state != null && op is ISourceBlock<IStreamEvent> sourceBlock)
            {
                sourceBlock.LinkTo(state);
            }
            dataflowStreamBuilder.AddIngressBlock(id.ToString(), op);
            return op;
        }

        public override IStreamVertex VisitSubstreamExchangeReferenceRelation(SubstreamExchangeReferenceRelation substreamExchangeReferenceRelation, ITargetBlock<IStreamEvent>? state)
        {
            if (_distributedOptions == null)
            {
                throw new InvalidOperationException("SubstreamExchangeReferenceRelation is not supported without DistributedOptions");
            }

            var comPoint = _communicationPointFactory.GetCommunicationPoint(substreamExchangeReferenceRelation.SubStreamName);
            var op = new SubstreamReadOperator(comPoint, substreamExchangeReferenceRelation, DefaultBlockOptions);
            var id = _operatorId++;
            if (state != null && op is ISourceBlock<IStreamEvent> sourceBlock)
            {
                sourceBlock.LinkTo(state);
            }
            dataflowStreamBuilder.AddIngressBlock(id.ToString(), op);
            return op;
        }
    }
}
