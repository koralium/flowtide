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

using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>Immutable outer-join nullable mask and dependency-aware processing order.</summary>
    internal sealed class OuterInputPlan
    {
        public OuterInputPlan(bool[] nullableMask, int[] preferredOrder)
        {
            NullableMask = nullableMask;
            PreferredOrder = preferredOrder;
            bool anyNullable = false;
            for (int i = 0; i < nullableMask.Length; i++)
            {
                if (nullableMask[i])
                {
                    anyNullable = true;
                    break;
                }
            }
            HasNullableInputs = anyNullable;
        }

        public bool[] NullableMask { get; }

        public int[] PreferredOrder { get; }

        public bool HasNullableInputs { get; }

        public bool IsNullable(int input) => NullableMask[input];

        public static OuterInputPlan ForMultiJoin(MultiJoinPlan plan)
        {
            int inputCount = plan.Inputs.Count;
            var nullableMask = new bool[inputCount];
            MarkOuterJoinNullableInputs(plan.Root, nullableMask);

            var rawOrder = new List<int>(inputCount);
            CollectRecursiveOrder(plan.Root, rawOrder);

            var preferred = new int[inputCount];
            int pos = 0;
            for (int i = 0; i < rawOrder.Count; i++)
            {
                int id = rawOrder[i];
                if (nullableMask[id])
                {
                    preferred[pos++] = id;
                }
            }
            for (int i = 0; i < rawOrder.Count; i++)
            {
                int id = rawOrder[i];
                if (!nullableMask[id])
                {
                    preferred[pos++] = id;
                }
            }
            return new OuterInputPlan(nullableMask, preferred);
        }

        public static OuterInputPlan ForMergeJoin(JoinType joinType)
        {
            return joinType switch
            {
                JoinType.Left or JoinType.LeftMark => new OuterInputPlan(new[] { false, true }, new[] { 1, 0 }),
                JoinType.Right => new OuterInputPlan(new[] { true, false }, new[] { 0, 1 }),
                JoinType.Outer => new OuterInputPlan(new[] { true, true }, new[] { 0, 1 }),
                _ => new OuterInputPlan(new[] { false, false }, new[] { 0, 1 })
            };
        }

        public static OuterInputPlan FromMask(bool[] nullableMask, int[]? preferredOrder = null)
        {
            if (preferredOrder != null)
            {
                return new OuterInputPlan((bool[])nullableMask.Clone(), (int[])preferredOrder.Clone());
            }
            var preferred = new int[nullableMask.Length];
            int pos = 0;
            for (int i = 0; i < nullableMask.Length; i++)
            {
                if (nullableMask[i])
                {
                    preferred[pos++] = i;
                }
            }
            for (int i = 0; i < nullableMask.Length; i++)
            {
                if (!nullableMask[i])
                {
                    preferred[pos++] = i;
                }
            }
            return new OuterInputPlan((bool[])nullableMask.Clone(), preferred);
        }

        public static bool HasAnyOuterJoin(MultiJoinPlan plan)
        {
            return HasAnyOuterNode(plan.Root);
        }

        public static bool IsOuterJoinType(JoinType joinType)
        {
            return joinType is JoinType.Left or JoinType.Right or JoinType.Outer or JoinType.LeftMark;
        }

        private static bool HasAnyOuterNode(MultiJoinNode node)
        {
            if (node.IsLeaf)
            {
                return false;
            }
            if (node.PadRight || node.PadLeft || node.IsMark)
            {
                return true;
            }
            return (node.Left != null && HasAnyOuterNode(node.Left)) ||
                   (node.Right != null && HasAnyOuterNode(node.Right));
        }

        private static void MarkOuterJoinNullableInputs(MultiJoinNode node, bool[] nullableInputs)
        {
            if (node.IsLeaf)
            {
                return;
            }
            if ((node.PadRight || node.IsMark) && node.Right != null)
            {
                var leaves = node.Right.Leaves;
                for (int i = 0; i < leaves.Count; i++)
                {
                    nullableInputs[leaves[i]] = true;
                }
            }
            if (node.PadLeft && node.Left != null)
            {
                var leaves = node.Left.Leaves;
                for (int i = 0; i < leaves.Count; i++)
                {
                    nullableInputs[leaves[i]] = true;
                }
            }
            if (node.Left != null)
            {
                MarkOuterJoinNullableInputs(node.Left, nullableInputs);
            }
            if (node.Right != null)
            {
                MarkOuterJoinNullableInputs(node.Right, nullableInputs);
            }
        }

        private static void CollectRecursiveOrder(MultiJoinNode node, List<int> order)
        {
            if (node.IsLeaf)
            {
                order.Add(node.Leaf);
                return;
            }
            bool rightNullable = node.PadRight || node.IsMark;
            bool leftNullable = node.PadLeft;
            if (rightNullable && !leftNullable)
            {
                CollectRecursiveOrder(node.Right!, order);
                CollectRecursiveOrder(node.Left!, order);
            }
            else if (leftNullable && !rightNullable)
            {
                CollectRecursiveOrder(node.Left!, order);
                CollectRecursiveOrder(node.Right!, order);
            }
            else
            {
                CollectRecursiveOrder(node.Left!, order);
                CollectRecursiveOrder(node.Right!, order);
            }
        }
    }
}
