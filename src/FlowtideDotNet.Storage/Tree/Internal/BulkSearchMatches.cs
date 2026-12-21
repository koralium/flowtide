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

namespace FlowtideDotNet.Storage.Tree.Internal
{
    // Which matches a bulk search gives, a constant for the JIT
    internal interface IBulkSearchMatches
    {
        static abstract bool FirstOnly { get; }

        // True: a key stops at the separator that ends it
        static abstract bool StopsAtSeparator { get; }
    }

    internal readonly struct AllMatches : IBulkSearchMatches
    {
        public static bool FirstOnly => false;

        public static bool StopsAtSeparator => false;
    }

    internal readonly struct AllMatchesToSeparator : IBulkSearchMatches
    {
        public static bool FirstOnly => false;

        public static bool StopsAtSeparator => true;
    }

    // One answer a key: its first row, or not found
    internal readonly struct FirstMatch : IBulkSearchMatches
    {
        public static bool FirstOnly => true;

        public static bool StopsAtSeparator => false;
    }

    internal readonly struct FirstMatchToSeparator : IBulkSearchMatches
    {
        public static bool FirstOnly => true;

        public static bool StopsAtSeparator => true;
    }
}
