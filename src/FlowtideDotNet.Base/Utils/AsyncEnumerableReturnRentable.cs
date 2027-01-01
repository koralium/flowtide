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

namespace FlowtideDotNet.Base.Utils
{
    internal class AsyncEnumerableReturnRentable<TSource, TDest> : IAsyncEnumerable<TDest>
    {
        private readonly IRentable rentable;
        private readonly IAsyncEnumerable<TSource> source;
        private readonly Func<TSource, TDest> func;
        private int _returned;

        public AsyncEnumerableReturnRentable(IRentable rentable, IAsyncEnumerable<TSource> source, Func<TSource, TDest> func)
        {
            this.rentable = rentable;
            this.source = source;
            this.func = func;
        }

        private void ReturnOnce()
        {
            if (Interlocked.Exchange(ref _returned, 1) == 0)
            {
                rentable.Return();
            }
        }

        internal class Enumerator : IAsyncEnumerator<TDest>
        {
            private readonly AsyncEnumerableReturnRentable<TSource, TDest> owner;
            private readonly IAsyncEnumerator<TSource> enumerator;
            private readonly Func<TSource, TDest> func;

            public Enumerator(AsyncEnumerableReturnRentable<TSource, TDest> owner, IAsyncEnumerator<TSource> enumerator, Func<TSource, TDest> func)
            {
                this.owner = owner;
                this.enumerator = enumerator;
                this.func = func;
            }

            public TDest Current => func(enumerator.Current);

            public ValueTask DisposeAsync()
            {
                ValueTask disposeTask;
                try
                {
                    disposeTask = enumerator.DisposeAsync();
                }
                catch
                {
                    owner.ReturnOnce();
                    throw;
                }
                if (disposeTask.IsCompleted)
                {
                    owner.ReturnOnce();
                    return disposeTask;
                }
                return DisposeAsync_Slow(disposeTask);
            }

            private async ValueTask DisposeAsync_Slow(ValueTask disposeTask)
            {
                try
                {
                    await disposeTask.ConfigureAwait(false);
                }
                finally
                {
                    owner.ReturnOnce();
                }
            }

            public ValueTask<bool> MoveNextAsync()
            {
                ValueTask<bool> valuetask;
                try
                {
                    valuetask = enumerator.MoveNextAsync();
                }
                catch
                {
                    owner.ReturnOnce();
                    throw;
                }
                if (valuetask.IsCompletedSuccessfully)
                {
                    if (!valuetask.Result)
                    {
                        owner.ReturnOnce();
                        return ValueTask.FromResult(false);
                    }
                    return ValueTask.FromResult(true);
                }
                return MoveNextAsync_Slow(valuetask);
            }

            private async ValueTask<bool> MoveNextAsync_Slow(ValueTask<bool> task)
            {
                try
                {
                    var result = await task.ConfigureAwait(false);
                    if (!result)
                    {
                        owner.ReturnOnce();
                    }
                    return result;
                }
                catch
                {
                    owner.ReturnOnce();
                    throw;
                }
            }
        }

        public IAsyncEnumerator<TDest> GetAsyncEnumerator(CancellationToken cancellationToken = default)
        {
            try
            {
                return new Enumerator(this, source.GetAsyncEnumerator(cancellationToken), func);
            }
            catch
            {
                ReturnOnce();
                throw;
            }
        }
    }
}
