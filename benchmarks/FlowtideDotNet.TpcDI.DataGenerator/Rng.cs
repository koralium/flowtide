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

namespace FlowtideDotNet.TpcDI.DataGenerator
{
    /// <summary>
    /// Separates the random sequences of the different entities, so that for example trade 5 and customer 5 are unrelated.
    /// </summary>
    internal enum RandomStream
    {
        Employee = 1,
        CompanyEvent,
        Company,
        Security,
        SecurityEvent,
        Financial,
        CustomerEvent,
        CustomerIdentity,
        CustomerAddress,
        CustomerContact,
        CustomerTier,
        AccountBroker,
        AccountTax,
        AccountName,
        IncrementalCustomer,
        ProspectIdentity,
        ProspectDetail,
        ProspectChange,
        Trade,
        TradeSell,
        TradeFill,
        TradeBlock,
        Watch,
        WatchTime,
        DailyMarket,
        Permutation
    }

    /// <summary>
    /// Small random generator (splitmix64) that is seeded from an entity id.
    /// Any row can be computed on its own, which gives the same output regardless of the number of threads.
    /// </summary>
    internal struct Rng
    {
        private ulong _state;

        public Rng(ulong seed, RandomStream stream, long index, int version = 0)
        {
            var h = Mix(seed + 0x9E3779B97F4A7C15UL * (ulong)stream);
            h = Mix(h ^ (ulong)index);
            _state = Mix(h + 0xD1B54A32D192ED03UL * (ulong)(uint)version);
        }

        private static ulong Mix(ulong z)
        {
            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
            z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
            return z ^ (z >> 31);
        }

        public ulong NextULong()
        {
            _state += 0x9E3779B97F4A7C15UL;
            return Mix(_state);
        }

        /// <summary>
        /// Returns a value in [0, exclusiveMax)
        /// </summary>
        public long Next(long exclusiveMax)
        {
            return (long)Math.BigMul(NextULong(), (ulong)exclusiveMax, out _);
        }

        /// <summary>
        /// Returns a value in [0, exclusiveMax)
        /// </summary>
        public int Next(int exclusiveMax)
        {
            return (int)Next((long)exclusiveMax);
        }

        /// <summary>
        /// Returns a value in [min, max], both inclusive.
        /// </summary>
        public int Between(int min, int max)
        {
            return min + Next(max - min + 1);
        }

        /// <summary>
        /// Returns a value in [0, 1)
        /// </summary>
        public double NextDouble()
        {
            return (NextULong() >> 11) * (1.0 / (1UL << 53));
        }

        public bool Chance(double probability)
        {
            return NextDouble() < probability;
        }
    }

    /// <summary>
    /// Bijection over [0, size) that visits all values in a scattered order.
    /// </summary>
    internal readonly struct Permutation
    {
        private readonly long _size;
        private readonly long _multiplier;
        private readonly long _offset;

        public Permutation(long size, ref Rng rng)
        {
            _size = size;
            _offset = rng.Next(size);
            _multiplier = 1;
            if (size > 2)
            {
                do
                {
                    _multiplier = 1 + rng.Next(size - 1);
                } while (Gcd(_multiplier, size) != 1);
            }
        }

        public long Map(long index)
        {
            return (long)(((UInt128)(ulong)index * (ulong)_multiplier + (ulong)_offset) % (ulong)_size);
        }

        private static long Gcd(long a, long b)
        {
            while (b != 0)
            {
                (a, b) = (b, a % b);
            }
            return a;
        }
    }
}
