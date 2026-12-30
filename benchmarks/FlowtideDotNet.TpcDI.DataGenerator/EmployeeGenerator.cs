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
    /// Creates HR.csv, employees with job code 314 are the brokers that accounts refer to.
    /// </summary>
    internal sealed class EmployeeGenerator
    {
        private const int BrokerJobCode = 314;
        private const double BrokerShare = 0.285;

        private readonly ScaleModel _model;
        private readonly List<int> _brokers = new();

        public EmployeeGenerator(ScaleModel model)
        {
            _model = model;
            for (int i = 0; i < model.Employees; i++)
            {
                var rng = new Rng(model.Seed, RandomStream.Employee, i);
                if (NextJobCode(ref rng) == BrokerJobCode)
                {
                    _brokers.Add(i);
                }
            }
            if (_brokers.Count == 0)
            {
                throw new InvalidOperationException("The scale factor is too small, no brokers were created.");
            }
        }

        public int NextBroker(ref Rng rng)
        {
            return _brokers[rng.Next(_brokers.Count)];
        }

        private static int NextJobCode(ref Rng rng)
        {
            if (rng.Chance(BrokerShare))
            {
                return BrokerJobCode;
            }
            var code = rng.Between(100, 998);
            return code >= BrokerJobCode ? code + 1 : code;
        }

        public void Write(OutputDirectory output)
        {
            var managers = Math.Max(1, _model.Employees / 10);
            output.WriteRows(1, "HR.csv", _model.Employees, 20_000, (i, b) =>
            {
                var rng = new Rng(_model.Seed, RandomStream.Employee, i);
                var jobCode = NextJobCode(ref rng);
                var name = new PersonName(ref rng, 0.37);

                b.Add(i).Add(',').Add(rng.Next(managers)).Add(',');
                name.WriteFirst(b);
                b.Add(',');
                name.WriteLast(b);
                b.Add(',');
                name.WriteMiddleInitial(b);
                b.Add(',').Add(jobCode).Add(',').AddLetters(ref rng, 10, 30).Add(',');
                if (rng.Chance(0.95))
                {
                    b.Add("OFFICE").Add(rng.Between(1, 9999));
                }
                b.Add(',');
                if (rng.Chance(0.95))
                {
                    b.Add('(').Add(rng.Between(100, 999)).Add(") ").AddPadded(rng.Next(1000), 3).Add('-').AddPadded(rng.Next(10000), 4);
                }
                b.EndRow();
            });
        }
    }
}
