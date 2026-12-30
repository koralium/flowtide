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
    /// A made up name that is combined from syllables, which gives a high number of distinct names.
    /// </summary>
    internal readonly struct PersonName
    {
        private static readonly string[] s_firstStart = ["Al", "Be", "Ca", "Da", "El", "Fi", "Ga", "Ha", "Il", "Jo", "Ka", "Le", "Ma", "Ni", "Ol", "Pe", "Ra", "Sa", "Te", "Ul", "Vi", "Wi", "Ya", "Ze"];
        private static readonly string[] s_firstMiddle = ["", "", "la", "ri", "no", "mi", "ne", "so", "da", "lu"];
        private static readonly string[] s_firstEnd = ["n", "ra", "lia", "ko", "ton", "beth", "ric", "na", "ssa", "vid", "rt", "mir", "sha", "lle", "dy", "nus"];
        private static readonly string[] s_lastStart = ["Ander", "Berg", "Carl", "Dahl", "Eke", "Fors", "Gran", "Holm", "Iver", "Jans", "Klein", "Lund", "Mor", "Nor", "Oster", "Palm", "Quist", "Ros", "Sund", "Torn", "Ulf", "Vester", "Wall", "Ygg", "Zell", "Ash", "Black", "Cole", "Dun", "East", "Fair", "Green", "Hart", "King", "Lock", "Marsh", "North", "Red", "Stan", "White"];
        private static readonly string[] s_lastMiddle = ["", "", "ing", "er", "a", "en", "o", "el", "is", "ar", "ul", "in"];
        private static readonly string[] s_lastEnd = ["son", "sen", "ford", "berg", "man", "ton", "ley", "well", "field", "wood", "gren", "strom", "ridge", "worth", "bury", "by", "mark", "ski", "er", "land", "ham", "stead", "vik", "dal", "stone", "brook", "gate", "hurst", "low", "more"];

        private readonly byte _firstStart, _firstMiddle, _firstEnd, _lastStart, _lastMiddle, _lastEnd, _middleInitial;

        public PersonName(ref Rng rng, double middleInitialChance)
        {
            _firstStart = (byte)rng.Next(s_firstStart.Length);
            _firstMiddle = (byte)rng.Next(s_firstMiddle.Length);
            _firstEnd = (byte)rng.Next(s_firstEnd.Length);
            _lastStart = (byte)rng.Next(s_lastStart.Length);
            _lastMiddle = (byte)rng.Next(s_lastMiddle.Length);
            _lastEnd = (byte)rng.Next(s_lastEnd.Length);
            _middleInitial = rng.Chance(middleInitialChance) ? (byte)('A' + rng.Next(26)) : (byte)0;
        }

        public string LastNamePrefix => s_lastStart[_lastStart];

        public void WriteFirst(Utf8Buffer buffer)
        {
            buffer.Add(s_firstStart[_firstStart]).Add(s_firstMiddle[_firstMiddle]).Add(s_firstEnd[_firstEnd]);
        }

        public void WriteLast(Utf8Buffer buffer)
        {
            buffer.Add(s_lastStart[_lastStart]).Add(s_lastMiddle[_lastMiddle]).Add(s_lastEnd[_lastEnd]);
        }

        public void WriteMiddleInitial(Utf8Buffer buffer)
        {
            if (_middleInitial != 0)
            {
                buffer.Add((char)_middleInitial);
            }
        }

        public void WriteEmail(Utf8Buffer buffer, int provider)
        {
            WriteFirst(buffer);
            buffer.Add('.');
            if (_middleInitial != 0)
            {
                buffer.Add((char)_middleInitial).Add('.');
            }
            WriteLast(buffer);
            buffer.Add("@mail").Add(provider).Add(".example");
        }
    }

    internal readonly struct PostalAddress
    {
        public const string UnitedStates = "United States of America";
        public const string Canada = "Canada";

        public static readonly string[] States = ["AK", "AL", "AR", "AZ", "CA", "CO", "CT", "DC", "DE", "FL", "GA", "HI", "IA", "ID", "IL", "IN", "KS", "KY", "LA", "MA", "MD", "ME", "MI", "MN", "MO", "MS", "MT", "NC", "ND", "NE", "NH", "NJ", "NM", "NV", "NY", "OH", "OK", "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VA", "VT", "WA", "WI", "WV", "WY"];
        public static readonly string[] Provinces = ["AB", "BC", "MB", "NB", "NF", "NS", "NT", "NU", "ON", "PE", "QC", "SK", "YT"];

        private static readonly string[] s_cities = ["Atlanta", "Austin", "Baltimore", "Boston", "Buffalo", "Calgary", "Charlotte", "Chicago", "Cleveland", "Columbus", "Dallas", "Denver", "Detroit", "Edmonton", "El Paso", "Fresno", "Halifax", "Houston", "Indianapolis", "Kansas City", "Las Vegas", "Long Beach", "Los Angeles", "Memphis", "Miami", "Milwaukee", "Minneapolis", "Montreal", "Nashville", "New Orleans", "New York", "Oakland", "Omaha", "Ottawa", "Philadelphia", "Phoenix", "Portland", "Raleigh", "Regina", "Sacramento", "San Diego", "Seattle", "St. Louis", "Tampa", "Toronto", "Tucson", "Tulsa", "Vancouver", "Wichita", "Winnipeg"];
        private static readonly string[] s_streetStart = ["Amber", "Birch", "Cedar", "Deer", "Elm", "Fox", "Glen", "Hazel", "Iron", "Juniper", "Kestrel", "Lake", "Maple", "Night", "Oak", "Pine", "Quarry", "River", "Silver", "Thorn", "Under", "Valley", "Willow", "Yarrow"];
        private static readonly string[] s_streetEnd = ["bank", "brook", "crest", "dale", "field", "gate", "grove", "hill", "hollow", "mead", "point", "ridge", "side", "view", "water", "wood"];
        private static readonly string[] s_streetType = ["Street", "Avenue", "Boulevard", "Road", "Drive", "Way", "Lane", "Court"];

        private readonly int _number;
        private readonly int _apartment;
        private readonly int _postal;
        private readonly byte _streetStart, _streetEnd, _streetType, _city, _region;
        private readonly bool _isCanada;

        public PostalAddress(ref Rng rng)
        {
            _number = rng.Between(1, 21999);
            _streetStart = (byte)rng.Next(s_streetStart.Length);
            _streetEnd = (byte)rng.Next(s_streetEnd.Length);
            _streetType = (byte)rng.Next(s_streetType.Length);
            _apartment = rng.Chance(0.1) ? rng.Between(1, 999) : 0;
            _isCanada = rng.Chance(0.2);
            _postal = _isCanada ? rng.Next(26 * 26 * 26 * 1000) : rng.Between(10000, 99999);
            _city = (byte)rng.Next(s_cities.Length);
            _region = (byte)rng.Next(_isCanada ? Provinces.Length : States.Length);
        }

        public string City => s_cities[_city];

        public string Region => _isCanada ? Provinces[_region] : States[_region];

        public string Country => _isCanada ? Canada : UnitedStates;

        public void WriteLine1(Utf8Buffer buffer)
        {
            buffer.Add(_number).Add(' ').Add(s_streetStart[_streetStart]).Add(s_streetEnd[_streetEnd]).Add(' ').Add(s_streetType[_streetType]);
        }

        public void WriteLine2(Utf8Buffer buffer)
        {
            if (_apartment > 0)
            {
                buffer.Add("Apt. ").Add(_apartment);
            }
        }

        public void WritePostalCode(Utf8Buffer buffer)
        {
            if (_isCanada)
            {
                var digits = _postal % 1000;
                var letters = _postal / 1000;
                buffer.Add((char)('A' + letters % 26)).Add(digits % 10).Add((char)('A' + letters / 26 % 26))
                    .Add(' ').Add(digits / 10 % 10).Add((char)('A' + letters / 676)).Add(digits / 100);
            }
            else
            {
                buffer.Add(_postal);
            }
        }
    }

    /// <summary>
    /// A phone number where the leading parts can be missing
    /// </summary>
    internal readonly struct Phone
    {
        public Phone(ref Rng rng, double chance)
        {
            if (!rng.Chance(chance))
            {
                return;
            }
            Local = rng.Between(1, 9999999);
            Area = rng.Chance(0.5) ? rng.Between(100, 999) : 0;
            HasCountry = Area > 0 && rng.Chance(0.5);
            Extension = rng.Chance(0.1) ? rng.Between(1000, 99999) : 0;
        }

        public int Local { get; }

        public int Area { get; }

        public int Extension { get; }

        public bool HasCountry { get; }

        public void WriteCountry(Utf8Buffer buffer)
        {
            if (HasCountry)
            {
                buffer.Add('1');
            }
        }

        public void WriteArea(Utf8Buffer buffer)
        {
            if (Area > 0)
            {
                buffer.Add(Area);
            }
        }

        public void WriteLocal(Utf8Buffer buffer)
        {
            if (Local > 0)
            {
                buffer.AddPadded(Local / 10000, 3).Add('-').AddPadded(Local % 10000, 4);
            }
        }

        public void WriteExtension(Utf8Buffer buffer)
        {
            if (Extension > 0)
            {
                buffer.Add(Extension);
            }
        }
    }
}
