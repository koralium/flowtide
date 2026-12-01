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

using Bogus;
using FlowtideDotNet.AcceptanceTests.Entities;
using FlowtideDotNet.AcceptanceTests.Entities.tpcdi;
using System.Globalization;

namespace FlowtideDotNet.AcceptanceTests.Internal
{
    public class DatasetGenerator
    {
        private readonly MockDatabase mockDatabase;

        // Generated keys must not depend on how much data other tests in the process have
        // generated: Bogus' f.UniqueIndex is a process-wide static counter, and once a full
        // suite run pushed it past 2^24/3 the float arithmetic tests started failing on
        // float rounding of large keys.
        private int _uniqueIndex;

        public List<User> Users { get; private set; }
        public List<Order> Orders { get; private set; }
        public List<Company> Companies { get; private set; }
        public List<Project> Projects { get; private set; }
        public List<ProjectMember> ProjectMembers { get; private set; }

        public List<GraphNode> GraphNodes { get; set; }

        public List<DailyMarket> DailyMarkets { get; private set; }

        public List<Security> Securities { get; private set; }

        public DatasetGenerator(MockDatabase mockDatabase)
        {
            this.mockDatabase = mockDatabase;
            Users = new List<User>();
            Orders = new List<Order>();
            Companies = new List<Company>();
            Projects = new List<Project>();
            ProjectMembers = new List<ProjectMember>();
            GraphNodes = new List<GraphNode>();

            DailyMarkets = new List<DailyMarket>();
            Securities = new List<Security>();

            Randomizer.Seed = new Random(8675309);
            mockDatabase.GetOrCreateTable<Company>("companies");
            mockDatabase.GetOrCreateTable<User>("users");
            mockDatabase.GetOrCreateTable<Order>("orders");
            mockDatabase.GetOrCreateTable<Project>("projects");
            mockDatabase.GetOrCreateTable<ProjectMember>("projectmembers");
            mockDatabase.GetOrCreateTable<GraphNode>("graphnodes");
        }

        public void Generate(int count = 1000, int seed = 8675309)
        {
            mockDatabase.RwLock.Wait();
            try
            {
                Randomizer.Seed = new Random(seed);
                GenerateCompanies(10);
                GenerateUsers(count);
                GenerateOrders(count);
                GenerateProjects(count);
                GenerateProjectMembers(count);
            }
            finally
            {
                mockDatabase.RwLock.Release();
            }
        }

        public void AddOrUpdateUser(User user)
        {
            var index = Users.FindIndex(x => x.UserKey == user.UserKey);

            if (index >= 0)
            {
                Users[index] = user;
            }
            else
            {
                Users.Add(user);
            }
            var mockTable = mockDatabase.GetOrCreateTable<User>("users");
            mockTable.AddOrUpdate(new List<User>() { user });
        }

        public void AddUser(User user)
        {
            Users.Add(user);
            var mockTable = mockDatabase.GetOrCreateTable<User>("users");
            mockTable.AddOrUpdate(new List<User>() { user });
        }

        public void AddOrder(Order order)
        {
            Orders.Add(order);
            var mockTable = mockDatabase.GetOrCreateTable<Order>("orders");
            mockTable.AddOrUpdate(new List<Order>() { order });
        }

        public void AddProjectMembers(params ProjectMember[] projectMembers)
        {
            ProjectMembers.AddRange(projectMembers);
            var mockTable = mockDatabase.GetOrCreateTable<ProjectMember>("projectmembers");
            mockTable.AddOrUpdate(projectMembers);
        }

        public void AddProjects(params Project[] projects)
        {
            Projects.AddRange(projects);
            var mockTable = mockDatabase.GetOrCreateTable<Project>("projects");
            mockTable.AddOrUpdate(projects);
        }

        public void AddOrUpdateOrder(Order order)
        {
            var index = Orders.FindIndex(x => x.OrderKey == order.OrderKey);

            if (index >= 0)
            {
                Orders[index] = order;
            }
            else
            {
                Orders.Add(order);
            }
            var mockTable = mockDatabase.GetOrCreateTable<Order>("orders");
            mockTable.AddOrUpdate(new List<Order>() { order });
        }

        public void AddOrUpdateProject(Project project)
        {
            var index = Projects.FindIndex(x => x.ProjectKey == project.ProjectKey);

            if (index >= 0)
            {
                Projects[index] = project;
            }
            else
            {
                Projects.Add(project);
            }
            var mockTable = mockDatabase.GetOrCreateTable<Project>("projects");
            mockTable.AddOrUpdate(new List<Project>() { project });
        }

        public void DeleteProject(Project project)
        {
            var index = Projects.FindIndex(x => x.ProjectKey == project.ProjectKey);

            Projects.RemoveAt(index);

            var mockTable = mockDatabase.GetOrCreateTable<Project>("projects");
            mockTable.Delete(new List<Project>() { project });
        }

        public void AddOrUpdateProjectMember(ProjectMember projectMember)
        {
            var index = ProjectMembers.FindIndex(x => x.ProjectMemberKey == projectMember.ProjectMemberKey);

            if (index >= 0)
            {
                ProjectMembers[index] = projectMember;
            }
            else
            {
                ProjectMembers.Add(projectMember);
            }
            var mockTable = mockDatabase.GetOrCreateTable<ProjectMember>("projectmembers");
            mockTable.AddOrUpdate(new List<ProjectMember>() { projectMember });
        }

        public void AddOrUpdateCompany(Company company)
        {
            var index = Companies.FindIndex(x => x.CompanyId == company.CompanyId);

            if (index >= 0)
            {
                Companies[index] = company;
            }
            else
            {
                Companies.Add(company);
            }
            var mockTable = mockDatabase.GetOrCreateTable<Company>("companies");
            mockTable.AddOrUpdate(new List<Company>() { company });
        }

        public void DeleteUser(User user)
        {
            var index = Users.FindIndex(x => x.UserKey == user.UserKey);

            Users.RemoveAt(index);

            var mockTable = mockDatabase.GetOrCreateTable<User>("users");
            mockTable.Delete(new List<User>() { user });
        }

        // One pass for many users, unlike DeleteUser
        public void DeleteUsers(IReadOnlyCollection<User> users)
        {
            var mockTable = mockDatabase.GetOrCreateTable<User>("users");
            mockTable.Delete(users);

            // One copy per given user, as DeleteUser removes
            var counts = new Dictionary<int, int>();
            foreach (var user in users)
            {
                counts[user.UserKey] = counts.GetValueOrDefault(user.UserKey) + 1;
            }
            Users.RemoveAll(x =>
            {
                if (counts.TryGetValue(x.UserKey, out var count) && count > 0)
                {
                    counts[x.UserKey] = count - 1;
                    return true;
                }
                return false;
            });
        }

        // Adds users that are not in the list yet
        public void AddUsers(IReadOnlyCollection<User> users)
        {
            var mockTable = mockDatabase.GetOrCreateTable<User>("users");
            mockTable.AddOrUpdate(users);

            Users.AddRange(users);
        }

        public void DeleteOrder(Order order)
        {
            var index = Orders.FindIndex(x => x.OrderKey == order.OrderKey);

            Orders.RemoveAt(index);

            var mockTable = mockDatabase.GetOrCreateTable<Order>("orders");
            mockTable.Delete(new List<Order>() { order });
        }

        public void AddOrUpdateGraphNode(GraphNode graphNode)
        {
            var index = GraphNodes.FindIndex(x => x.Id == graphNode.Id);

            if (index >= 0)
            {
                GraphNodes[index] = graphNode;
            }
            else
            {
                GraphNodes.Add(graphNode);
            }
            var mockTable = mockDatabase.GetOrCreateTable<GraphNode>("graphnodes");
            mockTable.AddOrUpdate(new List<GraphNode>() { graphNode });
        }

        public void DeleteGraphNode(GraphNode graphNode)
        {
            var index = GraphNodes.FindIndex(x => x.Id == graphNode.Id);

            GraphNodes.RemoveAt(index);

            var mockTable = mockDatabase.GetOrCreateTable<GraphNode>("graphnodes");
            mockTable.Delete(new List<GraphNode>() { graphNode });
        }

        public void GenerateUsers(int count)
        {
            string?[] nullableStrings = new string?[] { null, "value" };

            List<int> availableManagers = new List<int>();

            var testUsers = new Faker<User>()
                .RuleFor(x => x.UserKey, (f, u) => NextUniqueIndex())
                .RuleFor(x => x.Gender, (f, u) => f.PickRandom<Gender>())
                .RuleFor(x => x.FirstName, (f, u) => f.Name.FirstName((Bogus.DataSets.Name.Gender)u.Gender))
                .RuleFor(x => x.LastName, (f, u) => f.Name.LastName((Bogus.DataSets.Name.Gender)u.Gender))
                .RuleFor(x => x.NullableString, (f, u) => f.PickRandom(nullableStrings))
                .RuleFor(x => x.CompanyId, (f, u) =>
                {
                    if (f.Random.Bool())
                    {
                        return f.PickRandom(Companies).CompanyId;
                    }
                    return null;
                })
                .RuleFor(x => x.Visits, (f, u) => f.Random.Number(1, 10).OrNull(f))
                .RuleFor(x => x.ManagerKey, (f, u) =>
                {
                    if (availableManagers.Count == 0)
                    {
                        availableManagers.Add(u.UserKey);
                        return default(int?);
                    }
                    else
                    {
                        var managerKey = f.PickRandom(availableManagers);
                        availableManagers.Add(u.UserKey);
                        return managerKey;
                    }
                })
                .RuleFor(x => x.TrimmableNullableString, (f, u) => u.NullableString != null ? $" {u.NullableString} " : null)
                .RuleFor(x => x.DoubleValue, (f, u) => f.Random.Double(0, 1000))
                .RuleFor(x => x.Active, (f, u) => f.Random.Bool())
                .RuleFor(x => x.BirthDate, (f, u) => f.Date.BetweenDateOnly(DateOnly.Parse("1980-01-01", CultureInfo.InvariantCulture), DateOnly.Parse("2000-01-01", CultureInfo.InvariantCulture)).ToDateTime(new TimeOnly(0)));


            var newUsers = testUsers.Generate(count);
            Users.AddRange(newUsers);

            var mockTable = mockDatabase.GetOrCreateTable<User>("users");
            mockTable.AddOrUpdate(newUsers);
        }

        public void GenerateOrders(int count)
        {
            var testOrders = new Faker<Order>()
                .RuleFor(x => x.OrderKey, (f, u) => NextUniqueIndex())
                .RuleFor(x => x.UserKey, (f, u) => f.PickRandom(Users).UserKey)
                .RuleFor(x => x.Orderdate, (f, u) => f.Date.Between(DateTime.Parse("1980-01-01", CultureInfo.InvariantCulture), DateTime.Parse("2000-01-01", CultureInfo.InvariantCulture)))
                .RuleFor(x => x.GuidVal, (f, u) => Guid.NewGuid())
                .RuleFor(x => x.Money, (f, u) => f.Finance.Amount());

            var newOrders = testOrders.Generate(count);
            Orders.AddRange(newOrders);

            var mockTable = mockDatabase.GetOrCreateTable<Order>("orders");
            mockTable.AddOrUpdate(newOrders);
        }

        public void GenerateCompanies(int count)
        {
            var testCompanies = new Faker<Company>()
                .RuleFor(x => x.CompanyId, (f, u) => $"{f.Company.Random.AlphaNumeric(5)}-{f.Company.Random.AlphaNumeric(3)}")
                .RuleFor(x => x.Name, (f, u) => f.Company.CompanyName());

            var newCompanies = testCompanies.Generate(count);

            // Add a null company for unit testing, useful for Kleene logic testing
            newCompanies.Add(new Company()
            {
                CompanyId = null,
                Name = "Null company"
            });
            Companies.AddRange(newCompanies);
            var mockTable = mockDatabase.GetOrCreateTable<Company>("companies");
            mockTable.AddOrUpdate(newCompanies);
        }

        public void GenerateProjects(int count)
        {
            var testProjects = new Faker<Project>()
                .RuleFor(x => x.ProjectKey, (f, u) => NextUniqueIndex())
                .RuleFor(x => x.CompanyId, (f, u) => Companies[f.Random.Int(0, Companies.Count - 2)].CompanyId)
                .RuleFor(x => x.ProjectNumber, (f, u) => f.Random.AlphaNumeric(9))
                .RuleFor(x => x.Name, (f, u) => f.Commerce.ProductName());

            var newProjects = testProjects.Generate(count);
            Projects.AddRange(newProjects);

            var mockTable = mockDatabase.GetOrCreateTable<Project>("projects");
            mockTable.AddOrUpdate(newProjects);
        }

        public void GenerateProjectMembers(int count)
        {
            var testProjectMembers = new Faker<ProjectMember>()
                .StrictMode(false)
                .Rules((f, u) =>
                {
                    u.ProjectMemberKey = NextUniqueIndex();
                    var project = f.PickRandom(Projects);
                    u.CompanyId = project.CompanyId;
                    u.ProjectNumber = project.ProjectNumber;
                    var user = f.PickRandom(Users);
                    u.UserKey = user.UserKey;
                });

            var newProjectMembers = testProjectMembers.Generate(count);
            ProjectMembers.AddRange(newProjectMembers);
            var mockTable = mockDatabase.GetOrCreateTable<ProjectMember>("projectmembers");
            mockTable.AddOrUpdate(newProjectMembers);
        }

        public void GenerateGraphNodes(int count)
        {
            var testGraphNodes = new Faker<GraphNode>()
                .RuleFor(x => x.Id, (f, u) => NextUniqueIndex())
                .RuleFor(x => x.ParentId, (f, u) =>
                {
                    if (GraphNodes.Count == 0)
                    {
                        return null;
                    }
                    var parentGraphNode = f.PickRandom(GraphNodes);
                    return parentGraphNode.Id;
                })
                .FinishWith((f, g) =>
                {
                    GraphNodes.Add(g);
                });

            var newGraphNodes = testGraphNodes.Generate(count);
            var mockTable = mockDatabase.GetOrCreateTable<GraphNode>("graphnodes");
            mockTable.AddOrUpdate(newGraphNodes);

        }

        public void GenerateTpcDi(int securityCount, int dailyMarketDays)
        {
            GenerateSecurities(securityCount);
            GenerateDailyMarkets(dailyMarketDays);
        }

        public void GenerateSecurities(int count)
        {
            var testSecurity = new Faker<Security>()
                .StrictMode(false)
                .Rules((f, s) =>
                {
                    s.BatchID = 1;
                    s.PostingDate = f.Date.Between(DateTime.Parse("2015-07-06", CultureInfo.InvariantCulture), DateTime.Parse("2015-07-06", CultureInfo.InvariantCulture).AddDays(count - 1));
                    s.Symbol = f.Finance.Account();
                    s.Key = s.Symbol + s.PostingDate;
                    s.IssueType = f.PickRandom(new string[] { "Common", "Preferred", "Bond", "ETF", "Mutual Fund" });
                    s.Status = f.PickRandom(new string[] { "Active", "Inactive", "Delisted" });
                    s.Name = f.Company.CompanyName();
                    s.ExID = f.Address.CountryCode();
                    s.ShOut = f.Random.Number(1000, 1000000).ToString(CultureInfo.InvariantCulture);
                    s.FirstTradeDate = f.Date.Past(20).ToString("yyyyMMdd", CultureInfo.InvariantCulture);
                    s.FirstTradeExchg = f.Date.Past(20).ToString("yyyyMMdd", CultureInfo.InvariantCulture);
                    s.Dividend = f.Finance.Amount(0, 5).ToString("F2", CultureInfo.InvariantCulture);
                    s.CoNameOrCIK = f.Company.CompanyName();
                });

            var newSecurities = testSecurity.Generate(count);
            Securities.AddRange(newSecurities);
            var mockTable = mockDatabase.GetOrCreateTable<Security>("securities");
            mockTable.AddOrUpdate(newSecurities);
        }

        private int _dailyMarketBatch = 1;
        private DateTime? _dailyMarketLastDay;

        public void GenerateDailyMarkets(int numberOfDays)
        {
            _dailyMarketLastDay = _dailyMarketLastDay == null
                ? DateTime.Parse("2015-07-06", CultureInfo.InvariantCulture)
                : _dailyMarketLastDay.Value.AddDays(1);

            List<DailyMarket> generated = new List<DailyMarket>();
            var faker = new Faker();
            for (int day = 0; day < numberOfDays; day++)
            {
                for (int securityIndex = 0; securityIndex < Securities.Count; securityIndex++)
                {
                    var dailyMarket = new DailyMarket()
                    {
                        BatchID = _dailyMarketBatch,
                        DM_S_SYMB = Securities[securityIndex].Symbol,
                        DM_DATE = _dailyMarketLastDay.Value.AddDays(day),
                        DM_CLOSE = (double)faker.Finance.Amount(),
                        DM_HIGH = (double)faker.Finance.Amount(),
                        DM_LOW = (double)faker.Finance.Amount(),
                        DM_VOL = faker.Random.Number(1, 5)
                    };
                    dailyMarket.Key = $"{dailyMarket.DM_DATE:yyyyMMdd}-{dailyMarket.DM_S_SYMB}";
                    generated.Add(dailyMarket);
                }
            }
            _dailyMarketLastDay = _dailyMarketLastDay.Value.AddDays(numberOfDays - 1);
            DailyMarkets.AddRange(generated);
            var mockTable = mockDatabase.GetOrCreateTable<DailyMarket>("dailymarkets", true);
            mockTable.AddOrUpdate(generated);
            _dailyMarketBatch++;
        }

        private int NextUniqueIndex() => ++_uniqueIndex;
    }
}
