# TPC-DI derived data generator

Creates input data for the `FlowtideDotNet.TpcDI` benchmark, as a replacement for the official TPC-DI data generation tool.

The data has the same files, formats and volumes as TPC-DI, but the content is made up by this project. It is only meant for
measuring the performance of Flowtide. Results are **not** TPC-DI results and can not be compared with published TPC results.

## Usage

### With Aspire

```
dotnet run -c Release --project FlowtideDotNet.TPCDI.Aspire
```

Open the dashboard with the link that is written to the console and select "Enter values". It asks for the scale factor, the number of
incremental batches, the parallelization and if the result should be written. Then the data is created and the benchmark starts.
Docker is not needed.

- "Load next batch" on the benchmark loads the next incremental batch. "Stream" opens the Flowtide UI.
- "Check result" compares the result with the expected output, see below. It needs "Write result", which makes the benchmark slower and
  should not be selected when the speed is measured.
- For a new run with another size, change the value under "Parameters" and start the generator again. The benchmark is stopped and starts
  over with the new data.
- Values can also be set on the command line, then there is no question:
  `-- --Parameters:scale-factor=10 --Parameters:incremental-batches=2 --Parameters:parallelization=4 --Parameters:write-result=false`

A new run replaces `./inputdata` and removes `./tmpdir` and `./outputdata` in the benchmark directory.

### Without Aspire

Run from the benchmark directory, since the benchmark reads `./inputdata`:

```
cd benchmarks/FlowtideDotNet.TpcDI
dotnet run -c Release --project ../FlowtideDotNet.TpcDI.DataGenerator -- --scale-factor 10
dotnet run -c Release
```

The first batch is loaded when the benchmark starts. Call `/next_batch` to load the next incremental batch.
Remove `./tmpdir` before the benchmark is started with new data, it contains the state from the previous run.

| Option | Description |
| --- | --- |
| `-s`, `--scale-factor` | Size of the data, from 0.1 to 1000. Default 1. |
| `-b`, `--incremental-batches` | Number of batches after the first batch, one day each. Default 2. |
| `-o`, `--output` | Output directory. Default `./inputdata`. |
| `--seed` | The same seed and options always give the same data, regardless of parallelism. Default 1. |
| `-p`, `--parallelism` | Number of threads. Default is the number of processors. |
| `--overwrite` | Replace data that was created earlier by this generator. |
| `--expected` | Also create the expected output, see below. |

| Scale factor | Rows | Size |
| --- | --- | --- |
| 1 | 1.7 million | 0.1 GB |
| 10 | 16 million | 1 GB |
| 100 | 162 million | 10 GB |

The number of rows per file is written to `generator_report.json` in the output directory.

## Data

The scale factor means the same as in TPC-DI. These properties affect the performance and are kept close to TPC-DI:

- **Trades** are created at an even rate over five years. 60 % are limit orders that are pending for up to 90 days, so each
  incremental batch also completes and cancels trades from earlier batches.
- **Holdings** are bought by one trade and sold by a later trade with the same account, security and quantity.
- **Accounts and customers** get trades and watches from the day they exist, so old accounts have many more rows than new ones.
- **Watches** are cancelled in 25 % of the cases, after around a year on average.
- **Daily market** has one row per active security and day for the last two years, with random prices.
- **CustomerMgmt.xml** contains events where updates only have the changed fields.
- **FINWIRE** refers to companies with either CIK or name, and has a new financial record per company each quarter.
- **Prospects** are a full list in every batch where 0.2 % has changed. Around 30 % match a customer, with different casing.
- A small share of the rows have invalid tiers, ratings or fees, which are found by the checks in the queries.

Differences from TPC-DI:

- `Time.txt` and the audit files are not created, since the benchmark does not use them.
- The amount of a cash transaction is the value of its trade.
- A customer can watch the same security more than once, which is most noticeable with scale factors below 3.
- An account in `Account.txt` is never active when its customer is inactive. TPC-DI has such rows, but does not define if the
  account should be active or not.

## Expected output

With `--expected` the correct result of the benchmark is written to `Expected` in the output directory, one file per table.
It is used by `FlowtideDotNet.TpcDI.Validator` to check the result of the benchmark. These tables are created so far:
`DimCustomer`, `DimAccount`, `DimCompany`, `DimSecurity`, `Financial`, `DimTrade`, `FactHoldings`, `FactCashBalances`,
`FactMarketHistory`, `Prospect` and `FactWatches`.

The rows are computed from the same model as the input data, not from the input files and not with the queries of the benchmark.
When the benchmark and the expected output differ, the rules below decide which one is wrong.

- **Batches**: `FirstBatch` and `LastBatch` tell after which batches a row is correct, `LastBatch` is empty if the row is correct
  after all later batches too. A trade that is completed in batch 2 has one row for batch 1 and one row from batch 2.
- **Surrogate keys** depend on the implementation, so references use the natural key and the effective date of the version instead.
  Only the ids of dates and times are used, they are `yyyyMMdd` and `HHmmss` in TPC-DI.
- **Missing values** are empty.

### Check the result

```
cd benchmarks/FlowtideDotNet.TpcDI
dotnet run -c Release --project ../FlowtideDotNet.TpcDI.DataGenerator -- --scale-factor 1 --expected
dotnet run -c Release -- --output ./outputdata
dotnet run -c Release --project ../FlowtideDotNet.TpcDI.Validator
```

`--output` makes the benchmark write its result to Delta Lake tables, without it the result is discarded. Start the validator when
the checkpoint after the batch is done. Then call `/next_batch` and check again. The last batch in the result is checked, use `--batch`
to set it.
Remove `./tmpdir` and `./outputdata` before the benchmark is started again from the beginning.

The validator lists rows that are missing, not expected, doubled or have wrong values, with a few examples of each.
It also lists columns that do not exist, and numbers and dates that are written as text.
The exit code is 0 if everything is correct, 1 if there are differences and 2 if the comparison could not be done.

Some cases are rare, such as an account that is opened on the same day as its customer changes. Use a few different seeds with scale
factor 1 or more to include them.

The result must also be the same with other settings and after a restart:

- `--cache-pages 1000` gives the benchmark a small cache, so most of its state is moved to disk. The default is 800000.
- `--parallelization 8` sets the number of partitions of a join. The default is 4.
- Kill the benchmark while it loads a batch and start it again with the same `./tmpdir` and `./outputdata`. A batch that was not finished
  needs a new call to `/next_batch`.

### Rules

The numbers refer to the sections in version 1.1.0 of the TPC-DI specification.

Versions of customers, accounts, securities and companies (4.4.1):

- There is one version per day with changes, with the latest values of that day. It starts on the day of the change and ends on
  the day the next version starts, which means that the end date does not belong to the version. The last version ends 9999-12-31.
- A new version of a customer also creates a new version of all its accounts, including the closed accounts (4.4.1.6, 4.5.1.3).
  A new version of a company does the same for its securities.
- `BatchID` is the batch where the version was created (4.4.2).

| Table | Rules |
| --- | --- |
| `DimCustomer` (4.5.4, 4.6.4) | An update in `CustomerMgmt.xml` keeps the values of missing elements and attributes, but an empty element removes the value. Rows in `Customer.txt` are complete, so an empty column removes the value. `Gender` is `M`, `F` or `U` for everything else, including missing. The parts of a phone number that are missing are left out, and there is no phone number without a local number. The current version has `AgencyID`, `CreditRating`, `NetWorth` and `MarketingNameplate` from the prospect with the same name and address, also when the prospect is no longer in the file. |
| `DimAccount` (4.5.1, 4.6.1) | The status is `INACTIVE` when the account is closed or the customer is inactive. Later updates of the account do not change that. |
| `DimCompany` (4.5.3) | Blank columns have no value. An invalid `SPRating` is removed, and `isLowGrade` has no value then either. |
| `DimSecurity` (4.5.6) | Refers to the company version of the day when the version of the security starts. |
| `Financial` (4.5.14) | One row per company and quarter, which refers to the company version of the day when it was posted (`PTS`). |
| `DimTrade` (4.5.8, 4.6.7) | Refers to the account, customer, broker, security and company versions of the day when the trade was created, these do not change when the trade is updated. The price, fee, commission and tax are empty until the trade is completed. `BatchID` is the batch where the trade was created. |
| `FactHoldings` (4.5.10, 4.6.9) | One row per completed trade, with the versions of the trade. `BatchID` is the batch where the trade was completed. |
| `FactCashBalances` (4.5.9, 4.6.8) | One row per account and day with transactions, with the sum of all transactions up to and including that day. Refers to the account version of that day. |
| `FactMarketHistory` (4.5.11, 4.6.10) | One row per security and day, which refers to the versions of that day. The 52 weeks are the days after the same date one year earlier, up to and including the day. The first day is used if the highest or lowest price occurs more than once. `PERatio` uses the earnings of the four quarters before the quarter of the day, also from earlier versions of the company, and has no value if there are none. `PERatio` and `Yield` are not rounded. |
| `Prospect` (4.5.15, 4.6.14) | One row per `AgencyID`, which stays when the prospect is no longer in the file. The record date is the batch date of the last file with the prospect. The update date and `BatchID` are from the last batch where the prospect was new or had a changed column. `IsCustomer` is true if a current customer that is active has the same name and address, compared with upper case. `MarketingNameplate` has no value if there are no tags. |
| `FactWatches` (4.5.12, 4.6.11) | One row per customer and security, which refers to the versions of the day when the watch was placed. `BatchID` is the batch of the latest change. |

Where the specification does not give an answer:

- The status of customers and accounts is written with upper case in all batches, the specification uses different casing for
  the first batch and the incremental batches.
- TPC-DI never has the same watch twice. Here the row keeps the date and versions from the first time the watch was placed, and
  the date removed is only set when the latest change was a removal.
- `isLowGrade` and `AddressLine2` of a company are "Not NULL" in the table definition (3.2.3), but 4.5.3 says that they are NULL when
  the rating is invalid and the address is blank. The expected output follows 4.5.3.
- `CompanyID` is written as in the files, with leading zeros. The table definition has it as a number.
- `PERatio` is "Not Null" in the table definition (3.2.11), but 4.5.11 says that it is NULL without earnings.
- `BatchID` of a prospect is the batch of the latest change of its values, a new record date does not change it.

Where the specification is not followed, since the benchmark is built in another way:

- A changed prospect creates a new version of the customer in TPC-DI (4.4.1.6.2), and an old version keeps the values it had from the
  prospect. The benchmark instead updates the current version of the customer, and old versions have no values from the prospect.
  This concerns around 3 customers per incremental batch with scale factor 1.

Not checked yet: the messages in `DImessages`, and the tables `DimBroker`, `DimDate`, `Industry`, `StatusType`, `TaxRate` and `TradeType`.
