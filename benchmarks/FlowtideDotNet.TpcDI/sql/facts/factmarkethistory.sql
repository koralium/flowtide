-- The earnings of a quarter count for the four quarters after it.
-- It is done per company, since the company can have a new version during that time.
CREATE VIEW earnings_per_year_company AS
SELECT
  CompanyID,
  QuarterNumber,
  CAST(sum(FI_BASIC_EPS) AS decimal) AS YEAR_FI_BASIC_EPS
FROM (
  SELECT
    dc.CompanyID,
    fv.FI_YEAR * 4 + fv.FI_QTR + quartersLater AS QuarterNumber,
    fv.FI_BASIC_EPS
  FROM FinancialView fv
  INNER JOIN DimCompanyView dc
  ON fv.SK_CompanyID = dc.SK_CompanyID
  INNER JOIN UNNEST(list(1, 2, 3, 4)) quartersLater
) e
GROUP BY CompanyID, QuarterNumber;

CREATE VIEW security_with_company AS
SELECT
  ds.SK_SecurityID,
  ds.SK_CompanyID,
  ds.Symbol,
  ds.Dividend,
  ds.EffectiveDate,
  ds.EndDate,
  dc.CompanyID
FROM DimSecurityView ds
INNER JOIN DimCompanyView dc
ON ds.SK_CompanyID = dc.SK_CompanyID;

-- There is one row per security and day, so the last year is 365 rows, or 366 rows if it contains February 29.
CREATE VIEW markethistory_base AS
SELECT
  dm.DM_S_SYMB as DM_S_SYMB,
  DM_CLOSE as ClosePrice,
  DM_HIGH as DayHigh,
  DM_LOW as DayLow,
  DM_VOL as Volume,
  DM_DATE as DM_DATE,
  datediff('DAY', timestamp_add('YEAR', -1, DM_DATE), DM_DATE) as DaysInYear,
  min_by(
	  named_struct(
		  'low', dm.DM_LOW, 
		  'date', dm.DM_DATE
	  ), DM_LOW) OVER (PARTITION BY dm.DM_S_SYMB ORDER BY dm.DM_DATE ROWS BETWEEN 364 PRECEDING AND CURRENT ROW) as YearLow,
  MAX_BY(named_struct(
		  'high', dm.DM_HIGH, 
		  'date', dm.DM_DATE
	  ), DM_HIGH) OVER (PARTITION BY dm.DM_S_SYMB ORDER BY dm.DM_DATE ROWS BETWEEN 364 PRECEDING AND CURRENT ROW) as YearHigh,
  min_by(
	  named_struct(
		  'low', dm.DM_LOW, 
		  'date', dm.DM_DATE
	  ), DM_LOW) OVER (PARTITION BY dm.DM_S_SYMB ORDER BY dm.DM_DATE ROWS BETWEEN 365 PRECEDING AND CURRENT ROW) as LeapYearLow,
  MAX_BY(named_struct(
		  'high', dm.DM_HIGH, 
		  'date', dm.DM_DATE
	  ), DM_HIGH) OVER (PARTITION BY dm.DM_S_SYMB ORDER BY dm.DM_DATE ROWS BETWEEN 365 PRECEDING AND CURRENT ROW) as LeapYearHigh,
  BatchID
FROM dailymarket_raw dm;

CREATE VIEW markethistory_year AS
SELECT
  DM_S_SYMB,
  ClosePrice,
  DayHigh,
  DayLow,
  Volume,
  DM_DATE,
  CASE WHEN DaysInYear = 366 THEN LeapYearLow ELSE YearLow END as YearLow,
  CASE WHEN DaysInYear = 366 THEN LeapYearHigh ELSE YearHigh END as YearHigh,
  BatchID
FROM markethistory_base;

CREATE VIEW FactMarketHistoryView AS
SELECT
  ds.SK_SecurityID,
  ds.SK_CompanyID,
  CAST(timestamp_format(mh.DM_DATE, 'yyyyMMdd') as INT) as SK_DateID,
  mh.ClosePrice / YEAR_FI_BASIC_EPS as PERatio,
  ds.Dividend / mh.ClosePrice * 100 as Yield,
  mh.DM_S_SYMB,
  mh.YearHigh.high as FiftyTwoWeekHigh,
  CAST(timestamp_format(mh.YearHigh.date, 'yyyyMMdd') as INT) as SK_FiftyTwoWeekHighDate,
  mh.YearLow.low as FiftyTwoWeekLow,
  CAST(timestamp_format(mh.YearLow.date, 'yyyyMMdd') as INT) as SK_FiftyTwoWeekLowDate,
  ClosePrice,
  DayHigh,
  DayLow,
  Volume,
  mh.BatchID
FROM markethistory_year mh
INNER JOIN security_with_company ds
ON ds.Symbol = mh.DM_S_SYMB AND
mh.DM_DATE >= ds.EffectiveDate AND
mh.DM_DATE < ds.EndDate
LEFT JOIN earnings_per_year_company epyc
ON epyc.CompanyID = ds.CompanyID AND
epyc.QuarterNumber = timestamp_extract('YEAR', mh.DM_DATE) * 4 + timestamp_extract('QUARTER', mh.DM_DATE);

INSERT INTO sink.FactMarketHistory
SELECT * FROM FactMarketHistoryView;