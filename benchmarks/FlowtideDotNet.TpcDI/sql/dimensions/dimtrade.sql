-- The changes of a trade have a status and a time, its other values are in TradeState.
-- In batch 1 the changes are in the trade history and the values in the trade. They are put together by the group by below,
-- so the trade does not have to be joined with its history.
CREATE VIEW trade_all AS
SELECT
  TH_T_ID as TradeID,
  TH_ST_ID as StatusID,
  TH_DTS as DTS,
  NULL as TradeState,
  1 as BatchID
FROM tradehistory_raw
UNION ALL
SELECT
  T_ID as TradeID,
  NULL as StatusID,
  NULL as DTS,
  named_struct(
    'TradeTypeID', T_TT_ID,
    'IsCash', CASE WHEN T_IS_CASH = '1' THEN true ELSE false END,
    'Symbol', T_S_SYMB,
    'Quantity', T_QTY,
    'BidPrice', T_BID_PRICE,
    'CustomerAccountId', CAST(T_CA_ID as INT),
    'ExecName', T_EXEC_NAME,
    'TradePrice', T_TRADE_PRICE,
    'Charge', T_CHRG,
    'Commision', T_COMM,
    'Tax', T_TAX
  ) as TradeState,
  1 as BatchID
FROM trade_batch1_raw
UNION ALL
SELECT
  T_ID as TradeID,
  T_ST_ID as StatusID,
  T_DTS as DTS,
  named_struct(
    'TradeTypeID', T_TT_ID,
    'IsCash', CASE WHEN T_IS_CASH = '1' THEN true ELSE false END,
    'Symbol', T_S_SYMB,
    'Quantity', T_QTY,
    'BidPrice', T_BID_PRICE,
    'CustomerAccountId', CAST(T_CA_ID as INT),
    'ExecName', T_EXEC_NAME,
    'TradePrice', T_TRADE_PRICE,
    'Charge', T_CHRG,
    'Commision', T_COMM,
    'Tax', T_TAX
  ) as TradeState,
  BatchID
FROM trade_incremental_raw;

CREATE VIEW trade_latest AS
SELECT
  TradeID,
  -- Get the latest state of each trade, the values from batch 1 are older than all changes
  MAX_BY(StatusID, DTS) as StatusID,
  MAX_BY(TradeState, COALESCE(DTS, CAST('1900-01-01' as TIMESTAMP))) FILTER (WHERE TradeState IS NOT NULL) as latest_state,
  MIN(DTS) FILTER (WHERE StatusID = 'SBMT') as SubmitDTS,
  MIN(DTS) FILTER (WHERE StatusID = 'PNDG') as PendingDTS,
  MIN(DTS) FILTER (WHERE StatusID IN ('CMPT', 'CNCL')) as RawCloseDTS,
  -- Find the first occurance for PTS (used to join dim tables) and batchId since it should be the first occurance
  MIN_BY(named_struct('DTS', DTS, 'BatchID', BatchID), DTS) as FirstOccurance
FROM trade_all
GROUP BY TradeID;

-- The joins below only become a multi join if their keys are columns, not values inside a struct
CREATE VIEW trade_latest_flat AS
SELECT
  TradeID,
  CASE
    -- A market order is created when it is submitted, a limit order when it is pending
    WHEN latest_state.TradeTypeID IN ('TMB', 'TMS') AND SubmitDTS IS NOT NULL AND (PendingDTS IS NULL OR SubmitDTS < PendingDTS) THEN SubmitDTS
    ELSE PendingDTS
  END as RawCreateDTS,
  RawCloseDTS,
  FirstOccurance.DTS as FirstDTS,
  FirstOccurance.BatchID as BatchID,
  StatusID,
  latest_state.TradeTypeID as TradeTypeID,
  latest_state.IsCash as IsCash,
  latest_state.Symbol as Symbol,
  latest_state.Quantity as Quantity,
  latest_state.BidPrice as BidPrice,
  latest_state.CustomerAccountId as CustomerAccountId,
  latest_state.ExecName as ExecName,
  latest_state.TradePrice as TradePrice,
  latest_state.Charge as Charge,
  latest_state.Commision as Commision,
  latest_state.Tax as Tax
FROM trade_latest;

CREATE VIEW DimTradeView AS
SELECT
  TradeID,
  da.SK_BrokerID,
  CAST(timestamp_format(RawCreateDTS, 'yyyyMMdd') as INT) as SK_CreateDateID,
  CAST(timestamp_format(RawCreateDTS, 'HHmmss') as INT) as SK_CreateTimeID,
  CAST(timestamp_format(RawCloseDTS, 'yyyyMMdd') as INT) as SK_CloseDateID,
  CAST(timestamp_format(RawCloseDTS, 'HHmmss') as INT) as SK_CloseTimeID,
  st.ST_NAME as Status,
  tt.TT_NAME as Type,
  tl.IsCash as IsCashFlag,
  ds.SK_SecurityID as SK_SecurityID,
  ds.SK_CompanyID as SK_CompanyID,
  tl.Quantity,
  tl.BidPrice,
  da.SK_AccountID as SK_AccountID,
  da.SK_CustomerID as SK_CustomerID,
  tl.ExecName as ExecutedBy,
  tl.TradePrice,
  CHECK_VALUE(
    tl.Charge,
    tl.Charge is null OR (tl.Charge < (tl.Quantity * tl.BidPrice)),
    'T_ID = {TradeID}, T_CHRG = {Charge}',
    TradeID,
    tl.Charge,
    messageText => 'Invalid trade fee',
    MessageSource => 'DimTrade'
  ) as Fee,
  CHECK_VALUE(
    tl.Commision,
    tl.Commision is null OR (tl.Commision < (tl.Quantity * tl.BidPrice)),
    'T_ID = {TradeID}, T_COMM = {Commision}',
    TradeID,
    tl.Commision,
    messageText => 'Invalid trade commission',
    MessageSource => 'DimTrade'
  ) AS Commision,
  tl.Tax,
  tl.BatchID
FROM trade_latest_flat tl
INNER JOIN StatusTypeView st
ON tl.StatusID = st.ST_ID
INNER JOIN TradeTypeView tt
ON tl.TradeTypeID = tt.TT_ID
INNER JOIN DimSecurityView ds
ON tl.Symbol = ds.Symbol AND
tl.FirstDTS >= ds.EffectiveDate AND
tl.FirstDTS < ds.EndDate
INNER JOIN DimAccountView da
ON tl.CustomerAccountId = da.AccountID AND
tl.FirstDTS >= da.EffectiveDate AND
tl.FirstDTS < da.EndDate;

INSERT INTO sink.DimTrade
SELECT * FROM DimTradeView;