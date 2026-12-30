CREATE VIEW TaxRateView AS
SELECT
  TX_ID,
  TX_NAME,
  CAST(TX_RATE AS decimal) AS TX_RATE
FROM taxrate_raw;

INSERT INTO sink.TaxRate
SELECT * FROM TaxRateView;