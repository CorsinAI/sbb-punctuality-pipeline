-- 03_dim_line.sql - parameter: @day DATE (operating day)
-- Adds lines that appear for the first time in the day's fact rows. Never updates
-- or deletes: line_key is a hash of all attributes, so a line cannot change, only
-- a new one can appear. Idempotent: a rerun finds nothing new.

MERGE dim_line AS d
USING (
  SELECT
    line_key,
    ANY_VALUE(betreiber_abk) AS betreiber_abk,
    ANY_VALUE(produkt_id)    AS produkt_id,
    ANY_VALUE(linien_text)   AS linien_text
  FROM fact_stop_event
  WHERE betriebstag = @day
  GROUP BY line_key
) AS f
ON d.line_key = f.line_key
WHEN NOT MATCHED THEN
  INSERT (line_key, betreiber_abk, produkt_id, linien_text)
  VALUES (f.line_key, f.betreiber_abk, f.produkt_id, f.linien_text);
