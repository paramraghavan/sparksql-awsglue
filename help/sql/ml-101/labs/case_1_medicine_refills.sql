-- Use case 1. Which patients are running out of medicine? SQL only, no model.
-- All data is invented. Run: python case_1_medicine_refills.py

-- [data]
CREATE OR REPLACE TABLE fills AS
SELECT * FROM (VALUES
  ('P1', DATE '2025-01-01', 30), ('P1', DATE '2025-01-31', 30), ('P1', DATE '2025-03-02', 30),
  ('P2', DATE '2025-01-01', 30), ('P2', DATE '2025-02-20', 30),
  ('P3', DATE '2025-01-01', 30), ('P3', DATE '2025-01-21', 30), ('P3', DATE '2025-02-20', 40)
) t(patient_id, fill_date, days_supply);
-- [/data]

-- [pdc]
WITH covered AS (                        -- one row for each day a patient had medicine
  SELECT DISTINCT patient_id,
         unnest(generate_series(fill_date, fill_date + (days_supply - 1)::INT,
                                INTERVAL 1 DAY))::DATE AS day
  FROM fills
),
period AS (
  SELECT patient_id, min(fill_date) AS first_day, DATE '2025-03-31' AS last_day
  FROM fills
  GROUP BY patient_id
)
SELECT p.patient_id,
       date_diff('day', first_day, last_day) + 1           AS days_in_period,
       count(c.day)                                        AS days_covered,
       round(count(c.day) / (date_diff('day', first_day, last_day) + 1), 2) AS pdc,
       CASE WHEN pdc < 0.80 THEN 'call the patient' ELSE 'ok' END AS action
FROM period p
LEFT JOIN covered c
  ON c.patient_id = p.patient_id AND c.day <= p.last_day
GROUP BY p.patient_id, first_day, last_day
ORDER BY pdc;
-- [/pdc]
