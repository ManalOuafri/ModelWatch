-- Tables de test pour serving (même schéma que scripts/publish_serving.py), sans Spark.
-- Même logique que scripts/mock_gold.py (T0.8) : 20 zones, 01/12/2024–28/02/2025,
-- dérive après le 05/01/2025, v2 candidate à partir du 20/01/2025.
\set ON_ERROR_STOP 1
SELECT setseed(0.42);
CREATE SCHEMA IF NOT EXISTS serving;
DROP TABLE IF EXISTS serving.zones, serving.model_versions, serving.monitoring_hourly,
  serving.predictions_minute, serving.scoring_activity CASCADE;

CREATE TABLE serving.zones(zone_id int, borough text, zone text, service_zone text);
INSERT INTO serving.zones VALUES
 (237,'Manhattan','Upper East Side South','Yellow Zone'),(161,'Manhattan','Midtown Center','Yellow Zone'),
 (236,'Manhattan','Upper East Side North','Yellow Zone'),(162,'Manhattan','Midtown East','Yellow Zone'),
 (230,'Manhattan','Times Sq/Theatre District','Yellow Zone'),(186,'Manhattan','Penn Station/Madison Sq West','Yellow Zone'),
 (142,'Manhattan','Lincoln Square East','Yellow Zone'),(170,'Manhattan','Murray Hill','Yellow Zone'),
 (132,'Queens','JFK Airport','Airports'),(239,'Manhattan','Upper West Side South','Yellow Zone'),
 (163,'Manhattan','Midtown North','Yellow Zone'),(234,'Manhattan','Union Sq','Yellow Zone'),
 (68,'Manhattan','East Chelsea','Yellow Zone'),(141,'Manhattan','Lenox Hill West','Yellow Zone'),
 (79,'Manhattan','East Village','Yellow Zone'),(48,'Manhattan','Clinton East','Yellow Zone'),
 (138,'Queens','LaGuardia Airport','Airports'),(249,'Manhattan','West Village','Yellow Zone'),
 (107,'Manhattan','Gramercy','Yellow Zone'),(113,'Manhattan','Greenwich Village North','Yellow Zone');

CREATE TABLE serving.model_versions(model_version text, model_type text, trained_at timestamp, train_period text,
  mae_test double precision, rmse_test double precision, f1_test double precision, pr_auc_test double precision, status text);
INSERT INTO serving.model_versions VALUES
 ('duration_gbt-v1','regression','2026-12-06 14:00','2024-10-01/2024-12-03',4.60,7.26,NULL,NULL,'production'),
 ('duration_gbt-v2','regression','2026-12-10 21:00','2025-01-06/2025-01-31',3.43,5.57,NULL,NULL,'candidate'),
 ('duration_rf-v1','regression','2026-12-05 18:00','2024-10-01/2024-12-03',4.92,7.71,NULL,NULL,'retired'),
 ('degradation_lr-v2','classification','2026-12-10 19:00','2024-12-04/2025-02-02',NULL,NULL,0.670,0.723,'production');

CREATE TABLE serving.monitoring_hourly(window_start timestamp, pu_zone_id int, model_version text, n_trips bigint,
  n_with_actual bigint, coverage double precision, mae double precision, rmse double precision, psi double precision,
  risk_score double precision, alert boolean);

WITH w(zone_id, weight) AS (VALUES (237,1.00),(161,.95),(236,.95),(162,.85),(230,.85),(186,.80),(142,.75),(170,.75),
  (132,.70),(239,.70),(163,.65),(234,.65),(68,.60),(141,.60),(79,.55),(48,.55),(138,.50),(249,.45),(107,.45),(113,.40)),
h AS (SELECT generate_series('2024-12-01'::timestamp,'2025-02-28 23:00','1 hour') AS ws),
v(model_version, base, thr, start_ts) AS (VALUES ('duration_gbt-v1',4.5,5.98,'2024-12-01'::timestamp),
                                              ('duration_gbt-v2',3.6,4.46,'2025-01-20'::timestamp)),
g AS (
  SELECT h.ws, w.zone_id, v.model_version, v.thr,
    GREATEST(0, round(w.weight * 70 * (0.25 + 0.75 * power(sin(pi() * extract(hour from h.ws) / 24), 2))
          * (0.75 + 0.5 * random())))::bigint AS n,
    CASE WHEN v.model_version = 'duration_gbt-v1' THEN
      v.base + CASE WHEN h.ws >= '2025-01-05' THEN LEAST(2.2, extract(epoch from h.ws - '2025-01-05'::timestamp)/86400/3*2.2) ELSE 0 END
      ELSE v.base END
      + CASE WHEN w.zone_id IN (132,138) THEN 3.5 ELSE 0 END + (random() - 0.5) * 1.6 AS mae,
    CASE WHEN v.model_version = 'duration_gbt-v1' AND h.ws >= '2025-01-05' THEN 0.30 ELSE 0.05 END + random() * 0.08 AS psi,
    CASE WHEN v.model_version = 'duration_gbt-v1' AND h.ws >= '2025-01-05' THEN 0.75 ELSE 0.35 END + (random() - 0.5) * 0.3 AS risk
  FROM h CROSS JOIN w CROSS JOIN v WHERE h.ws >= v.start_ts)
INSERT INTO serving.monitoring_hourly
SELECT ws, zone_id, model_version, n,
  CASE WHEN ws > '2025-02-28 20:00' THEN 0 ELSE n END,
  CASE WHEN ws > '2025-02-28 20:00' OR n = 0 THEN 0 ELSE 1 END,
  CASE WHEN ws > '2025-02-28 20:00' OR n = 0 THEN NULL ELSE mae END,
  CASE WHEN ws > '2025-02-28 20:00' OR n = 0 THEN NULL ELSE mae * 1.55 END,
  CASE WHEN n < 30 THEN NULL ELSE psi END, LEAST(0.99, GREATEST(0.01, risk)),
  (ws <= '2025-02-28 20:00' AND n >= 30 AND mae > thr)
FROM g;

-- Zone 0 = toutes zones (agrégat pondéré).
INSERT INTO serving.monitoring_hourly
SELECT m.window_start, 0, m.model_version, SUM(n_trips), SUM(n_with_actual),
  COALESCE(SUM(n_with_actual)::float / NULLIF(SUM(n_trips), 0), 0),
  SUM(mae * n_with_actual) / NULLIF(SUM(CASE WHEN mae IS NOT NULL THEN n_with_actual END), 0) AS mae,
  SUM(rmse * n_with_actual) / NULLIF(SUM(CASE WHEN rmse IS NOT NULL THEN n_with_actual END), 0),
  AVG(psi), AVG(risk_score), false
FROM serving.monitoring_hourly m GROUP BY m.window_start, m.model_version;
UPDATE serving.monitoring_hourly m SET alert = (m.n_with_actual >= 30 AND m.mae > v.mae_test * 1.3)
FROM serving.model_versions v WHERE m.pu_zone_id = 0 AND v.model_version = m.model_version;

CREATE TABLE serving.predictions_minute(minute_start timestamp, model_version text, n_trips bigint, n_with_actual bigint,
  mae double precision, bias double precision, predicted_avg double precision, actual_avg double precision);
INSERT INTO serving.predictions_minute
SELECT m.window_start + make_interval(mins => k), m.model_version,
  GREATEST(0, round(m.n_trips / 60.0 * (0.7 + 0.6 * random())))::bigint AS n,
  GREATEST(0, round(m.n_with_actual / 60.0 * (0.7 + 0.6 * random())))::bigint,
  m.mae + (random() - 0.5) * 1.2,
  CASE WHEN m.model_version = 'duration_gbt-v1' THEN
    CASE WHEN m.window_start >= '2025-01-05' THEN 2.7 ELSE -2.1 END ELSE -0.3 END + (random() - 0.5) * 1.5,
  14 + (random() - 0.5) * 3, 13.5 + (random() - 0.5) * 3
FROM serving.monitoring_hourly m CROSS JOIN generate_series(0, 59) k
WHERE m.pu_zone_id = 0 AND m.n_trips > 0;
UPDATE serving.predictions_minute SET mae = NULL, bias = NULL, actual_avg = NULL WHERE n_with_actual = 0;

CREATE TABLE serving.scoring_activity(scored_minute timestamp, model_version text, n_scored bigint);
INSERT INTO serving.scoring_activity
SELECT date_trunc('minute', now()::timestamp) - make_interval(mins => k), 'duration_gbt-v1', (40 + random() * 30)::bigint
FROM generate_series(0, 120) k;

SELECT 'monitoring_hourly' t, count(*) FROM serving.monitoring_hourly
UNION ALL SELECT 'predictions_minute', count(*) FROM serving.predictions_minute;
