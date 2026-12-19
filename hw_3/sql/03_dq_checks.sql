DO $$
DECLARE
    v_total_rows INT;
    v_distinct_keys INT;
    v_null_cnt INT;
    v_mart_precip NUMERIC(10, 2);
    v_ods_precip NUMERIC(10, 2);
    v_mart_hours INT;
    v_ods_hours INT;
BEGIN
    SELECT COUNT(*), COUNT(DISTINCT (city, obs_date))
    INTO v_total_rows, v_distinct_keys
    FROM dm.daily_weather_summary;

    IF v_total_rows = 0 OR v_total_rows <> v_distinct_keys THEN
        RAISE EXCEPTION 'DQ FAIL: нарушена уникальность ключа или витрина пуста (rows=%, distinct=%)', v_total_rows, v_distinct_keys;
    END IF;

    SELECT COUNT(*)
    INTO v_null_cnt
    FROM dm.daily_weather_summary
    WHERE city IS NULL OR obs_date IS NULL OR avg_temp_c IS NULL OR total_precipitation_mm IS NULL;

    IF v_null_cnt > 0 THEN
        RAISE EXCEPTION 'DQ FAIL: найдены NULL в обязательных полях (%)', v_null_cnt;
    END IF;

    SELECT COALESCE(SUM(total_precipitation_mm), 0), COALESCE(SUM(hours_count), 0)
    INTO v_mart_precip, v_mart_hours
    FROM dm.daily_weather_summary;

    SELECT COALESCE(SUM(precipitation_mm), 0), COUNT(*)
    INTO v_ods_precip, v_ods_hours
    FROM ods.ods_weather_hourly;

    IF v_mart_precip <> v_ods_precip OR v_mart_hours <> v_ods_hours THEN
        RAISE EXCEPTION 'DQ FAIL: расхождение с ODS (precip mart=% vs ods=%, hours mart=% vs ods=%)',
            v_mart_precip, v_ods_precip, v_mart_hours, v_ods_hours;
    END IF;

    RAISE NOTICE 'DQ PASS: rows=%, distinct_keys=%, total_hours=%, total_precip_mm=%',
        v_total_rows, v_distinct_keys, v_mart_hours, v_mart_precip;
END $$;
