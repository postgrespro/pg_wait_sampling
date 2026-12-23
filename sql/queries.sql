CREATE EXTENSION pg_wait_sampling;

WITH t as (SELECT sum(0) FROM pg_wait_sampling_current)
	SELECT sum(0) FROM generate_series(1, 2), t;

WITH t as (SELECT sum(0) FROM pg_wait_sampling_history)
	SELECT sum(0) FROM generate_series(1, 2), t;

WITH t as (SELECT sum(0) FROM pg_wait_sampling_profile)
	SELECT sum(0) FROM generate_series(1, 2), t;

WITH t as (SELECT sum(0) FROM pg_wait_sampling_instance)
	SELECT sum(0) FROM generate_series(1, 2), t;

WITH t as (SELECT sum(0) FROM pg_wait_sampling_pid)
	SELECT sum(0) FROM generate_series(1, 2), t;

-- Some dummy checks just to be sure that all our functions work and return something.
SELECT count(*) = 1 as test FROM pg_wait_sampling_get_current(pg_backend_pid());
SELECT count(*) >= 0 as test FROM pg_wait_sampling_get_profile();
SELECT count(*) >= 0 as test FROM pg_wait_sampling_get_history();
SELECT count(*) >= 0 as test FROM pg_wait_sampling_get_instance();
SELECT count(*) >= 0 as test FROM pg_wait_sampling_get_pid();
SELECT bool_and(count > 0 AND est_wait_time_ms >= count) IS NOT FALSE as test FROM pg_wait_sampling_instance;
SELECT bool_and(pid > 0 AND count > 0 AND est_wait_time_ms >= count) IS NOT FALSE as test FROM pg_wait_sampling_pid;

-- Check that a known wait is really collected and its time is estimated.
SELECT pg_sleep(1);
SELECT count > 0 AND est_wait_time_ms >= 500 as test FROM pg_wait_sampling_instance WHERE event = 'PgSleep';
SELECT count > 0 AND est_wait_time_ms >= 500 as test FROM pg_wait_sampling_pid WHERE event = 'PgSleep' AND pid = pg_backend_pid();

SELECT pg_wait_sampling_reset_profile();
SELECT pg_wait_sampling_reset_instance();
SELECT pg_wait_sampling_reset_pid();

-- Check that reset has cleared the wait collected above.
SELECT count(*) = 0 as test FROM pg_wait_sampling_instance WHERE event = 'PgSleep';
SELECT count(*) = 0 as test FROM pg_wait_sampling_pid WHERE event = 'PgSleep' AND pid = pg_backend_pid();

-- Check that idle processes are counted again after reset, although their wait
-- event hasn't changed.
SELECT pg_sleep(0.5);
SELECT count(*) > 0 as test FROM pg_wait_sampling_instance WHERE event_type = 'Activity';
SELECT count(*) > 0 as test FROM pg_wait_sampling_pid WHERE event_type = 'Activity';

-- Check that entries of a disconnected process are removed.
SELECT pg_sleep(0.5);
SELECT pg_backend_pid() as old_pid, count(*) > 0 as test FROM pg_wait_sampling_pid WHERE pid = pg_backend_pid() \gset
\echo :test
\c -
SELECT set_config('pgws_test.old_pid', :'old_pid', false) as dummy \gset
DO $$
BEGIN
	FOR i IN 1..100 LOOP
		EXIT WHEN NOT EXISTS (SELECT FROM pg_wait_sampling_pid
							  WHERE pid = current_setting('pgws_test.old_pid')::int);
		PERFORM pg_sleep(0.1);
	END LOOP;
END
$$;
SELECT count(*) = 0 as test FROM pg_wait_sampling_pid WHERE pid = :old_pid;

-- Verify pg_monitor privileges on aggregated views and reset functions.
SELECT has_table_privilege('pg_monitor', 'pg_wait_sampling_instance', 'SELECT')
   AND has_table_privilege('pg_monitor', 'pg_wait_sampling_pid', 'SELECT')
   AND has_function_privilege('pg_monitor', 'pg_wait_sampling_reset_instance()', 'EXECUTE')
   AND has_function_privilege('pg_monitor', 'pg_wait_sampling_reset_pid()', 'EXECUTE') as pg_monitor_privs;

DROP EXTENSION pg_wait_sampling;
