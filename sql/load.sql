CREATE EXTENSION pg_wait_sampling;

\d pg_wait_sampling_current
\d pg_wait_sampling_history
\d pg_wait_sampling_profile
\d pg_wait_sampling_instance
\d pg_wait_sampling_pid

DROP EXTENSION pg_wait_sampling;

CREATE EXTENSION pg_wait_sampling VERSION '1.1';
ALTER EXTENSION pg_wait_sampling UPDATE TO '1.2';
\d pg_wait_sampling_instance
\d pg_wait_sampling_pid

DROP EXTENSION pg_wait_sampling;
