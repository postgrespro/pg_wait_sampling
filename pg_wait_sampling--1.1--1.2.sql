/* contrib/pg_wait_sampling/pg_wait_sampling--1.1--1.2.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_wait_sampling UPDATE TO '1.2'" to load this file. \quit

CREATE FUNCTION pg_wait_sampling_get_instance (
	OUT event_type text,
	OUT event text,
	OUT count int8,
	OUT est_wait_time_ms int8
)
RETURNS SETOF record
AS 'MODULE_PATHNAME'
LANGUAGE C VOLATILE STRICT;

CREATE VIEW pg_wait_sampling_instance AS
	SELECT * FROM pg_wait_sampling_get_instance();

GRANT SELECT ON pg_wait_sampling_instance TO PUBLIC;
GRANT SELECT ON pg_wait_sampling_instance TO pg_monitor;
GRANT EXECUTE ON FUNCTION pg_wait_sampling_get_instance() TO pg_monitor;

CREATE FUNCTION pg_wait_sampling_reset_instance()
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C VOLATILE STRICT;

-- Allow superusers and members of pg_monitor to reset.
REVOKE ALL ON FUNCTION pg_wait_sampling_reset_instance() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_wait_sampling_reset_instance() TO pg_monitor;

CREATE FUNCTION pg_wait_sampling_get_pid (
	OUT pid int4,
	OUT event_type text,
	OUT event text,
	OUT count int8,
	OUT est_wait_time_ms int8
)
RETURNS SETOF record
AS 'MODULE_PATHNAME'
LANGUAGE C VOLATILE STRICT;

CREATE VIEW pg_wait_sampling_pid AS
	SELECT * FROM pg_wait_sampling_get_pid();

GRANT SELECT ON pg_wait_sampling_pid TO PUBLIC;
GRANT SELECT ON pg_wait_sampling_pid TO pg_monitor;
GRANT EXECUTE ON FUNCTION pg_wait_sampling_get_pid() TO pg_monitor;

CREATE FUNCTION pg_wait_sampling_reset_pid()
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C VOLATILE STRICT;

-- Allow superusers and members of pg_monitor to reset.
REVOKE ALL ON FUNCTION pg_wait_sampling_reset_pid() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_wait_sampling_reset_pid() TO pg_monitor;
