-- Read-only role for the ops agent: can only SELECT meta._run_history
CREATE ROLE ops_agent LOGIN;
GRANT CONNECT ON DATABASE climate TO ops_agent;
GRANT USAGE ON SCHEMA meta TO ops_agent;
GRANT SELECT ON meta._run_history TO ops_agent;