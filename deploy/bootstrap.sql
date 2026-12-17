-- Only for the isolated Compose demo. No host PostgreSQL port is published.
CREATE ROLE platform_api NOLOGIN;
CREATE ROLE platform_worker NOLOGIN;
CREATE ROLE platform_configure NOLOGIN;
CREATE ROLE api_login LOGIN PASSWORD 'demo-api' IN ROLE platform_api;
CREATE ROLE worker_login LOGIN PASSWORD 'demo-worker' IN ROLE platform_worker;
CREATE ROLE config_login LOGIN PASSWORD 'demo-config' IN ROLE platform_configure;
