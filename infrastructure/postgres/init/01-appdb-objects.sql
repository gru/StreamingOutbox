-- Прикладная БД outbox и схема функций записи WAL-сообщений (README «Права ролей»).

SELECT 'CREATE DATABASE outbox' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'outbox') \gexec

REVOKE ALL ON DATABASE postgres FROM PUBLIC;

\connect outbox

CREATE SCHEMA IF NOT EXISTS outbox;

REVOKE ALL ON DATABASE outbox FROM PUBLIC;
GRANT CONNECT ON DATABASE outbox TO sys_writer;
GRANT CONNECT ON DATABASE outbox TO sys_replication;
GRANT CONNECT ON DATABASE outbox TO sys_monitor;

-- PUBLIC не получает ничего: USAGE на схему — только пишущей стороне
-- (вызов outbox.emit_*); стримингу pgoutput прав на схему не нужно.
REVOKE ALL ON SCHEMA outbox FROM PUBLIC;
GRANT USAGE ON SCHEMA outbox TO sys_writer;
