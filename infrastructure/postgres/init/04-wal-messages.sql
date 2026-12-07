-- Доставка сообщений через WAL (pg_logical_emit_message, формат OBX v1):
-- последовательность идентификаторов, SECURITY DEFINER-функции записи,
-- пустая publication и права писателя (README «Источник событий: логические
-- WAL-сообщения»).
-- Идемпотентно. Выполняется от имени postgres на primary.

\connect outbox

-- ---------- 1. Последовательность идентификаторов для WAL-сообщений ----------

CREATE SEQUENCE IF NOT EXISTS outbox.wal_messages_id_seq;

-- ---------- 2. SECURITY DEFINER-функции записи в WAL (формат OBX v1) ----------

CREATE OR REPLACE FUNCTION outbox.emit_frame(
    p_frame  bytea,
    p_prefix text DEFAULT 'outbox'
)
RETURNS pg_lsn
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, outbox
AS $$
    SELECT pg_catalog.pg_logical_emit_message(true, p_prefix, p_frame);
$$;

CREATE OR REPLACE FUNCTION outbox.emit_message(
    p_topic        varchar(255),
    p_key          bytea,
    p_body         bytea,
    p_headers      varchar      DEFAULT '{}',
    p_partition    integer      DEFAULT NULL,
    p_producer_key varchar(255) DEFAULT NULL,
    p_created_at   timestamptz  DEFAULT now(),
    p_prefix       text         DEFAULT 'outbox'
)
RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, outbox
AS $$
DECLARE
    v_id             bigint;
    v_created_at     timestamptz := coalesce(p_created_at, now());
    v_created_us     bigint;
    v_flags          integer := 0;
    v_topic_bytes    bytea;
    v_headers_bytes  bytea;
    v_producer_bytes bytea;
    v_key_bytes      bytea := coalesce(p_key, ''::bytea);
    v_body_bytes     bytea := coalesce(p_body, ''::bytea);
    v_frame          bytea;
BEGIN
    v_id := nextval('outbox.wal_messages_id_seq'::regclass);
    v_created_us := trunc(extract(epoch FROM v_created_at) * 1000000)::bigint;

    IF p_partition IS NOT NULL THEN
        v_flags := v_flags | 1;
    END IF;
    IF p_producer_key IS NOT NULL THEN
        v_flags := v_flags | 2;
    END IF;

    v_topic_bytes := convert_to(p_topic, 'UTF8');
    v_headers_bytes := convert_to(coalesce(p_headers, '{}'), 'UTF8');
    v_producer_bytes := CASE WHEN p_producer_key IS NOT NULL THEN convert_to(p_producer_key, 'UTF8') ELSE NULL END;

    -- Заголовок OBX v1 (8 байт): "OBX" (3 байта) + версия 0x01 (1 байт) + count=1 (int4 big-endian)
    v_frame := '\x4f425801'::bytea
        || int4send(1)
        || int8send(v_id)
        || int8send(v_created_us)
        || set_byte('\x00'::bytea, 0, v_flags)
        || CASE WHEN p_partition IS NOT NULL THEN int4send(p_partition) ELSE ''::bytea END
        || int4send(octet_length(v_topic_bytes)) || v_topic_bytes
        || int4send(octet_length(v_key_bytes)) || v_key_bytes
        || int4send(octet_length(v_body_bytes)) || v_body_bytes
        || int4send(octet_length(v_headers_bytes)) || v_headers_bytes
        || CASE WHEN v_producer_bytes IS NOT NULL THEN int4send(octet_length(v_producer_bytes)) || v_producer_bytes ELSE ''::bytea END;

    PERFORM pg_catalog.pg_logical_emit_message(true, p_prefix, v_frame);
    RETURN v_id;
END;
$$;

-- ---------- 3. Пустая publication ----------

SELECT 'CREATE PUBLICATION outbox_wal_publication WITH (publish = ''insert'')'
WHERE NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'outbox_wal_publication') \gexec

-- ---------- 4. Минимальные права роли писателя ----------

REVOKE ALL ON FUNCTION outbox.emit_frame(bytea, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION outbox.emit_message(varchar, bytea, bytea, varchar, integer, varchar, timestamptz, text) FROM PUBLIC;

GRANT EXECUTE ON FUNCTION outbox.emit_frame(bytea, text) TO sys_writer;
GRANT EXECUTE ON FUNCTION outbox.emit_message(varchar, bytea, bytea, varchar, integer, varchar, timestamptz, text) TO sys_writer;
