-- Страховочные часовые партиции для автоматического восстановления 24/7 при потере
-- или инвалидации слота репликации (WAL_AND_PARTITIONS.md).
-- Таблица outbox.messages_partitioned НЕ входит в publication outbox_wal_publication:
-- основной транспорт доставки — всегда логические WAL-сообщения OBX v1 (04-wal-messages.sql).
-- Идемпотентно. Выполняется от имени postgres на primary после 04-wal-messages.sql.

\connect outbox

-- ---------- 1. Партиционированная страховочная таблица (НЕ в publication) ----------

CREATE TABLE IF NOT EXISTS outbox.messages_partitioned
(
    id           bigint NOT NULL DEFAULT nextval('outbox.wal_messages_id_seq'::regclass),
    topic        varchar(255) NOT NULL,
    key          bytea NOT NULL,
    body         bytea NOT NULL,
    headers      varchar NOT NULL DEFAULT '{}',
    partition    integer NULL,
    producer_key varchar(255) NULL,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (created_at, id)
) PARTITION BY RANGE (created_at);

-- ---------- 2. Реестр часовых партиций (жизненный цикл и sealed_lsn) ----------

CREATE TABLE IF NOT EXISTS outbox.partition_registry
(
    partition_name  text PRIMARY KEY,
    hour_start      timestamptz NOT NULL UNIQUE,
    hour_end        timestamptz NOT NULL,
    sealed_lsn      pg_lsn NULL,
    sealed_timeline integer NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    sealed_at       timestamptz NULL
);

ALTER TABLE outbox.partition_registry
    ADD COLUMN IF NOT EXISTS sealed_timeline integer NULL;

-- ---------- 3. SECURITY DEFINER-функции обслуживания партиций ----------

CREATE OR REPLACE FUNCTION outbox.ensure_partitions(p_precreate_hours integer DEFAULT 48)
RETURNS TABLE(created_count integer, future_count integer)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, outbox
AS $$
DECLARE
    v_current_hour timestamptz := date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC';
    v_horizon      integer := GREATEST(COALESCE(p_precreate_hours, 48), 1);
    v_i            integer;
    v_hour_start   timestamptz;
    v_hour_end     timestamptz;
    v_part_name    text;
    v_created      integer := 0;
    v_future       integer := 0;
BEGIN
    PERFORM pg_catalog.pg_advisory_xact_lock(741852963);

    FOR v_i IN 0..v_horizon LOOP
        v_hour_start := v_current_hour + make_interval(hours => v_i);
        v_hour_end := v_hour_start + interval '1 hour';
        v_part_name := 'messages_' || to_char(v_hour_start AT TIME ZONE 'UTC', 'YYYYMMDD_HH24');

        IF to_regclass(format('outbox.%I', v_part_name)) IS NULL THEN
            BEGIN
                -- Создаём пустую таблицу отдельно и присоединяем через ATTACH PARTITION (SHARE UPDATE EXCLUSIVE на родителя
                -- в PG 12+ — не блокирует продовые INSERT/SELECT) с коротким lock_timeout на случай конкурентного DDL.
                SET LOCAL lock_timeout = '500ms';
                EXECUTE format(
                    'CREATE TABLE outbox.%I (LIKE outbox.messages_partitioned INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES)',
                    v_part_name);
                EXECUTE format(
                    'ALTER TABLE outbox.messages_partitioned ATTACH PARTITION outbox.%I FOR VALUES FROM (%L) TO (%L)',
                    v_part_name,
                    v_hour_start,
                    v_hour_end);
                v_created := v_created + 1;
            EXCEPTION
                WHEN lock_not_available THEN
                    EXIT;
            END;
        END IF;

        INSERT INTO outbox.partition_registry (partition_name, hour_start, hour_end)
        VALUES (v_part_name, v_hour_start, v_hour_end)
        ON CONFLICT (partition_name) DO NOTHING;
    END LOOP;

    SELECT count(*)::integer
    INTO v_future
    FROM outbox.partition_registry
    WHERE hour_start > v_current_hour
      AND to_regclass(format('outbox.%I', partition_name)) IS NOT NULL;

    RETURN QUERY SELECT v_created, v_future;
END;
$$;

CREATE OR REPLACE FUNCTION outbox.seal_closed_partitions(p_grace_minutes integer DEFAULT 5)
RETURNS integer
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, outbox
AS $$
DECLARE
    v_rec             record;
    v_sealed          integer := 0;
    v_sealed_lsn      pg_lsn;
    v_sealed_timeline integer;
BEGIN
    IF pg_catalog.pg_is_in_recovery() THEN
        RETURN 0;
    END IF;

    PERFORM pg_catalog.pg_advisory_xact_lock(741852963);

    FOR v_rec IN
        SELECT partition_name
        FROM outbox.partition_registry
        WHERE sealed_lsn IS NULL
          AND hour_end <= clock_timestamp() - make_interval(mins => GREATEST(COALESCE(p_grace_minutes, 5), 0))
        ORDER BY hour_start
    LOOP
        IF to_regclass(format('outbox.%I', v_rec.partition_name)) IS NULL THEN
            DELETE FROM outbox.partition_registry WHERE partition_name = v_rec.partition_name;
            CONTINUE;
        END IF;

        BEGIN
            SET LOCAL lock_timeout = '500ms';

            -- 1. Ждём завершения всех активных транзакций, пишущих именно в эту закрытую дочернюю партицию.
            --    Родительская таблица и активная партиция текущего часа при этом НЕ блокируются.
            EXECUTE format('LOCK TABLE outbox.%I IN ACCESS EXCLUSIVE MODE', v_rec.partition_name);

            -- 2. Физическая пломба: будущие INSERT в закрытую партицию мгновенно отклоняются (SQLSTATE 23514).
            --    NOT VALID не сканирует накопленные строки и оставляет их 100% читаемыми для SELECT при восстановлении.
            IF NOT EXISTS (
                SELECT 1
                FROM pg_catalog.pg_constraint c
                JOIN pg_catalog.pg_class r ON r.oid = c.conrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace
                WHERE n.nspname = 'outbox'
                  AND r.relname = v_rec.partition_name
                  AND c.conname = 'partition_sealed'
            ) THEN
                EXECUTE format(
                    'ALTER TABLE outbox.%I ADD CONSTRAINT partition_sealed CHECK (false) NOT VALID',
                    v_rec.partition_name);
            END IF;

            -- 3. Фиксируем sealed_lsn и WAL timeline ПОСЛЕ захвата ACCESS EXCLUSIVE и пломбы:
            --    безопасно даже при synchronous_commit = off, ни одна транзакция с большим LSN в этой ветке timeline не попадёт в эту партицию.
            v_sealed_lsn := pg_catalog.pg_current_wal_insert_lsn();
            v_sealed_timeline := ('x' || left(pg_catalog.pg_walfile_name(v_sealed_lsn), 8))::bit(32)::integer;

            UPDATE outbox.partition_registry
            SET sealed_lsn      = v_sealed_lsn,
                sealed_timeline = v_sealed_timeline,
                sealed_at       = clock_timestamp()
            WHERE partition_name = v_rec.partition_name;

            v_sealed := v_sealed + 1;
        EXCEPTION
            WHEN lock_not_available THEN
                -- Закрытая партиция ещё удерживается незавершённой транзакцией; повторим на следующем цикле.
                NULL;
        END;
    END LOOP;

    RETURN v_sealed;
END;
$$;

DROP FUNCTION IF EXISTS outbox.drop_delivered_partitions(pg_lsn, bigint, integer);

CREATE OR REPLACE FUNCTION outbox.drop_delivered_partitions(
    p_checkpoint_lsn             pg_lsn,
    p_expected_system_identifier bigint,
    p_expected_timeline          integer,
    p_retention_hours            integer DEFAULT 0
)
RETURNS integer
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, outbox
AS $$
DECLARE
    v_rec           record;
    v_live_sys_id   bigint;
    v_live_timeline integer;
    v_dropped       integer := 0;
BEGIN
    IF p_checkpoint_lsn IS NULL OR p_expected_system_identifier IS NULL OR p_expected_timeline IS NULL THEN
        RETURN 0;
    END IF;

    IF pg_catalog.pg_is_in_recovery() THEN
        RETURN 0;
    END IF;

    -- Атомарная проверка system_identifier и WAL timeline на том же узле/соединении до DROP TABLE
    -- (защита от TOCTOU при смене кластера, нестрогом failover или PITR на том же system_identifier).
    SELECT system_identifier INTO v_live_sys_id FROM pg_catalog.pg_control_system();
    IF v_live_sys_id IS DISTINCT FROM p_expected_system_identifier THEN
        RETURN 0;
    END IF;

    v_live_timeline := ('x' || left(pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_lsn()), 8))::bit(32)::integer;
    IF v_live_timeline IS DISTINCT FROM p_expected_timeline THEN
        RETURN 0;
    END IF;

    PERFORM pg_catalog.pg_advisory_xact_lock(741852963);

    FOR v_rec IN
        SELECT partition_name
        FROM outbox.partition_registry
        WHERE sealed_lsn IS NOT NULL
          AND sealed_timeline IS NOT NULL
          AND (
              sealed_timeline < p_expected_timeline
              OR (sealed_timeline = p_expected_timeline AND sealed_lsn <= p_checkpoint_lsn)
          )
          AND hour_end <= clock_timestamp() - make_interval(hours => GREATEST(COALESCE(p_retention_hours, 0), 0))
        ORDER BY hour_start
        LIMIT 1
    LOOP
        BEGIN
            -- Не более 1 партиции за транзакцию и короткий lock_timeout: DROP TABLE на прикреплённой партиции
            -- кратковременно требует ACCESS EXCLUSIVE на родителя, поэтому при конфликте сразу уступаем.
            SET LOCAL lock_timeout = '50ms';
            EXECUTE format('DROP TABLE IF EXISTS outbox.%I', v_rec.partition_name);
            DELETE FROM outbox.partition_registry WHERE partition_name = v_rec.partition_name;
            v_dropped := v_dropped + 1;
        EXCEPTION
            WHEN lock_not_available THEN
                EXIT;
        END;
    END LOOP;

    RETURN v_dropped;
END;
$$;

-- ---------- 4. Атомарная публикация: кадр OBX v1 в WAL + страховочная строка в партиции ----------

CREATE OR REPLACE FUNCTION outbox.publish_message(
    p_topic          varchar(255),
    p_key            bytea,
    p_body           bytea,
    p_headers        varchar      DEFAULT '{}',
    p_partition      integer      DEFAULT NULL,
    p_producer_key   varchar(255) DEFAULT NULL,
    p_created_at     timestamptz  DEFAULT clock_timestamp(),
    p_prefix         text         DEFAULT 'outbox',
    p_write_to_table boolean      DEFAULT true
)
RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, outbox
AS $$
DECLARE
    v_created_at timestamptz := coalesce(p_created_at, clock_timestamp());
    v_id         bigint;
BEGIN
    v_id := outbox.emit_message(
        p_topic        => p_topic,
        p_key          => p_key,
        p_body         => p_body,
        p_headers      => p_headers,
        p_partition    => p_partition,
        p_producer_key => p_producer_key,
        p_created_at   => v_created_at,
        p_prefix       => p_prefix);

    IF p_write_to_table THEN
        INSERT INTO outbox.messages_partitioned
            (id, topic, key, body, headers, partition, producer_key, created_at)
        VALUES
            (v_id, p_topic, coalesce(p_key, ''::bytea), coalesce(p_body, ''::bytea),
             coalesce(p_headers, '{}'), p_partition, p_producer_key, v_created_at);
    END IF;

    RETURN v_id;
END;
$$;

-- ---------- 5. Минимальные права ролей ----------

REVOKE ALL ON TABLE outbox.messages_partitioned FROM PUBLIC;
REVOKE ALL ON TABLE outbox.partition_registry FROM PUBLIC;

GRANT USAGE ON SCHEMA outbox TO sys_replication;
GRANT SELECT ON TABLE outbox.messages_partitioned TO sys_replication;
GRANT SELECT ON TABLE outbox.partition_registry TO sys_replication;

GRANT INSERT ON TABLE outbox.messages_partitioned TO sys_writer;

REVOKE ALL ON FUNCTION outbox.ensure_partitions(integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION outbox.seal_closed_partitions(integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION outbox.drop_delivered_partitions(pg_lsn, bigint, integer, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION outbox.publish_message(varchar, bytea, bytea, varchar, integer, varchar, timestamptz, text, boolean) FROM PUBLIC;

GRANT EXECUTE ON FUNCTION outbox.ensure_partitions(integer) TO sys_replication;
GRANT EXECUTE ON FUNCTION outbox.seal_closed_partitions(integer) TO sys_replication;
GRANT EXECUTE ON FUNCTION outbox.drop_delivered_partitions(pg_lsn, bigint, integer, integer) TO sys_replication;
GRANT EXECUTE ON FUNCTION outbox.publish_message(varchar, bytea, bytea, varchar, integer, varchar, timestamptz, text, boolean) TO sys_writer;

-- ---------- 6. Первичное предсоздание текущей и 48 будущих часовых партиций ----------

SELECT * FROM outbox.ensure_partitions(48);
