-- ---------- 3. Пустая publication ----------

DO
$$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = '$publication$') THEN
        EXECUTE format('CREATE PUBLICATION %I WITH (publish = ''insert'')', '$publication$');
    END IF;
END
$$;
