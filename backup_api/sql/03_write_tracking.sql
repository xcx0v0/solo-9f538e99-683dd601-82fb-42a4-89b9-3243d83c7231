-- 增量复用的写入计数元数据（幂等；与 app/pg_backend.py 的 ensure_tracking 等价）
--
-- 设计：语句级触发器把每张业务表的 DML 在与业务写入同一个事务里 +1，
-- 因此 backup_ctl.table_write_counters 只反映"已提交"的写入；
-- 未提交或已回滚的写入不计数，不妨碍复用。
-- 备份判定只读这张小表与系统目录，不扫描业务表。

CREATE SCHEMA IF NOT EXISTS backup_ctl;

CREATE TABLE IF NOT EXISTS backup_ctl.table_write_counters (
    table_name  text PRIMARY KEY,
    write_count bigint NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS backup_ctl.tracked_tables (
    table_name text PRIMARY KEY
);

CREATE OR REPLACE FUNCTION backup_ctl.track_table_write() RETURNS trigger
LANGUAGE plpgsql AS $func$
BEGIN
    INSERT INTO backup_ctl.table_write_counters(table_name, write_count)
    VALUES (TG_TABLE_NAME, 1)
    ON CONFLICT (table_name)
    DO UPDATE SET write_count = table_write_counters.write_count + 1;
    RETURN NULL;
END;
$func$;

-- 为 tracked_tables 里登记、且当前缺少计数触发器的表补挂触发器（幂等）
CREATE OR REPLACE FUNCTION backup_ctl.ensure_triggers() RETURNS void
LANGUAGE plpgsql AS $func$
DECLARE
    t text;
BEGIN
    FOR t IN SELECT table_name FROM backup_ctl.tracked_tables LOOP
        IF to_regclass('public.' || t) IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM pg_trigger
            WHERE tgname = 'backup_ctl_track_write'
              AND tgrelid = ('public.' || t)::regclass
        ) THEN
            EXECUTE format(
                'CREATE TRIGGER backup_ctl_track_write
                 AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON public.%I
                 FOR EACH STATEMENT EXECUTE FUNCTION backup_ctl.track_table_write()',
                t);
        END IF;
    END LOOP;
END;
$func$;

-- 表被 DROP/重建后自动重挂计数触发器（建事件触发器需要超级用户）
CREATE OR REPLACE FUNCTION backup_ctl.reattach_after_ddl() RETURNS event_trigger
LANGUAGE plpgsql AS $func$
BEGIN
    PERFORM backup_ctl.ensure_triggers();
END;
$func$;

DROP EVENT TRIGGER IF EXISTS backup_ctl_reattach;
CREATE EVENT TRIGGER backup_ctl_reattach ON ddl_command_end
WHEN TAG IN ('CREATE TABLE', 'CREATE TABLE AS', 'SELECT INTO', 'ALTER TABLE')
EXECUTE FUNCTION backup_ctl.reattach_after_ddl();

-- 登记本服务固定导出的两张表并挂触发器
INSERT INTO backup_ctl.tracked_tables(table_name)
VALUES ('publish_orders'), ('publish_order_details')
ON CONFLICT DO NOTHING;

SELECT backup_ctl.ensure_triggers();
