-- Agendamento da manutencao do pg_partman (rodar DEPOIS do schema.sql, no mesmo banco).
-- O pg_cron so pode ser criado no banco definido em cron.database_name:
--   Supabase: ja e o banco "postgres", nada a fazer.
--   Neon: ajuste o compute com cron.database_name = 'neondb' (e pg_cron nas preload
--         libraries) e reinicie o compute antes de rodar este arquivo.
-- Horario do pg_cron e UTC: 03:00 UTC = 00:00 de Brasilia.

CREATE EXTENSION IF NOT EXISTS pg_cron;

SELECT cron.unschedule(jobid) FROM cron.job WHERE jobname = 'partman-manutencao';

SELECT cron.schedule('partman-manutencao', '0 3 * * *', $$CALL partman.run_maintenance_proc()$$);
