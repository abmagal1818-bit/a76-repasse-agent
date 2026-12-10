-- Sessao do WhatsApp guardada por arquivo (backup incremental).
-- So adiciona uma tabela nova; nao mexe em whatsapp_auth_state.
create table if not exists public.whatsapp_auth_arquivos (
    state_id text not null,
    arquivo text not null,
    conteudo text not null,
    hash text not null,
    atualizado_em timestamptz not null default now(),
    primary key (state_id, arquivo)
);
alter table public.whatsapp_auth_arquivos enable row level security;
-- Sem policies: so a service role (o robo) le e grava.

-- Para voltar ao codigo antigo (rollback), antes de publicar a versao antiga,
-- reconstruir a linha unica a partir da tabela nova:
-- update public.whatsapp_auth_state
--    set files = (select jsonb_object_agg(arquivo, conteudo)
--                   from public.whatsapp_auth_arquivos
--                  where state_id = 'a76-repasse-pair-20261210'),
--        atualizado_em = now()
--  where id = 'a76-repasse-pair-20261210';
