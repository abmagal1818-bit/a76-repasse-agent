-- Fonte do anuncio: nome e numero de quem mandou a mensagem no grupo.
-- Aplicada em 14/12/2026 no projeto a76-motors.
alter table public.repasse_grupo_mensagens
  add column if not exists remetente_nome text,
  add column if not exists remetente_numero text;

-- Rollback (o robo antigo ignora estas colunas; so rode se quiser remover):
-- alter table public.repasse_grupo_mensagens drop column if exists remetente_nome, drop column if exists remetente_numero;
