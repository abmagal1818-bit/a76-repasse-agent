'use strict';

// Contadores de consumo do backup da sessao (2026-12-11).
//
// Em 10/12 o robo usou ~7,5 GB de banda no Render num unico dia, quase tudo
// regravando a sessao inteira no Supabase. Estes contadores mostram, uma
// linha por hora no log, quanto o backup ainda envia e quanto deixa de
// enviar, para conferir o consumo sem depender so do painel do Render.
//
// Nunca recebem nem registram conteudo de arquivos, chaves ou credenciais:
// so quantidades e tamanhos.

const CAMPOS = [
    'backupsIncrementais',
    'backupsSemMudanca',
    'backupsCompletos',
    'bytesIncremental',
    'bytesCompleto',
    'requisicoesIncremental',
    'arquivosModificados',
    'arquivosApagados',
    'arquivosIdenticosEvitados',
    'bytesEvitados',
    'retentativas',
    'falhas',
    'reconexoes',
];

function zerados() {
    const c = {};
    for (const campo of CAMPOS) c[campo] = 0;
    return c;
}

function formatarBytes(n) {
    if (n >= 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(2)} MB`;
    if (n >= 1024) return `${(n / 1024).toFixed(1)} KB`;
    return `${n} B`;
}

function montarLinhaDaHora(c, inicioMs, fimMs) {
    const min = Math.max(1, Math.round((fimMs - inicioMs) / 60000));
    return `[Banda] Ultimos ${min} min: backup por arquivo ${c.backupsIncrementais}x `
        + `(${formatarBytes(c.bytesIncremental)} em ${c.requisicoesIncremental} req; `
        + `${c.arquivosModificados} arquivo(s) alterado(s), ${c.arquivosApagados} apagado(s)), `
        + `${c.backupsSemMudanca}x sem mudanca, `
        + `${c.arquivosIdenticosEvitados} envio(s) identico(s) evitado(s) (${formatarBytes(c.bytesEvitados)}), `
        + `backup completo ${c.backupsCompletos}x (${formatarBytes(c.bytesCompleto)}), `
        + `retentativas ${c.retentativas}, falhas ${c.falhas}, reconexoes WhatsApp ${c.reconexoes}.`;
}

function criarContadoresDeBanda({ registrar = console.log, agora = () => Date.now(), intervaloMs = 60 * 60 * 1000 } = {}) {
    let atual = zerados();
    let inicio = agora();
    let ultimaHora = null;
    let timer = null;

    function fecharPeriodo() {
        const fim = agora();
        const linha = montarLinhaDaHora(atual, inicio, fim);
        ultimaHora = { inicio: new Date(inicio).toISOString(), fim: new Date(fim).toISOString(), ...atual };
        atual = zerados();
        inicio = fim;
        try { registrar(linha); } catch (_) {}
        return linha;
    }

    return {
        backupIncremental(r = {}) {
            const req = r.requisicoes || 0;
            if (req === 0) atual.backupsSemMudanca++;
            else atual.backupsIncrementais++;
            atual.bytesIncremental += r.bytesEnviados || 0;
            atual.requisicoesIncremental += req;
            atual.arquivosModificados += r.gravados || 0;
            atual.arquivosApagados += r.apagados || 0;
            atual.arquivosIdenticosEvitados += r.identicos || 0;
            atual.bytesEvitados += r.bytesEvitados || 0;
        },
        backupCompleto(bytesEnviados = 0) {
            atual.backupsCompletos++;
            atual.bytesCompleto += bytesEnviados;
        },
        retentativa() { atual.retentativas++; },
        falha() { atual.falhas++; },
        reconexao() { atual.reconexoes++; },
        fecharPeriodo,
        iniciar() {
            if (timer) return;
            timer = setInterval(fecharPeriodo, intervaloMs);
            if (typeof timer.unref === 'function') timer.unref();
        },
        parar() {
            if (timer) clearInterval(timer);
            timer = null;
        },
        resumo() {
            return { periodoAtual: { inicio: new Date(inicio).toISOString(), ...atual }, ultimaHora };
        },
    };
}

module.exports = { criarContadoresDeBanda, montarLinhaDaHora, formatarBytes };
