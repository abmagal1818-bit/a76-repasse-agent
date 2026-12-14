'use strict';

// Fonte do anuncio (grupo e quem mandou) para o aviso de preco no WhatsApp.
// Funcoes puras: o index.js so passa os dados.

const LIMITE_CACHE_NOMES = 5000;

// Digitos do numero de um JID de telefone (5551999999999@s.whatsapp.net).
// JID de LID (@lid) nao e telefone: devolve null.
function numeroDoJid(jid) {
    if (!jid || typeof jid !== 'string') return null;
    const [usuario, servidor] = jid.split('@');
    if (servidor !== 's.whatsapp.net' && servidor !== 'c.us') return null;
    const digitos = (usuario || '').split(':')[0].replace(/[^0-9]/g, '');
    return digitos.length >= 8 ? digitos : null;
}

// Mapa LID -> numero a partir de groupFetchAllParticipating (Baileys 6.7.x:
// cada participante vem com id, jid = telefone quando o WhatsApp manda, lid).
function mapaLidParaNumero(grupos) {
    const mapa = new Map();
    for (const g of grupos || []) {
        for (const p of g?.participants || []) {
            const numero = numeroDoJid(p?.jid) || numeroDoJid(p?.id);
            const lid = p?.lid || (typeof p?.id === 'string' && p.id.endsWith('@lid') ? p.id : null);
            if (lid && numero) mapa.set(lid, numero);
        }
    }
    return mapa;
}

// Nome e numero de quem mandou uma mensagem de grupo.
function extrairRemetente(msg, lidParaNumero) {
    const key = msg?.key || {};
    const participante = key.participant || msg?.participant || null;
    const nomeBruto = typeof msg?.pushName === 'string' ? msg.pushName.trim() : '';
    const nome = nomeBruto ? nomeBruto.slice(0, 80) : null;
    const numero =
        numeroDoJid(key.participantPn) ||
        numeroDoJid(key.senderPn) ||
        numeroDoJid(participante) ||
        (participante && lidParaNumero ? lidParaNumero.get(participante) || null : null);
    return { nome, numero };
}

// Guarda nomes vistos por remetente (em memoria), com limite.
function lembrarNome(cache, remetente, nome) {
    if (!cache || !remetente || !nome) return;
    cache.delete(remetente);
    cache.set(remetente, nome);
    if (cache.size > LIMITE_CACHE_NOMES) {
        const maisAntigo = cache.keys().next().value;
        cache.delete(maisAntigo);
    }
}

// Numero brasileiro legivel: 5551999998888 -> (51) 99999-8888.
function formatarNumero(digitos) {
    if (!digitos) return null;
    const d = String(digitos).replace(/[^0-9]/g, '');
    if (d.startsWith('55') && (d.length === 12 || d.length === 13)) {
        const ddd = d.slice(2, 4);
        const resto = d.slice(4);
        const corte = resto.length - 4;
        return `(${ddd}) ${resto.slice(0, corte)}-${resto.slice(corte)}`;
    }
    return '+' + d;
}

// Entre as mensagens ligadas ao veiculo, a de origem e a primeira com texto
// que nao seja repost ignorado; se nao houver, a primeira de todas.
function escolherMensagemOrigem(linhas) {
    const ordenadas = [...(linhas || [])].sort((a, b) => Number(a.id) - Number(b.id));
    const comTexto = (l) => typeof l.texto === 'string' && l.texto.trim() !== '';
    return (
        ordenadas.find((l) => comTexto(l) && l.status !== 'duplicado_ignorado') ||
        ordenadas.find(comTexto) ||
        ordenadas[0] ||
        null
    );
}

// Junta o que veio do banco, do n8n e da memoria.
function montarFonte({ fonteN8n, origem, nomesPorRemetente, lidParaNumero }) {
    const remetente = origem?.remetente || null;
    const grupo = (origem?.grupo_nome && !/@g\.us$/.test(origem.grupo_nome) ? origem.grupo_nome : null) ||
        (fonteN8n ? String(fonteN8n) : null) ||
        origem?.grupo_nome ||
        null;
    const nome = origem?.remetente_nome ||
        (remetente && nomesPorRemetente ? nomesPorRemetente.get(remetente) || null : null);
    const numero = origem?.remetente_numero ||
        numeroDoJid(remetente) ||
        (remetente && lidParaNumero ? lidParaNumero.get(remetente) || null : null);
    return { grupo, nome, numero };
}

function linhasFonte({ grupo, nome, numero }) {
    const linhas = [];
    linhas.push(`Fonte: ${grupo || 'grupo nao identificado'}`);
    const numeroLegivel = formatarNumero(numero);
    if (nome && numeroLegivel) linhas.push(`Quem mandou: ${nome} - ${numeroLegivel}`);
    else if (nome) linhas.push(`Quem mandou: ${nome}`);
    else if (numeroLegivel) linhas.push(`Quem mandou: ${numeroLegivel}`);
    return linhas;
}

module.exports = {
    numeroDoJid,
    mapaLidParaNumero,
    extrairRemetente,
    lembrarNome,
    formatarNumero,
    escolherMensagemOrigem,
    montarFonte,
    linhasFonte,
};
