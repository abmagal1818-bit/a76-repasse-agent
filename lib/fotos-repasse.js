'use strict';

// Fotos dos grupos de repasse: evita baixar e subir de novo a mesma mensagem
// (checagem pelo ID da mensagem) e permite nova tentativa quando a foto falhou.
// Funcoes puras + uma fila pequena em memoria; o index.js faz o I/O.

// Decide o que fazer com a foto de uma mensagem antes de baixar.
// existente: linha de repasse_grupo_mensagens com o mesmo mensagem_id (ou null).
// emAndamento: Set com os IDs que ja estao sendo baixados neste processo.
function decidirFoto(messageId, existente, emAndamento) {
    if (emAndamento && emAndamento.has(messageId)) return { acao: 'pular', motivo: 'download_em_andamento' };
    if (!existente) return { acao: 'baixar', motivo: 'mensagem_nova' };
    if (existente.foto_url) return { acao: 'pular', motivo: 'foto_ja_salva' };
    return { acao: 'retentar', motivo: 'foto_anterior_falhou' };
}

// Fila de novas tentativas para fotos que falharam (download ou upload).
// tentar(contexto) deve devolver true quando a foto foi salva.
// Guarda no maximo `limite` itens; cada item tenta de novo nas esperas dadas.
function criarFilaRetentativaFotos({
    tentar,
    esperasMs = [60 * 1000, 5 * 60 * 1000],
    limite = 200,
    agendar = setTimeout,
    log = console,
} = {}) {
    if (typeof tentar !== 'function') throw new Error('tentar obrigatorio');
    const pendentes = new Map(); // messageId -> { contexto, tentativa }

    function programar(messageId) {
        const item = pendentes.get(messageId);
        if (!item) return;
        const espera = esperasMs[item.tentativa];
        if (espera == null) {
            pendentes.delete(messageId);
            log.warn(`[Foto] Desisti da foto ${messageId} depois de ${item.tentativa + 1} tentativa(s).`);
            return;
        }
        const t = agendar(async () => {
            const atual = pendentes.get(messageId);
            if (!atual) return;
            let ok = false;
            try {
                ok = await tentar(atual.contexto);
            } catch (e) {
                log.error(`[Foto] Nova tentativa ${messageId} com erro: ${e.message}`);
            }
            if (ok) {
                pendentes.delete(messageId);
                log.log(`[Foto] Foto ${messageId} salva na tentativa ${atual.tentativa + 2}.`);
                return;
            }
            atual.tentativa += 1;
            programar(messageId);
        }, espera);
        if (t && typeof t.unref === 'function') t.unref();
    }

    return {
        adicionar(messageId, contexto) {
            if (!messageId || pendentes.has(messageId)) return false;
            if (pendentes.size >= limite) {
                log.warn(`[Foto] Fila de novas tentativas cheia (${limite}); ${messageId} fica sem nova tentativa.`);
                return false;
            }
            pendentes.set(messageId, { contexto, tentativa: 0 });
            programar(messageId);
            return true;
        },
        tamanho() {
            return pendentes.size;
        },
        tem(messageId) {
            return pendentes.has(messageId);
        },
    };
}

module.exports = { decidirFoto, criarFilaRetentativaFotos };
