'use strict';

// Utilitarios de estabilidade extraidos do index.js para ficarem testaveis sem
// precisar subir um socket real do WhatsApp ou falar com o Supabase de verdade.
//
// Branch: claude-estabilidade-whatsapp (a partir de reconstrucao-whatsapp).
// Escopo exclusivo desta branch: persistencia das chaves Signal, Bad MAC,
// encerramento seguro respeitando o lease, exclusividade de conexao, e
// recuperacao apos falhas/reinicializacoes do Render. NAO mexe em fila de
// notificacoes, confirmacao de entrega ou integracao n8n (isso e do ChatGPT).

/**
 * Agendador com debounce "trailing": cada chamada a agendar() atrasa o disparo
 * em debounceMs a partir da ULTIMA chamada, mas flushImediato() permite forcar
 * o disparo na hora (usado no encerramento, pra nao esperar o debounce todo
 * quando o processo ja esta saindo).
 *
 * Por que isso importa pro Bad MAC: antes, cada escrita de chave Signal
 * (state.keys.set) disparava um re-upload COMPLETO e SINCRONO do diretorio de
 * auth pro Supabase, serializado atras de todos os anteriores. Como o Baileys
 * aguarda o retorno de keys.set() pra prosseguir, isso serializa o proprio
 * processamento de mensagens atras de uma rodada de rede por chave alterada -
 * sob rajada de mensagens (varias trocas de chave em sequencia), a fila cresce
 * e o estado persistido pode ficar bem atrasado em relacao ao estado real em
 * disco, alem de atrasar o proprio recebimento/envio de mensagens. Com
 * debounce, a escrita local (sincrona, exigida pelo Baileys) continua
 * acontecendo na hora; so o envio pro Supabase e agrupado. Como quem le o
 * disco sempre le o estado ATUAL (nao uma copia antiga), agrupar disparos nao
 * perde nenhuma chave - so evita rodadas de rede redundantes.
 */
function criarAgendadorDebounced({ aoDisparar, debounceMs }) {
    if (typeof aoDisparar !== 'function') {
        throw new TypeError('aoDisparar precisa ser uma funcao');
    }
    if (!Number.isFinite(debounceMs) || debounceMs < 0) {
        throw new TypeError('debounceMs precisa ser um numero >= 0');
    }

    let timer = null;
    let pendente = false;

    function disparar() {
        timer = null;
        if (!pendente) return;
        pendente = false;
        aoDisparar();
    }

    return {
        agendar() {
            pendente = true;
            if (timer) return;
            timer = setTimeout(disparar, debounceMs);
            if (typeof timer.unref === 'function') timer.unref();
        },
        flushImediato() {
            if (timer) {
                clearTimeout(timer);
                timer = null;
            }
            if (!pendente) return false;
            pendente = false;
            aoDisparar();
            return true;
        },
        temPendente() {
            return pendente;
        },
    };
}

/**
 * Quanto tempo (em ms) e seguro esperar por gravacoes pendentes durante um
 * encerramento controlado (SIGTERM), sem estourar a validade do lease de
 * sessao exclusiva nem travar o shutdown do Render indefinidamente.
 *
 * Regras:
 * - Nunca espera mais do que o tempo que realmente falta pro lease expirar,
 *   menos uma margem de seguranca (pra sobrar tempo de de fato liberar/sair
 *   antes que outra instancia possa achar que o lease expirou e assumir).
 * - Nunca espera mais do que um teto absoluto, mesmo que o lease ainda tenha
 *   bastante validade, pra nao segurar o encerramento do processo por muito
 *   tempo (Render manda SIGKILL um tempo fixo depois do SIGTERM).
 * - Nunca retorna um valor negativo.
 */
function calcularEsperaSeguraDeFlush({
    leaseDeadlineMs,
    agora,
    margemSegurancaMs = 2000,
    limiteAbsolutoMs = 8000,
}) {
    if (!Number.isFinite(leaseDeadlineMs) || leaseDeadlineMs <= 0) {
        // Sem lease conhecido (ainda nao adquirido, ou ja perdido) - nao ha
        // validade de lease a respeitar, so o teto absoluto normal.
        return Math.max(0, limiteAbsolutoMs);
    }
    const restante = leaseDeadlineMs - agora - margemSegurancaMs;
    return Math.max(0, Math.min(restante, limiteAbsolutoMs));
}

/**
 * Decide se vale a pena tentar reconectar depois de um erro que escapou de
 * startSock() (por exemplo, uma excecao inesperada do Baileys durante a
 * inicializacao). Extraido como funcao pura pra garantir, com teste, que um
 * erro inesperado NUNCA mais derruba o processo com exit(1) sozinho (causa
 * mais provavel do "Exited with status 1" relatado) - a menos que o processo
 * ja esteja em encerramento controlado (SIGTERM), caso em que nao faz sentido
 * tentar reconectar.
 */
function decidirAposErroDeInicializacao({ encerrandoProcesso }) {
    return { deveTentarNovamente: !encerrandoProcesso };
}

module.exports = {
    criarAgendadorDebounced,
    calcularEsperaSeguraDeFlush,
    decidirAposErroDeInicializacao,
};