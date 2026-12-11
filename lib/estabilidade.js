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

/**
 * Rastreia promises de escritas locais (state.keys.set) em andamento, pra
 * que o encerramento seguro (SIGTERM) possa esperar TODAS elas terminarem
 * antes de considerar seguro ler o disco e disparar o backup pro Supabase.
 *
 * Por que isso importa (revisao 2026-12-08, achado do ChatGPT): setKeysOriginal
 * (a escrita local de verdade dentro de useMultiFileAuthState do Baileys) e
 * ASSINCRONA de verdade - grava em disco via fs.promises.writeFile e so
 * resolve quando termina. O Baileys sempre aguarda esse retorno antes de
 * prosseguir, mas isso nao bastava pra garantir que o BACKUP (que le o disco
 * de forma sincrona com fs.readFileSync) so disparasse depois dela. Sem
 * rastrear essas escritas, o encerramento controlado corria risco de forcar
 * o backup no meio de uma gravacao ainda em andamento, persistindo um
 * diretorio de auth parcial/inconsistente - exatamente o tipo de descompasso
 * que causa Bad MAC apos um restart.
 */
function criarRastreadorDeEscritasPendentes() {
    const pendentes = new Set();

    return {
        registrar(promise) {
            const p = Promise.resolve(promise);
            pendentes.add(p);
            const limpar = () => pendentes.delete(p);
            p.then(limpar, limpar);
            return p;
        },
        aguardarTodas() {
            // allSettled (nao all) - uma escrita que falhar nao pode travar
            // o encerramento esperando por ela indefinidamente nem derrubar
            // esse await com uma rejeicao nao tratada.
            return Promise.allSettled(Array.from(pendentes));
        },
        quantidadePendente() {
            return pendentes.size;
        },
    };
}

/**
 * Quanto tempo (em ms) ainda resta ate um prazo absoluto (epoch ms), nunca
 * negativo. Usado pelo SIGTERM pra dividir um UNICO orcamento de tempo
 * (calculado uma vez via calcularEsperaSeguraDeFlush) entre as duas esperas
 * sequenciais do encerramento - escritas locais, depois upload - em vez de
 * cada uma ganhar seu proprio teto cheio e a SOMA das duas estourar a
 * validade do lease.
 */
function tempoRestanteAte({ prazoMs, agora }) {
    return Math.max(0, prazoMs - agora);
}

/**
 * Constroi o override de state.keys.set usado pelo index.js, isolado aqui
 * pra poder ser testado sem precisar de um socket real do Baileys nem do
 * disco de verdade.
 *
 * Contrato: a escrita local (setKeysOriginal) SEMPRE acontece e sua promise
 * e SEMPRE o que a funcao retorna (o Baileys depende de aguardar exatamente
 * essa promise) - isso nunca muda. O que muda e o QUANDO o backup e
 * agendado: so DEPOIS que essa escrita local confirma sucesso, nunca antes e
 * nunca se ela falhar (nesse caso so chama aoFalhar, sem agendar nada, pra
 * nao persistir um estado incompleto/desatualizado no backup). Toda escrita
 * em andamento fica visivel no rastreador enquanto nao resolve, pra o
 * encerramento seguro poder esperar por ela.
 */
function criarGravadorDeChavesComPersistencia({
    setKeysOriginal,
    agendadorPersistencia,
    rastreador,
    aoFalhar = () => {},
}) {
    if (typeof setKeysOriginal !== 'function') {
        throw new TypeError('setKeysOriginal precisa ser uma funcao');
    }
    if (!agendadorPersistencia || typeof agendadorPersistencia.agendar !== 'function') {
        throw new TypeError('agendadorPersistencia precisa ter um metodo agendar()');
    }
    if (!rastreador || typeof rastreador.registrar !== 'function') {
        throw new TypeError('rastreador precisa ter um metodo registrar()');
    }

    return function setKeysComPersistencia(data) {
        const resultado = rastreador.registrar(Promise.resolve(setKeysOriginal(data)));
        resultado
            .then(() => {
                if (rastreador.quantidadePendente() === 0) agendadorPersistencia.agendar();
            })
            .catch((e) => {
                aoFalhar(e);
            });
        return resultado;
    };
}

function ehErroConhecidoDeRetryBaileys(erro) {
    if (!erro || erro.isBoom !== true || erro.message !== 'bad-request' || erro.data !== 400 || typeof erro.stack !== 'string') return false;
    const frames = erro.stack.split('\n').slice(1);
    return frames.some(f => /\bat (?:async )?sendRetryRequest\b.*@whiskeysockets\/baileys\/lib\/Socket\/messages-recv\.js:/.test(f))
        && frames.some(f => /\bat (?:async )?sendPeerDataOperationMessage\b.*@whiskeysockets\/baileys\/lib\/Socket\/messages-send\.js:/.test(f))
        && frames.some(f => /\bat (?:async )?assertSessions\b.*@whiskeysockets\/baileys\/lib\/Socket\/messages-send\.js:/.test(f));
}

// claude-fila-interna (2026-12-10): vigia da fila interna do Baileys.
// O Baileys processa TODA mensagem recebida dentro de um mutex unico
// (sock.processingMutex) e so libera os eventos (messages.upsert) quando a
// tarefa da vez termina. Se uma tarefa nunca termina (ex.: download de
// historico sem timeout, sincronizacao de estado travada), o socket continua
// "conectado", os envios continuam funcionando, mas nenhuma mensagem nova
// chega ao robo - foi o que aconteceu em 10/12 a partir das 11h03.
// Este vigia manda uma sonda vazia pela mesma fila; se ela nao sair em
// limiteFilaMs, a fila esta travada. Tambem detecta o buffer de eventos
// preso ligado por tempo demais.
function criarVigiaDaFilaInterna({ agora = () => Date.now(), limiteFilaMs, limiteBufferMs, aoTravar, aoBufferPreso }) {
    let sockAtual = null;
    let sondaDesde = null;
    let sondaId = 0;
    let travaAvisada = false;
    let bufferDesde = null;

    function reiniciar(sock) {
        sockAtual = sock;
        sondaDesde = null;
        sondaId += 1;
        travaAvisada = false;
        bufferDesde = null;
    }

    function verificar(sock, conectado) {
        if (!sock || !conectado) {
            reiniciar(null);
            return 'ignorado';
        }
        if (sock !== sockAtual) reiniciar(sock);
        const t = agora();

        let resultado = 'ok';
        const bufferAtivo = typeof sock.ev?.isBuffering === 'function' && sock.ev.isBuffering();
        if (bufferAtivo) {
            if (bufferDesde === null) bufferDesde = t;
            else if (t - bufferDesde >= limiteBufferMs) {
                const presoMs = t - bufferDesde;
                bufferDesde = null;
                aoBufferPreso({ sock, presoMs });
                resultado = 'buffer_liberado';
            }
        } else {
            bufferDesde = null;
        }

        const mutex = sock.processingMutex;
        if (!mutex || typeof mutex.mutex !== 'function') return resultado;
        if (sondaDesde === null) {
            sondaDesde = t;
            const id = ++sondaId;
            Promise.resolve()
                .then(() => mutex.mutex(async () => {}))
                .then(() => { if (id === sondaId) sondaDesde = null; }, () => { if (id === sondaId) sondaDesde = null; });
            return resultado;
        }
        if (!travaAvisada && t - sondaDesde >= limiteFilaMs) {
            travaAvisada = true;
            aoTravar({ sock, pendenteMs: t - sondaDesde });
            return 'fila_travada';
        }
        return resultado;
    }

    return { verificar, reiniciar: () => reiniciar(null) };
}

// claude-retry-recibo (2026-12-10): contador de retry para o Baileys
// (msgRetryCounterCache). Mensagens enviadas pelo celular do Augusto que o robo
// nao consegue decifrar ("No matching sessions") so deixam de ser reentregues
// quando o robo responde com um recibo de retry. No Baileys 6.7.24, a 1a
// tentativa pede antes um reenvio ao celular (placeholder resend) e esse pedido
// falha com 400 - e como a falha acontece ANTES do recibo, nenhum recibo sai,
// o contador zera a cada reconexao e o servidor fica com essas mensagens
// pendentes para sempre (e para de entregar as mensagens novas dos grupos).
// Este cache:
//  - sobrevive a reconexoes (fica no processo, com validade de 1h);
//  - comeca do piso 1, entao a tentativa ja e a 2a: pula o placeholder e manda
//    o recibo de retry com chaves novas, para o celular refazer a sessao;
//  - nunca passa do teto (abaixo do maxMsgRetryCount=5 do Baileys), porque no
//    limite o Baileys desiste sem mandar recibo nenhum.
function criarCacheDeRetry({ piso = 1, teto = 4, ttlMs = 60 * 60 * 1000, agora = () => Date.now() } = {}) {
    const mapa = new Map();
    function vivo(chave) {
        const item = mapa.get(chave);
        if (!item) return undefined;
        if (agora() - item.em > ttlMs) {
            mapa.delete(chave);
            return undefined;
        }
        return item;
    }
    return {
        get(chave) {
            const item = vivo(chave);
            return Math.min(teto, Math.max(piso, item ? item.valor : 0));
        },
        set(chave, valor) {
            const n = Number(valor);
            mapa.set(chave, { valor: Math.min(teto, Number.isFinite(n) ? n : piso), em: agora() });
            return true;
        },
        del(chave) {
            mapa.delete(chave);
        },
        flushAll() {
            mapa.clear();
        },
        tamanho() {
            return mapa.size;
        },
    };
}

// claude-lotes-offline (2026-12-10): causa raiz do robo "conectado mas sem ler grupos".
// Ao reconectar, o servidor do WhatsApp entrega as mensagens acumuladas em lotes:
// UM lote por pedido "offline_batch", e SEGURA todo o resto - inclusive as mensagens
// novas dos grupos - ate o cliente pedir o proximo lote. O Baileys 6.7.24 pede so o
// primeiro lote (100). Se a fila acumulada passa de 100 itens (210 grupos + quedas
// "Stream Errored (ack)" a cada ~50 min), a entrega nunca termina e nada mais chega.
// O Baileys 7.2 corrigiu pedindo o proximo lote 100ms depois que o anterior para de
// chegar, ate o servidor mandar o marcador de fim ("ib offline"). Isto replica isso.
function criarPedidorDeLotesOffline({
    enviarPedido,
    tamanhoLote = 100,
    esperaMs = 100,
    agendar = setTimeout,
    cancelar = clearTimeout,
    aoPedir = () => {},
    aoFalhar = () => {},
} = {}) {
    let ativo = false;
    let recebidosDesdePedido = 0;
    let timer = null;
    let pedidos = 0;

    function limparTimer() {
        if (timer) cancelar(timer);
        timer = null;
    }

    async function pedirProximo() {
        recebidosDesdePedido = 0;
        pedidos += 1;
        aoPedir(pedidos);
        try {
            await enviarPedido({
                tag: 'ib',
                attrs: {},
                content: [{ tag: 'offline_batch', attrs: { count: String(tamanhoLote) } }],
            });
        } catch (e) {
            aoFalhar(e);
            // um pedido perdido trava a entrega de novo: tenta outra vez
            if (ativo) {
                limparTimer();
                timer = agendar(() => { timer = null; if (ativo) pedirProximo(); }, esperaMs);
            }
        }
    }

    return {
        // o proprio Baileys ja faz o primeiro pedido ao receber o "offline_preview"
        aoPreview() {
            limparTimer();
            ativo = true;
            recebidosDesdePedido = 0;
            pedidos = 1;
        },
        aoQuadro(quadro) {
            if (!ativo || !quadro || quadro instanceof Uint8Array) return;
            if (!quadro.attrs || quadro.attrs.offline === undefined) return;
            recebidosDesdePedido += 1;
            limparTimer();
            timer = agendar(() => {
                timer = null;
                if (!ativo || !recebidosDesdePedido) return;
                pedirProximo();
            }, esperaMs);
        },
        aoFim() {
            ativo = false;
            recebidosDesdePedido = 0;
            limparTimer();
        },
        parar() {
            ativo = false;
            recebidosDesdePedido = 0;
            limparTimer();
        },
        estado() {
            return { ativo, recebidosDesdePedido, pedidos };
        },
    };
}

// claude-aviso-legivel (2026-12-11): contador de falhas de descriptografia.
// Antes, as falhas eram contadas a partir do horario da conexao ANTERIOR. Como o
// WhatsApp derruba a conexao a cada ~50 min, as centenas de "Bad MAC" de mensagens
// antigas do proprio numero que chegam DURANTE a reconexao contavam como pico, o
// robo gravava um evento e mandava o aviso no meio da reconexao - por isso ele
// chegava ilegivel ("Aguardando mensagem") no celular. Agora so conta com a
// conexao aberta e passada a carencia pos-conexao.
function criarContadorDeFalhasDecrypt({ agora = () => Date.now(), carenciaMs, janelaMs, limite }) {
    let conectadoEm = null;
    let marcas = [];
    return {
        aoConectar() { conectadoEm = agora(); marcas = []; },
        aoDesconectar() { conectadoEm = null; marcas = []; },
        registrar() {
            if (conectadoEm === null) return 0;
            const t = agora();
            if (t - conectadoEm < carenciaMs) return 0;
            marcas.push(t);
            marcas = marcas.filter((x) => t - x < janelaMs);
            if (marcas.length >= limite) {
                const n = marcas.length;
                marcas = [];
                return n;
            }
            return 0;
        },
    };
}

// claude-aviso-legivel (2026-12-11): horario em que os grupos de repasse costumam
// ter movimento (dados de 5 a 11/12: de 7h40 a 20h nos dias uteis, ate ~11h30 no
// sabado, nada no domingo). Fora disso, silencio nos grupos e normal.
function partesNoFuso(ms, fuso) {
    const partes = new Intl.DateTimeFormat('en-US', {
        timeZone: fuso, weekday: 'short', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
    }).formatToParts(new Date(ms));
    const pegar = (tipo) => partes.find((p) => p.type === tipo)?.value;
    return { diaSemana: pegar('weekday'), minutos: Number(pegar('hour')) * 60 + Number(pegar('minute')) };
}

function ehHorarioDosGrupos(ms, fuso = 'America/Sao_Paulo') {
    const { diaSemana, minutos } = partesNoFuso(ms, fuso);
    if (diaSemana === 'Sun') return false;
    if (diaSemana === 'Sat') return minutos >= 8 * 60 && minutos < 12 * 60;
    return minutos >= 8 * 60 && minutos < 19 * 60 + 30;
}

// claude-aviso-legivel (2026-12-11): vigia de silencio dos grupos.
// O vigia da fila interna pega a trava conhecida de 10/12, mas nao uma trava de
// outro tipo em que o robo segue "conectado" e simplesmente nao recebe nada (foi o
// que aconteceu em 8/12 e 10/12: 6 horas sem nenhuma mensagem no meio do dia).
// Em horario de movimento, se nenhuma mensagem dos grupos chegar por
// limiteSilencioMs, pede uma reconexao sem logout (sessao preservada). Depois de
// maxReconexoes tentativas sem nenhuma mensagem, pede ajuda uma unica vez.
function criarVigiaDeSilencioDosGrupos({ agora = () => Date.now(), limiteSilencioMs, maxReconexoes, ehHorarioAtivo = ehHorarioDosGrupos }) {
    let referencia = null;
    let silencioDesde = null;
    let reconexoes = 0;
    let pediuAjuda = false;
    let estavaAtivo = false;

    function zerar(t) {
        referencia = t;
        silencioDesde = null;
        reconexoes = 0;
        pediuAjuda = false;
    }

    return {
        aoReceberMensagemDeGrupo() {
            zerar(agora());
        },
        verificar(conectado) {
            const t = agora();
            if (!ehHorarioAtivo(t)) {
                estavaAtivo = false;
                return null;
            }
            if (!estavaAtivo) {
                estavaAtivo = true;
                zerar(t);
                return null;
            }
            if (!conectado) return null;
            if (t - referencia < limiteSilencioMs) return null;
            if (silencioDesde === null) silencioDesde = referencia;
            if (reconexoes < maxReconexoes) {
                reconexoes += 1;
                referencia = t;
                return { acao: 'reconectar', tentativa: reconexoes, silencioDesde };
            }
            if (!pediuAjuda) {
                pediuAjuda = true;
                return { acao: 'pedir_ajuda', tentativas: reconexoes, silencioDesde };
            }
            return null;
        },
    };
}

// claude-aviso-legivel (2026-12-11): texto do aviso de falha para o Augusto, em
// palavras simples, dizendo o que aconteceu e se ele precisa fazer algo.
function horaCurta(ms, fuso = 'America/Sao_Paulo') {
    return new Intl.DateTimeFormat('pt-BR', { timeZone: fuso, hour: '2-digit', minute: '2-digit', hourCycle: 'h23' })
        .format(new Date(ms))
        .replace(':', 'h');
}

function lerDetalheJson(detalhe) {
    if (typeof detalhe !== 'string') return {};
    try {
        const v = JSON.parse(detalhe);
        return v && typeof v === 'object' ? v : {};
    } catch {
        return {};
    }
}

function fraseDoEvento(evento, fuso) {
    const hora = horaCurta(new Date(evento.criado_em).getTime(), fuso);
    const extra = lerDetalheJson(evento.detalhe);
    switch (evento.tipo) {
        case 'fila_interna_baileys_travada':
            return `às ${hora} o robô parou de receber as mensagens dos grupos e voltou sozinho, reconectando sem precisar de QR Code. Não precisa fazer nada.`;
        case 'grupos_sem_mensagens_precisa_ajuda': {
            const desde = extra.silencioDesde ? horaCurta(extra.silencioDesde, fuso) : hora;
            const n = extra.tentativas || 0;
            return `nenhuma mensagem dos grupos chegou desde ${desde}, mesmo depois de ${n} ${n === 1 ? 'reconexão automática' : 'reconexões automáticas'}. Se os grupos estão com movimento, o robô travou e precisa de ajuda.`;
        }
        case 'pico_falhas_decrypt_sem_acao_automatica':
        case 'auto_recovery_sessao_corrompida':
            return `por volta das ${hora} algumas mensagens não puderam ser lidas. Se você mandou uma aprovação de preço nesse horário e não teve resposta, mande de novo.`;
        default:
            return null;
    }
}

function montarAvisoDeFalhas(eventos, fuso = 'America/Sao_Paulo') {
    const frases = (eventos || [])
        .slice()
        .sort((a, b) => new Date(a.criado_em) - new Date(b.criado_em))
        .map((e) => fraseDoEvento(e, fuso))
        .filter(Boolean);
    if (!frases.length) return null;
    const capitalizar = (f) => f.charAt(0).toUpperCase() + f.slice(1);
    if (frases.length === 1) return `Robô A76: ${frases[0]}`;
    return `Robô A76, ${frases.length} avisos:\n` + frases.map((f) => `- ${capitalizar(f)}`).join('\n');
}

// So manda aviso com a conexao validada e estavel ha um tempo, e longe de um pico
// de falhas: mensagem mandada no meio de reconexao chega ilegivel no celular.
function podeEnviarAvisoAgora({ conectado, validadoEm, ultimoPicoEm, agora, estabilidadeMs }) {
    if (!conectado || !validadoEm) return false;
    if (agora - validadoEm < estabilidadeMs) return false;
    if (ultimoPicoEm && agora - ultimoPicoEm < estabilidadeMs) return false;
    return true;
}

module.exports = {
    criarPedidorDeLotesOffline,
    criarCacheDeRetry,
    criarVigiaDaFilaInterna,
    ehErroConhecidoDeRetryBaileys,
    criarAgendadorDebounced,
    calcularEsperaSeguraDeFlush,
    decidirAposErroDeInicializacao,
    criarRastreadorDeEscritasPendentes,
    tempoRestanteAte,
    criarGravadorDeChavesComPersistencia,
    criarContadorDeFalhasDecrypt,
    ehHorarioDosGrupos,
    criarVigiaDeSilencioDosGrupos,
    montarAvisoDeFalhas,
    podeEnviarAvisoAgora,
};