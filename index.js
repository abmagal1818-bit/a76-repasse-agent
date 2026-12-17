require('dotenv').config();

const express = require('express');
const QRCode = require('qrcode');
const pino = require('pino');
const { createClient } = require('@supabase/supabase-js');
const {
  default: makeWASocket,
    useMultiFileAuthState,
    DisconnectReason,
    fetchLatestBaileysVersion,
    fetchLatestWaWebVersion,
    downloadMediaMessage,
    Browsers,
} = require('@whiskeysockets/baileys');
const fs = require('fs');
const path = require('path');
const {
    criarAgendadorDebounced,
    calcularEsperaSeguraDeFlush,
    decidirAposErroDeInicializacao,
    criarRastreadorDeEscritasPendentes,
    tempoRestanteAte,
    criarGravadorDeChavesComPersistencia,
    ehErroConhecidoDeRetryBaileys,
    criarVigiaDaFilaInterna,
    criarCacheDeRetry,
    criarPedidorDeLotesOffline,
    criarContadorDeFalhasDecrypt,
    criarVigiaDeSilencioDosGrupos,
    montarAvisoDeFalhas,
    podeEnviarAvisoAgora,
} = require('./lib/estabilidade');
const { criarSincronizadorDeSessao, ARQUIVO_CREDS } = require('./lib/persistencia-sessao');
const { criarContadoresDeBanda } = require('./lib/contadores-banda');
const { mapaLidParaNumero, extrairRemetente, lembrarNome, escolherMensagemOrigem, montarFonte, linhasFonte } = require('./lib/fonte-anuncio');
const { decidirFoto, criarFilaRetentativaFotos } = require('./lib/fotos-repasse');

const PORT = process.env.PORT || 10000;
const AUTH_DIR = path.join(__dirname, 'auth_info_pair_20261210');
const AUTH_STATE_ID = 'a76-repasse-pair-20261210';

const SUPABASE_URL = process.env.SUPABASE_URL;
const SUPABASE_KEY = process.env.SUPABASE_SERVICE_KEY;
const TARGET_GROUP_IDS = (process.env.TARGET_GROUP_IDS || '')
.split(',')
.map((s) => s.trim())
.filter(Boolean);

const AUGUSTO_PHONE = (process.env.AUGUSTO_PHONE || '').replace(/[^0-9]/g, '');
const AUGUSTO_PHONE_JID = AUGUSTO_PHONE ? `${AUGUSTO_PHONE}@s.whatsapp.net` : null;
const NOTIFY_SECRET = process.env.NOTIFY_SECRET || '';

// claude-retry-recibo (2026-12-10): padrao temporario 'info' para confirmar nos logs
// que o servidor conclui a entrega offline ("handled N offline") e que os recibos
// de retry saem ("sent retry receipt"). Voltar para 'warn' depois de confirmado.
const BAILEYS_LOG_LEVEL = process.env.BAILEYS_LOG_LEVEL || 'info';
if (BAILEYS_LOG_LEVEL !== 'warn') {
    console.warn(`[Diagnostico] BAILEYS_LOG_LEVEL=${BAILEYS_LOG_LEVEL} - logs bem mais verbosos que o normal. Volte pra 'warn' depois de diagnosticar.`);
}

if (!NOTIFY_SECRET) {
    console.warn('[Seguranca] NOTIFY_SECRET nao configurado! As rotas /notify-approval, /notify-generic e /qr ficam SEM protecao nenhuma enquanto isso - qualquer pessoa com a URL consegue disparar mensagens ou escanear o QR code. Configure a env var NOTIFY_SECRET no Render assim que possivel.');
}

const N8N_PUBLICAR_WEBHOOK_URL = process.env.N8N_PUBLICAR_WEBHOOK_URL
  || 'https://a76-n8n-selfhost.onrender.com/webhook/a76-publicar-aprovados-instant';

let selfTargetJid = AUGUSTO_PHONE_JID;
let selfLidBare = null;

if (!AUGUSTO_PHONE_JID) {
    console.warn('[Aprovacao] AUGUSTO_PHONE nao configurado - notificacoes de preco ficarao desativadas.');
}

if (!SUPABASE_URL || !SUPABASE_KEY) {
    console.error('Faltam SUPABASE_URL / SUPABASE_SERVICE_KEY nas env vars.');
    process.exit(1);
}

const supabase = createClient(SUPABASE_URL, SUPABASE_KEY);

const SUPABASE_URL_SITE = process.env.SUPABASE_URL_SITE || SUPABASE_URL;
const SUPABASE_KEY_SITE = process.env.SUPABASE_KEY_SITE || SUPABASE_KEY;
const supabaseSite = createClient(SUPABASE_URL_SITE, SUPABASE_KEY_SITE, { db: { schema: 'a76' } });

const app = express();
app.use(express.json());

let latestQr = null;
let latestQrAt = 0;
let connectionStatus = 'iniciando';
let knownGroups = [];
let sockRef = null;
// Fonte dos anuncios: LID -> numero (dos participantes dos grupos) e ultimo nome visto por remetente.
let lidParaNumero = new Map();
const nomesPorRemetente = new Map();

const CONNECT_GRACE_MS = 3 * 60 * 1000;
const DECRYPT_FAIL_WINDOW_MS = 2 * 60 * 1000;
const DECRYPT_FAIL_THRESHOLD = 15;
// claude-aviso-legivel (2026-12-11): conta falhas so com a conexao aberta (ver
// criarContadorDeFalhasDecrypt em lib/estabilidade.js).
const contadorDecrypt = criarContadorDeFalhasDecrypt({
    carenciaMs: CONNECT_GRACE_MS,
    janelaMs: DECRYPT_FAIL_WINDOW_MS,
    limite: DECRYPT_FAIL_THRESHOLD,
});
// Horario em que a conexao atual foi validada (0 = sem conexao validada).
let conexaoValidadaEm = 0;

// Adicionado 2026-12-07 (URGENTE - diagnostico de notificacoes travadas em "Aguardando
// mensagem"): registra o horario da ULTIMA vez que um pico de falhas de decrypt foi
// detectado neste chat consigo mesmo (self-chat / @lid). Usado por enviarComConfirmacao()
// abaixo pra avisar, no log, quando uma mensagem acabou de ser enviada logo apos (ou
// durante) uma janela conhecida de instabilidade de sessao - sem isso nao ha como
// diferenciar, so pelos logs, um envio "normal" de um envio que caiu bem no meio da
// janela em que o Signal/WhatsApp pode nao conseguir decifrar do outro lado.
let ultimoPicoDecryptEm = 0;
const JANELA_INSTABILIDADE_POS_PICO_MS = 3 * 60 * 1000;

const RECONNECT_BASE_MS = 1500;
const RECONNECT_MAX_MS = 5 * 60 * 1000;
let tentativasReconexaoSeguidas = 0;

let socketIniciando = false;
let reconnectTimer = null;

// Adicionado 2026-12-07 (URGENTE - bloqueio exclusivo real no Supabase, a pedido do
// Augusto): o backoff de 30-45s no conflito de deploy (abaixo) e so uma mitigacao por
// tempo - nao GARANTE exclusividade, so reduz a chance de disputa. Isto aqui e a garantia
// de verdade: antes de abrir qualquer socket do WhatsApp, a instancia precisa adquirir um
// lock exclusivo numa tabela do Supabase (`whatsapp_session_lock`, projeto eibflplnjhuxozsrjlxh,
// ja criada). So uma instancia pode deter o lock por vez (UPDATE atomico condicionado a
// `lease_expires_at < now()`); quem nao consegue, fica esperando e tentando de novo, sem
// jamais chegar a chamar makeWASocket() - ou seja, as duas instancias NUNCA mais vao se
// autenticar ao mesmo tempo com a mesma sessao, porque a segunda literalmente nao chega a
// tentar enquanto a primeira nao soltar o lock (ou o lock expirar, se a primeira morrer
// sem avisar). A instancia que detem o lock o renova (heartbeat) periodicamente; ao
// receber SIGTERM (o sinal que o Render manda pouco antes de desligar a instancia antiga
// durante um deploy), ela libera o lock imediatamente - isso faz a instancia nova, que
// estava esperando, assumir em segundos em vez de ter que esperar o lease expirar.
const INSTANCE_ID = `${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
const LOCK_ID = 'a76-repasse';
const LOCK_LEASE_MS = 60000;
const LOCK_HEARTBEAT_MS = 10000;
const LOCK_ESPERA_MAXIMA_MS = 90000;
let lockHeartbeatTimer = null;
let temosLockDeSessao = false;
let encerrandoProcesso = false;
// claude-estabilidade-whatsapp: horario (epoch ms) em que o lease local e
// considerado vencido, com a mesma margem de seguranca de 3s que o heartbeat
// ja usava internamente. Exposto no nivel do modulo (em vez de preso dentro
// do closure de iniciarHeartbeatDoLock) pra que o encerramento seguro (SIGTERM)
// saiba quanto tempo ainda resta pra esperar gravacoes pendentes sem
// ultrapassar a validade do lease.
let leaseDeadlineLocal = 0;
let lockAcquiredAt = 0;

async function tentarAdquirirLockDeSessao() {
    const inicio = Date.now();
    const { data, error } = await supabase
    .from('whatsapp_session_lock')
    .update({ instance_id: INSTANCE_ID, lease_expires_at: new Date(inicio + LOCK_LEASE_MS).toISOString() })
    .eq('id', LOCK_ID)
    .lt('lease_expires_at', new Date().toISOString())
    .select();
    if (error) {
          console.error('[Lock] Erro ao tentar adquirir lock exclusivo de sessao:', error.message);
          return false;
    }
    if (data?.length && Date.now() < inicio + LOCK_LEASE_MS - 3000) {
        lockAcquiredAt = inicio;
        return true;
    }
    return false;
}

function iniciarHeartbeatDoLock() {
    if (lockHeartbeatTimer) clearInterval(lockHeartbeatTimer);
    let renovando = false;
    let ultimaRenovacao = lockAcquiredAt;
    leaseDeadlineLocal = lockAcquiredAt + LOCK_LEASE_MS - 3000;
    const parar = (motivo) => {
        temosLockDeSessao = false;
        encerrandoProcesso = true;
        console.error('[Lock] Exclusividade perdida; encerrando processo sem logout. Motivo:', motivo);
        process.exit(1);
    };
    lockHeartbeatTimer = setInterval(async () => {
        if (Date.now() >= leaseDeadlineLocal) return parar('prazo local expirado');
        if (renovando || encerrandoProcesso || Date.now() - ultimaRenovacao < LOCK_HEARTBEAT_MS) return;
        renovando = true;
        try {
            const inicio = Date.now();
            const { data, error } = await supabase.from('whatsapp_session_lock')
                .update({ lease_expires_at: new Date(inicio + LOCK_LEASE_MS).toISOString() })
                .eq('id', LOCK_ID).eq('instance_id', INSTANCE_ID)
                .gt('lease_expires_at', new Date(inicio).toISOString()).select('id');
            if (Date.now() >= leaseDeadlineLocal) return parar('prazo local expirado durante renovacao');
            if (error) { console.error('[Lock] Falha temporaria de renovacao:', error.message); return; }
            if (!data?.length) return parar('registro nao pertence a instancia ou lease expirado');
            leaseDeadlineLocal = inicio + LOCK_LEASE_MS - 3000;
            ultimaRenovacao = inicio;
        } catch (e) {
            console.error('[Lock] Excecao na renovacao:', e.message);
            if (Date.now() >= leaseDeadlineLocal) parar('prazo local expirado apos excecao');
        } finally { renovando = false; }
    }, 1000);
}

async function adquirirLockDeSessaoComEspera() {
    const inicioEspera = Date.now();
    while (true) {
          const ok = await tentarAdquirirLockDeSessao();
          if (ok) {
                temosLockDeSessao = true;
                console.log(`[Lock] Lock exclusivo de sessao adquirido (instancia ${INSTANCE_ID}).`);
                iniciarHeartbeatDoLock();
                return;
          }
          if (Date.now() - inicioEspera > LOCK_ESPERA_MAXIMA_MS) {
                console.error('[Lock] Prazo de espera excedido; continuando a aguardar sem abrir socket.');
                await new Promise((r) => setTimeout(r, 5000));
          }
          console.log('[Lock] Outra instancia ainda detem o lock exclusivo de sessao - aguardando 3s antes de tentar de novo (ela deve liberar sozinha em instantes se estiver sendo desligada por um deploy).');
          await new Promise((r) => setTimeout(r, 3000));
    }
}

async function liberarLockDeSessao(motivo) {
    if (lockHeartbeatTimer) {
          clearInterval(lockHeartbeatTimer);
          lockHeartbeatTimer = null;
    }
    if (!temosLockDeSessao) return;
    temosLockDeSessao = false;
    leaseDeadlineLocal = 0;
    try {
          await supabase
          .from('whatsapp_session_lock')
          .update({ lease_expires_at: new Date().toISOString() })
          .eq('id', LOCK_ID)
          .eq('instance_id', INSTANCE_ID);
          console.log(`[Lock] Lock exclusivo de sessao liberado (${motivo}).`);
    } catch (e) {
          console.error('[Lock] Erro ao liberar lock de sessao:', e.message);
    }
}

// claude-estabilidade-whatsapp: persistencia das chaves Signal (state.keys.set)
// agora passa por um debounce em vez de disparar um re-upload completo e
// SINCRONO do diretorio de auth a cada chamada. Antes, como o Baileys aguarda
// o retorno de keys.set() pra prosseguir, cada chave alterada (o que acontece
// a cada mensagem processada, nao so em creds.update) serializava o proprio
// processamento de mensagens atras de uma rodada de rede pro Supabase. Sob
// rajada (varios grupos postando ao mesmo tempo), isso tanto atrasava o bot
// quanto arriscava deixar o estado persistido defasado em relacao ao disco -
// e e exatamente esse tipo de defasagem que causa Bad MAC apos um restart
// (a sessao reiniciada usa chaves mais antigas do que as que a outra ponta ja
// considera consumidas). Ver lib/estabilidade.js para a logica e os testes.
const PERSISTENCIA_DEBOUNCE_MS = 1000;
const agendadorPersistencia = criarAgendadorDebounced({
    debounceMs: PERSISTENCIA_DEBOUNCE_MS,
    aoDisparar: () => {
        filaUploadAuthState = filaUploadAuthState
            .catch(() => {})
            .then(() => {
                if (!temosLockDeSessao) return undefined;
                return uploadAuthStateToSupabase();
            })
            .catch((e) => {
                console.error('[Auth] Falha ao persistir chaves Signal (debounce) - vai tentar de novo na proxima chave alterada ou no proximo encerramento:', e.message);
            });
    },
});

// claude-estabilidade-whatsapp (revisao 2026-12-08, a pedido do ChatGPT): o
// rastreador abaixo resolve uma falha que passou despercebida na primeira
// versao do override de state.keys.set - setKeysOriginal(data) (a escrita
// local de verdade, dentro de useMultiFileAuthState) e ASSINCRONA de verdade
// (grava arquivo em disco via fs.promises.writeFile e so resolve quando
// termina), mas a chamada a agendadorPersistencia.agendar() acontecia na
// mesma hora em que setKeysOriginal era chamada, SEM esperar essa escrita
// local terminar. Na pratica, sob rajada, isso cria uma janela em que o
// backup pro Supabase (que le o disco com fs.readFileSync, de forma
// sincrona) pode disparar antes que a ultima escrita local tenha de fato
// terminado de gravar - gerando um backup com o diretorio de auth num
// estado inconsistente/parcial, que e exatamente o tipo de descompasso que
// causa Bad MAC depois de um restart. O rastreador deixa o SIGTERM esperar,
// de forma explicita e testavel, que TODAS as escritas locais em andamento
// terminem antes de forcar o flush do backup. Ver lib/estabilidade.js.
const rastreadorEscritasLocais = criarRastreadorDeEscritasPendentes();

process.on('unhandledRejection', (erro) => {
    if (ehErroConhecidoDeRetryBaileys(erro)) {
        console.error('[WhatsApp] Retry interno rejeitado (400); mensagem pode nao ter sido recuperada. Monitorar recorrencia.');
        return;
    }
    console.error('[Processo] Rejeicao nao tratada desconhecida; encerrando.', erro?.message);
    process.exit(1);
});

process.on('SIGTERM', async () => {
    encerrandoProcesso = true;
    if (reconnectTimer) clearTimeout(reconnectTimer);
    reconnectTimer = null;
    const anterior = sockRef;
    sockRef = null;
    try {
        anterior?.end(new Error('Encerramento controlado'));
    } catch (e) {
        // claude-estabilidade-whatsapp: um erro aqui (por exemplo, o socket ja
        // estar fechado) nao e motivo pra abortar o encerramento controlado
        // com exit(1) direto - isso pulava a etapa de esperar as gravacoes
        // pendentes terminarem (ver abaixo), que e justamente o que esta
        // tarefa pede pra garantir. Loga e segue o fluxo normal de
        // encerramento mesmo assim.
        console.error('[WhatsApp] Falha ao encerrar socket (seguindo com o encerramento mesmo assim):', e.message);
    }

    // claude-estabilidade-whatsapp (revisao 2026-12-08): prazo absoluto unico
    // pro encerramento inteiro (escritas locais + flush do backup + upload),
    // calculado UMA vez, respeitando tanto o tempo que resta do lease quanto
    // o teto absoluto. As duas esperas abaixo (escritas locais e upload)
    // dividem esse MESMO prazo em vez de cada uma ganhar seu proprio teto
    // cheio - o que poderia, somadas, estourar a validade do lease.
    const prazoFinal = Date.now() + calcularEsperaSeguraDeFlush({
        leaseDeadlineMs: leaseDeadlineLocal,
        agora: Date.now(),
    });

    // 1) Espera as escritas locais (state.keys.set) que ja estavam em
    // andamento terminarem - sem isso, o flush abaixo poderia disparar o
    // backup enquanto o diretorio de auth ainda esta sendo escrito,
    // persistindo um estado parcial/inconsistente.
    await Promise.race([
        rastreadorEscritasLocais.aguardarTodas(),
        new Promise((r) => setTimeout(r, tempoRestanteAte({ prazoMs: prazoFinal, agora: Date.now() }))),
    ]);

    // 2) So agora forca o disparo do backup pendente (debounce) - o
    // diretorio de auth em disco ja reflete todas as escritas que estavam
    // em andamento quando o SIGTERM chegou (ou o prazo acima se esgotou).
    if (Date.now() < prazoFinal && rastreadorEscritasLocais.quantidadePendente() === 0) {
        agendadorPersistencia.flushImediato();
    }

    // 3) Espera o upload pro Supabase (debounce recem-disparado + qualquer
    // upload que ja estivesse em andamento) terminar, dentro do que resta
    // do mesmo prazo calculado acima.
    await Promise.race([
        filaUploadAuthState.catch(() => {}),
        new Promise((r) => setTimeout(r, tempoRestanteAte({ prazoMs: prazoFinal, agora: Date.now() }))),
    ]);

    // Registra a hora parcial dos contadores de banda antes de sair, para que
    // um deploy nao apague o que foi contado desde a ultima linha [Banda].
    try { contadoresBanda.fecharPeriodo(); } catch (_) {}

    // Nao liberar o lock antecipadamente: o lease expira sozinho apos o
    // processo sair. Isso evita sobreposicao durante o handover do Render
    // (decisao da fase 2, preservada aqui).
    process.exit(0);
});

function agendarReconexao(delayMs) {
    if (encerrandoProcesso || !temosLockDeSessao) return;
    if (reconnectTimer) clearTimeout(reconnectTimer);
    reconnectTimer = setTimeout(() => {
        reconnectTimer = null;
        if (encerrandoProcesso || !temosLockDeSessao) return;
        startSock().catch((e) => {
            console.error('[WhatsApp] Erro ao reconectar:', e.message);
            agendarReconexao(calcularDelayReconexao());
        });
    }, delayMs);
}

function calcularDelayReconexao() {
    const expo = RECONNECT_BASE_MS * Math.pow(2, tentativasReconexaoSeguidas);
    const comTeto = Math.min(expo, RECONNECT_MAX_MS);
    const jitter = comTeto * (0.8 + Math.random() * 0.4);
    return Math.round(jitter);
}

const PADROES_SESSAO_CORROMPIDA = [
    'failed to decrypt message',
    'MessageCounterError',
    'No matching sessions found',
    'No session found to decrypt message',
    'SessionError',
  ];

function pareceErroDeSessaoCorrompida(texto) {
    return PADROES_SESSAO_CORROMPIDA.some((p) => texto.toLowerCase().includes(p.toLowerCase()));
}

const ultimaEntradaPorGrupo = new Map();
// claude-retry-recibo (2026-12-10): ver criarCacheDeRetry em lib/estabilidade.js.
// Fica fora do startSock para sobreviver as reconexoes.
const cacheDeRetryDeMensagens = criarCacheDeRetry();

// claude-fila-interna (2026-12-10): causa raiz do "conectado mas sem ler grupos".
// O Baileys processa toda mensagem recebida numa fila unica (processingMutex) e so
// solta o evento messages.upsert quando a tarefa da vez termina. Em 10/12, a partir
// das 11h03, uma tarefa dessa fila nunca terminou: o socket seguia "conectado", os
// envios funcionavam, mas nenhuma mensagem chegava (zero upsert por horas, mesmo
// depois de reiniciar). Sem confirmacao (receipt) das mensagens, o WhatsApp ainda
// derrubava a conexao periodicamente com "Stream Errored (ack)".
// O vigia abaixo manda uma sonda vazia pela mesma fila a cada 15s. Se ela nao sair
// em 2 min, a fila travou: registra o evento e reabre a conexao PRESERVANDO a
// sessao (sock.end sem logout - nada de QR novo). Se o buffer de eventos ficar
// ligado por mais de 90s seguidos, ele e liberado.
const VIGIA_INTERVALO_MS = 15000;
const VIGIA_LIMITE_FILA_MS = 2 * 60 * 1000;
const VIGIA_LIMITE_BUFFER_MS = 90 * 1000;
const vigiaFilaInterna = criarVigiaDaFilaInterna({
    limiteFilaMs: VIGIA_LIMITE_FILA_MS,
    limiteBufferMs: VIGIA_LIMITE_BUFFER_MS,
    aoBufferPreso: ({ sock, presoMs }) => {
          console.error(`[Vigia] Buffer de eventos do Baileys ligado ha ${Math.round(presoMs / 1000)}s - liberando para as mensagens chegarem ao robo.`);
          try { sock.ev.flush(); } catch (e) { console.error('[Vigia] Falha ao liberar buffer:', e.message); }
    },
    aoTravar: ({ sock, pendenteMs }) => {
          const ultimas = Object.fromEntries([...ultimaEntradaPorGrupo].map(([g, t]) => [g, new Date(t).toISOString()]));
          console.error(`[Vigia] Fila interna do Baileys travada ha ${Math.round(pendenteMs / 1000)}s (nenhuma mensagem recebida pode ser entregue). Reabrindo a conexao sem logout, preservando a sessao. Ultima leitura por grupo: ${JSON.stringify(ultimas)}`);
          supabase.from('bot_eventos').insert({
                tipo: 'fila_interna_baileys_travada',
                detalhe: `Fila interna travada ha ${Math.round(pendenteMs / 1000)}s; conexao reaberta sem logout (sessao preservada).`,
          }).then(({ error }) => { if (error) console.error('[Vigia] Erro ao registrar evento:', error.message); }, (e) => console.error('[Vigia] Erro ao registrar evento:', e.message));
          if (sockRef === sock && !encerrandoProcesso) {
                try { sock.end(new Error('Fila interna do Baileys travada')); } catch (e) { console.error('[Vigia] Falha ao encerrar socket travado:', e.message); }
          }
    },
});
setInterval(() => {
    try {
          vigiaFilaInterna.verificar(sockRef, connectionStatus === 'conectado' && !encerrandoProcesso && temosLockDeSessao);
    } catch (e) {
          console.error('[Vigia] Erro na verificacao:', e.message);
    }
}, VIGIA_INTERVALO_MS).unref();

// claude-aviso-legivel (2026-12-11): vigia de silencio dos grupos (ver
// criarVigiaDeSilencioDosGrupos em lib/estabilidade.js). Em horario de movimento,
// 45 min sem nenhuma mensagem dos grupos -> reconecta sem logout (sessao
// preservada, nada de QR). Depois de 2 reconexoes sem resultado, avisa o Augusto.
const SILENCIO_LIMITE_MS = 45 * 60 * 1000;
const SILENCIO_MAX_RECONEXOES = 2;
const vigiaSilencio = criarVigiaDeSilencioDosGrupos({
    limiteSilencioMs: SILENCIO_LIMITE_MS,
    maxReconexoes: SILENCIO_MAX_RECONEXOES,
});
setInterval(() => {
    try {
          const conectado = connectionStatus === 'conectado' && !encerrandoProcesso && temosLockDeSessao;
          const decisao = vigiaSilencio.verificar(conectado);
          if (!decisao) return;
          const desde = new Date(decisao.silencioDesde).toISOString();
          if (decisao.acao === 'reconectar') {
                console.error(`[Vigia silencio] Nenhuma mensagem dos grupos desde ${desde} em horario de movimento. Reconectando sem logout (tentativa ${decisao.tentativa} de ${SILENCIO_MAX_RECONEXOES}), sessao preservada.`);
                supabase.from('bot_eventos').insert({
                      tipo: 'grupos_silencio_reconexao',
                      detalhe: JSON.stringify({ silencioDesde: decisao.silencioDesde, tentativa: decisao.tentativa }),
                      notificado: true,
                }).then(({ error }) => { if (error) console.error('[Vigia silencio] Erro ao registrar evento:', error.message); }, () => {});
                const sock = sockRef;
                if (sock && !encerrandoProcesso) {
                      try { sock.end(new Error('Grupos sem mensagens - reconexao preventiva')); } catch (e) { console.error('[Vigia silencio] Falha ao encerrar socket:', e.message); }
                }
          } else if (decisao.acao === 'pedir_ajuda') {
                console.error(`[Vigia silencio] Grupos sem mensagens desde ${desde} mesmo depois de ${decisao.tentativas} reconexoes. Avisando o Augusto.`);
                supabase.from('bot_eventos').insert({
                      tipo: 'grupos_sem_mensagens_precisa_ajuda',
                      detalhe: JSON.stringify({ silencioDesde: decisao.silencioDesde, tentativas: decisao.tentativas }),
                }).then(({ error }) => { if (error) console.error('[Vigia silencio] Erro ao registrar evento:', error.message); }, () => {});
          }
    } catch (e) {
          console.error('[Vigia silencio] Erro na verificacao:', e.message);
    }
}, 60 * 1000).unref();
function registrarFalhaDecrypt() {
    const quantidade = contadorDecrypt.registrar();
    if (quantidade > 0) {
          originalConsoleError(`[AutoRecovery] ${quantidade} falhas de descriptografia em menos de ${DECRYPT_FAIL_WINDOW_MS / 1000}s com a conexao aberta (fora da carencia pos-conexao) - instabilidade criptografica detectada; preservando credenciais.`);
          recuperarSessaoCorrompida(quantidade).catch((e) => originalConsoleError('[AutoRecovery] Erro ao recuperar:', e.message));
    }
}

async function recuperarSessaoCorrompida(quantidade) {
    originalConsoleError(`[AutoRecovery] ${quantidade} falhas de decrypt detectadas em menos de ${DECRYPT_FAIL_WINDOW_MS / 1000}s. Credenciais preservadas; somente diagnóstico.`);
    ultimoPicoDecryptEm = Date.now();
    try {
          await supabase.from('bot_eventos').insert({
                  tipo: 'pico_falhas_decrypt_sem_acao_automatica',
                  detalhe: `${quantidade} falhas de decrypt detectadas em ${DECRYPT_FAIL_WINDOW_MS / 1000}s - nenhuma reconexao automatica (credenciais preservadas).`,
          });
    } catch (e) {
          originalConsoleError('[AutoRecovery] Erro ao registrar evento:', e.message);
    }
    // claude-aviso-legivel (2026-12-11): o aviso nao sai mais na hora do pico (a conexao
    // esta instavel e a mensagem chegava ilegivel). Fica no bot_eventos e o envio de
    // avisos pendentes manda quando a conexao estiver estavel.
}

const originalConsoleLog = console.log;
const originalConsoleError = console.error;

function interceptar(original) {
    return function (...args) {
          original.apply(console, args);
          try {
                  const texto = args.map((a) => (typeof a === 'string' ? a : JSON.stringify(a))).join(' ');
                  if (pareceErroDeSessaoCorrompida(texto)) {
                            registrarFalhaDecrypt();
                  }
          } catch (e) {
          }
    };
}

console.log = interceptar(originalConsoleLog);
console.error = interceptar(originalConsoleError);

// claude-aviso-legivel (2026-12-11): avisos de falha para o Augusto.
// Antes o aviso saia logo depois do pico ou da reconexao, com a sessao ainda
// instavel, e chegava ilegivel ("Aguardando mensagem"). Agora: (1) so manda com a
// conexao validada e estavel ha AVISO_ESTABILIDADE_MS e longe de um pico; (2) usa o
// mesmo caminho dos avisos de preco (enviarComConfirmacao), que chegam normalmente;
// (3) junta os eventos pendentes numa mensagem so, em palavras simples, dizendo se
// precisa ou nao fazer algo. Os eventos ficam no bot_eventos para revisao.
const TIPOS_DE_EVENTO_AVISADOS = [
    'fila_interna_baileys_travada',
    'grupos_sem_mensagens_precisa_ajuda',
    'pico_falhas_decrypt_sem_acao_automatica',
    'auto_recovery_sessao_corrompida',
];
const AVISO_ESTABILIDADE_MS = 2 * 60 * 1000;
const AVISO_INTERVALO_MS = 60 * 1000;
const AVISO_IDADE_MAXIMA_MS = 24 * 60 * 60 * 1000;
let envioDeAvisosEmAndamento = false;

async function enviarAvisosPendentes(sock) {
    if (envioDeAvisosEmAndamento || !sock || sockRef !== sock || !selfTargetJid) return;
    const pode = podeEnviarAvisoAgora({
          conectado: connectionStatus === 'conectado' && !encerrandoProcesso && temosLockDeSessao,
          validadoEm: conexaoValidadaEm,
          ultimoPicoEm: ultimoPicoDecryptEm,
          agora: Date.now(),
          estabilidadeMs: AVISO_ESTABILIDADE_MS,
    });
    if (!pode) return;
    envioDeAvisosEmAndamento = true;
    try {
          const { data, error } = await supabase
                .from('bot_eventos')
                .select('id, tipo, detalhe, criado_em')
                .in('tipo', TIPOS_DE_EVENTO_AVISADOS)
                .eq('notificado', false)
                .gte('criado_em', new Date(Date.now() - AVISO_IDADE_MAXIMA_MS).toISOString())
                .order('criado_em', { ascending: true })
                .limit(10);
          if (error) {
                console.error('[Aviso de falha] Erro ao ler eventos pendentes:', error.message);
                return;
          }
          if (!data || !data.length) return;
          const texto = montarAvisoDeFalhas(data);
          if (!texto) return;
          if (sockRef !== sock || connectionStatus !== 'conectado') return;
          await enviarComConfirmacao(sock, selfTargetJid, { text: texto }, `AvisoFalha-${data.length}`);
          const { error: erroUpdate } = await supabase
                .from('bot_eventos')
                .update({ notificado: true })
                .in('id', data.map((e) => e.id));
          if (erroUpdate) console.error('[Aviso de falha] Aviso enviado, mas falhou ao marcar como notificado:', erroUpdate.message);
    } catch (e) {
          originalConsoleError('[Aviso de falha] Erro ao enviar aviso:', e.message);
    } finally {
          envioDeAvisosEmAndamento = false;
    }
}

setInterval(() => {
    enviarAvisosPendentes(sockRef).catch(() => {});
}, AVISO_INTERVALO_MS).unref();

// Adicionado 2026-12-07 (URGENTE - item 6 do pedido: "confirmacao efetiva de entrega antes
// de considerar uma notificacao concluida"). ANTES, todo envio pro self-chat so verificava
// se sock.sendMessage() lancava excecao, e so logava algo quando dava erro - ou seja, o
// unico sinal de "deu certo" era SILENCIO nos logs, indistinguivel de "a chamada nem
// chegou a acontecer". Alem disso, sock.sendMessage() sem erro so confirma que o Baileys
// entregou a mensagem cifrada pro servidor do WhatsApp - NAO confirma que o celular do
// Augusto conseguiu decifrar/exibir ela (e e exatamente isso que "Aguardando mensagem"
// significa do lado de la). Como nao da pra confirmar a decifragem a partir daqui, o
// maximo que da pra fazer e: (1) logar explicitamente todo envio bem-sucedido-ate-o-
// -servidor, e (2) avisar quando o envio aconteceu durante/logo apos uma janela de
// instabilidade de sessao conhecida, ja que esses envios tem mais chance de aparecer
// como "Aguardando mensagem" do outro lado mesmo sem erro nenhum aqui.
async function enviarComConfirmacao(sock, jid, conteudo, origemLog) {
    const dentroDaJanelaDeInstabilidade =
          ultimoPicoDecryptEm && Date.now() - ultimoPicoDecryptEm < JANELA_INSTABILIDADE_POS_PICO_MS;
    await sock.sendMessage(jid, conteudo);
    if (dentroDaJanelaDeInstabilidade) {
          console.log(`[Envio:${origemLog}] Entregue ao WhatsApp (sem excecao), MAS dentro da janela de instabilidade de sessao pos-pico de decrypt - pode aparecer "Aguardando mensagem" no destino ate a sessao resincronizar. Se nao aparecer em alguns minutos, reenviar costuma resolver.`);
    } else {
          console.log(`[Envio:${origemLog}] Entregue ao WhatsApp sem excecao (nao confirma leitura/decifragem no destino).`);
    }
}

// Persistencia incremental da sessao (2026-12-10) - ver lib/persistencia-sessao.js.
// Cada arquivo do diretorio de auth vira uma linha em whatsapp_auth_arquivos e
// cada backup so sobe o que mudou. Se a tabela ainda nao existir no Supabase,
// o robo continua no modo antigo (linha unica em whatsapp_auth_state).
const TABELA_ARQUIVOS_SESSAO = 'whatsapp_auth_arquivos';
let usarTabelaIncremental = false;

// Contadores de banda do backup (2026-12-11) - ver lib/contadores-banda.js.
// Uma linha "[Banda]" por hora no log, so com quantidades e tamanhos.
const contadoresBanda = criarContadoresDeBanda();
contadoresBanda.iniciar();

// So a instancia que detem o lock pode gravar; a checagem e repetida a cada
// lote porque um backup grande pode atravessar a perda do lock.
function exigirLockParaBackup() {
    if (!temosLockDeSessao || Date.now() >= leaseDeadlineLocal) throw new Error('Backup sem lock exclusivo valido');
}

const sincronizadorSessao = criarSincronizadorDeSessao({
    tamanhoLote: 100,
    armazenamento: {
        async gravar(lote) {
            exigirLockParaBackup();
            const agora = new Date().toISOString();
            const linhas = lote.map((l) => ({ state_id: AUTH_STATE_ID, arquivo: l.arquivo, conteudo: l.conteudo, hash: l.hash, atualizado_em: agora }));
            const { error } = await supabase
                .from(TABELA_ARQUIVOS_SESSAO)
                .upsert(linhas, { onConflict: 'state_id,arquivo' });
            if (error) throw new Error(error.message);
            return Buffer.byteLength(JSON.stringify(linhas));
        },
        async apagar(nomes) {
            exigirLockParaBackup();
            const { error } = await supabase
                .from(TABELA_ARQUIVOS_SESSAO)
                .delete()
                .eq('state_id', AUTH_STATE_ID)
                .in('arquivo', nomes);
            if (error) throw new Error(error.message);
            return nomes.reduce((t, n) => t + n.length + 3, 0);
        },
    },
});

function ehTabelaInexistente(error) {
    const msg = String(error?.message || '');
    return error?.code === '42P01' || error?.code === 'PGRST205' || /could not find the table|does not exist/i.test(msg);
}

// Le todas as linhas da sessao na tabela incremental. Paginado porque o
// PostgREST devolve no maximo 1000 linhas por consulta.
async function lerArquivosIncrementais() {
    const linhas = [];
    const PAGINA = 500;
    for (let inicio = 0; ; inicio += PAGINA) {
        const { data, error } = await supabase
            .from(TABELA_ARQUIVOS_SESSAO)
            .select('arquivo, conteudo, hash')
            .eq('state_id', AUTH_STATE_ID)
            .order('arquivo')
            .range(inicio, inicio + PAGINA - 1);
        if (error) return { error };
        linhas.push(...(data || []));
        if (!data || data.length < PAGINA) return { linhas };
    }
}

async function downloadAuthStateFromSupabase(tentativa = 1, maxTentativas = 5) {
    const incremental = await lerArquivosIncrementais();
    let error = null;
    let data = null;
    if (incremental.error && !ehTabelaInexistente(incremental.error)) {
        error = incremental.error;
    } else {
        usarTabelaIncremental = !incremental.error;
        if (incremental.error) {
            console.log('[Auth] Tabela whatsapp_auth_arquivos nao existe ainda - usando o backup em linha unica (modo antigo).');
        } else if (incremental.linhas.some((l) => l.arquivo === ARQUIVO_CREDS)) {
            // creds.json e sempre o ultimo arquivo gravado (ver lib/persistencia-sessao.js):
            // se ele esta na tabela, a primeira copia completa terminou.
            fs.mkdirSync(AUTH_DIR, { recursive: true });
            const base = new Map();
            for (const linha of incremental.linhas) {
                fs.writeFileSync(path.join(AUTH_DIR, linha.arquivo), Buffer.from(linha.conteudo, 'base64'));
                base.set(linha.arquivo, linha.hash);
            }
            sincronizadorSessao.definirBase(base);
            console.log(`[Auth] Restaurada sessao salva por arquivo (${incremental.linhas.length} arquivos).`);
            return { ok: true, restaurou: true };
        } else {
            console.log('[Auth] Tabela por arquivo vazia ou com copia incompleta - restaurando da linha unica; o primeiro backup vai copiar tudo para a tabela nova.');
        }
        const resultado = await supabase
            .from('whatsapp_auth_state')
            .select('files')
            .eq('id', AUTH_STATE_ID)
            .maybeSingle();
        data = resultado.data;
        error = resultado.error;
    }

if (error) {
    if (tentativa < maxTentativas) {
          const espera = Math.min(3000 * tentativa, 15000);
          console.error(`[Auth] Erro de comunicacao ao buscar estado salvo (tentativa ${tentativa}/${maxTentativas}), tentando de novo em ${espera / 1000}s:`, error.message);
          await new Promise((r) => setTimeout(r, espera));
          return downloadAuthStateFromSupabase(tentativa + 1, maxTentativas);
    }
    console.error(`[Auth] CRITICO: falha de comunicacao com o Supabase apos ${tentativa} tentativas (${error.message}). NAO vou tratar isso como "sem sessao".`);
    return { ok: false };
}
    if (!data || !data.files) {
          console.log('[Auth] Consulta ao Supabase funcionou e nao ha sessao salva (ausencia real de credenciais) - prosseguindo sem restaurar (normal na primeira vez).');
          return { ok: true, restaurou: false };
    }

fs.mkdirSync(AUTH_DIR, { recursive: true });
    const files = data.files;
    for (const [filename, base64Content] of Object.entries(files)) {
          fs.writeFileSync(path.join(AUTH_DIR, filename), Buffer.from(base64Content, 'base64'));
    }
    console.log(`[Auth] Restaurada sessao salva (${Object.keys(files).length} arquivos).`);
    return { ok: true, restaurou: true };
}

let filaUploadAuthState = Promise.resolve();
function uploadAuthStateToSupabaseSerializado() {
    filaUploadAuthState = filaUploadAuthState
    .catch(() => {})
    .then(() => uploadAuthStateToSupabase());
    return filaUploadAuthState;
}

function salvarCredenciaisSerializado(saveCredsFn) {
    filaUploadAuthState = filaUploadAuthState
    .catch(() => {})
    .then(() => {
        // claude-estabilidade-whatsapp: o guard aqui e so sobre deter o lock
        // exclusivo (nunca persistir sem exclusividade garantida) - NAO sobre
        // estar ou nao em encerramento controlado. Uma gravacao que ja estava
        // na fila quando o SIGTERM chegou precisa poder terminar (e o proprio
        // SIGTERM agora espera essa fila terminar, dentro do tempo que o
        // lease ainda permite) - abortar aqui so porque encerrandoProcesso
        // ficou true e exatamente o bug que fazia a ultima alteracao de
        // sessao se perder num restart.
        if (!temosLockDeSessao) throw new Error('Persistencia sem lock exclusivo');
        return saveCredsFn();
    })
    .then(() => uploadAuthStateToSupabase());
    return filaUploadAuthState;
}

let ultimaPersistenciaFalhouEm = null;
async function uploadAuthStateToSupabase(tentativa = 1) {
    try {
          // claude-estabilidade-whatsapp: mesmo raciocinio do guard acima -
          // so o lock importa, nao o encerrandoProcesso.
          if (!temosLockDeSessao || Date.now() >= leaseDeadlineLocal) throw new Error('Backup sem lock exclusivo valido');
          while (rastreadorEscritasLocais.quantidadePendente() > 0) {
              await rastreadorEscritasLocais.aguardarTodas();
              if (!temosLockDeSessao || Date.now() >= leaseDeadlineLocal) throw new Error('Backup sem lock exclusivo valido');
          }
          if (!fs.existsSync(AUTH_DIR)) return;
          const filenames = fs.readdirSync(AUTH_DIR);
          const arquivos = {};
          for (const filename of filenames) {
                  const full = path.join(AUTH_DIR, filename);
                  if (fs.statSync(full).isFile()) {
                            arquivos[filename] = fs.readFileSync(full);
                  }
          }
          let error = null;
          if (usarTabelaIncremental) {
                  try {
                            const r = await sincronizadorSessao.sincronizar(arquivos);
                            contadoresBanda.backupIncremental(r);
                            if (r.gravados >= 20 || r.apagados >= 20) {
                                      console.log(`[Auth] Backup por arquivo: ${r.gravados} gravado(s), ${r.apagados} apagado(s).`);
                            }
                  } catch (e) {
                            error = { message: e.message };
                  }
          } else {
                  const files = {};
                  for (const [nome, conteudo] of Object.entries(arquivos)) files[nome] = conteudo.toString('base64');
                  ({ error } = await supabase
                  .from('whatsapp_auth_state')
                  .upsert({ id: AUTH_STATE_ID, files, atualizado_em: new Date().toISOString() }));
                  if (!error) contadoresBanda.backupCompleto(Buffer.byteLength(JSON.stringify(files)));
          }
          if (error) {
                  if (tentativa < 3) {
                            console.error(`[Auth] Erro ao salvar estado (tentativa ${tentativa}), tentando novamente em 2s:`, error.message);
                            contadoresBanda.retentativa();
                            await new Promise((r) => setTimeout(r, 2000));
                            return uploadAuthStateToSupabase(tentativa + 1);
                  }
                  console.error(`[Auth] Falha ao salvar estado apos ${tentativa} tentativas:`, error.message);
                  contadoresBanda.falha();
                  ultimaPersistenciaFalhouEm = new Date().toISOString();
                  throw new Error(`Falha ao persistir auth state no Supabase apos ${tentativa} tentativas: ${error.message}`);
          }
          ultimaPersistenciaFalhouEm = null;
    } catch (e) {
          if (e && e.message && e.message.startsWith('Falha ao persistir auth state')) {
                  throw e;
          }
          if (tentativa < 3) {
                  console.error(`[Auth] Erro inesperado ao salvar estado (tentativa ${tentativa}), tentando novamente em 2s:`, e.message);
                  contadoresBanda.retentativa();
                  await new Promise((r) => setTimeout(r, 2000));
                  return uploadAuthStateToSupabase(tentativa + 1);
          }
          console.error(`[Auth] Erro inesperado ao salvar estado apos ${tentativa} tentativas:`, e.message);
          contadoresBanda.falha();
          ultimaPersistenciaFalhouEm = new Date().toISOString();
          throw e;
    }
}

function atualizarSelfJidDasCreds(sock) {
    try {
          const me = sock?.authState?.creds?.me;
          if (me?.lid) {
                  selfLidBare = String(me.lid).split(':')[0].split('@')[0];
                  const novoJid = `${selfLidBare}@lid`;
                  if (novoJid !== selfTargetJid) {
                            console.log(`[Auth] Conta tem @lid migrado. Usando ${novoJid} para self-chat (antes: ${selfTargetJid}).`);
                  }
                  selfTargetJid = novoJid;
          } else if (AUGUSTO_PHONE_JID) {
                  selfTargetJid = AUGUSTO_PHONE_JID;
          }
    } catch (e) {
          console.error('[Auth] Erro ao ler lid das creds:', e.message);
    }
}

function normalizarJid(jid) {
    if (typeof jid !== 'string') return '';
    return jid.trim().toLowerCase().replace(/:\d+(?=@)/, '');
}

function ehJidDoAugusto(jid) {
    const bare = normalizarJid(jid);
    if (!bare) return false;
    return bare === normalizarJid(AUGUSTO_PHONE_JID) ||
        (Boolean(selfLidBare) && bare === `${selfLidBare}@lid`);
}

function dispararPublicacaoInstantanea(codigo) {
    if (!N8N_PUBLICAR_WEBHOOK_URL) return;
    fetch(N8N_PUBLICAR_WEBHOOK_URL, { method: 'POST', signal: AbortSignal.timeout(15000) })
    .then((response) => {
        if (!response.ok) throw new Error(`Webhook HTTP ${response.status}`);
        console.log(`[Publicacao] Webhook instantaneo aceito (HTTP ${response.status}) para ${codigo}.`);
    })
    .catch((e) => console.error(`[Publicacao] Falha ao disparar webhook instantaneo para ${codigo} (vai cair no ciclo de 30 min mesmo assim):`, e.message));
}

async function resolverVersaoProtocolo() {
    try {
          const resultado = await fetchLatestWaWebVersion({});
          if (resultado && resultado.version) {
                  console.log(`[WhatsApp] Versao de protocolo (fetchLatestWaWebVersion): ${JSON.stringify(resultado.version)} isLatest=${resultado.isLatest}`);
                  return resultado.version;
          }
          throw new Error('fetchLatestWaWebVersion nao retornou uma versao valida.');
    } catch (e) {
          console.error('[WhatsApp] Falha ao buscar versao via fetchLatestWaWebVersion, usando fallback fetchLatestBaileysVersion:', e.message);
          try {
                  const fallback = await fetchLatestBaileysVersion();
                  console.log(`[WhatsApp] Versao de protocolo (fallback fetchLatestBaileysVersion): ${JSON.stringify(fallback.version)} isLatest=${fallback.isLatest}`);
                  return fallback.version;
          } catch (e2) {
                  console.error('[WhatsApp] Falha tambem no fallback fetchLatestBaileysVersion:', e2.message);
                  return undefined;
          }
    }
}

let authRestauradoNesteProcesso = false;
async function startSock() {
    if (socketIniciando) {
          console.log('[WhatsApp] startSock() ja em andamento - ignorando chamada duplicada.');
          return sockRef;
    }
    socketIniciando = true;
    try {
    // Adicionado 2026-12-07 (URGENTE): so adquire o lock exclusivo UMA vez por processo
    // (na primeira chamada de startSock) - reconexoes subsequentes dentro do MESMO
    // processo ja estao cobertas pelo heartbeat que mantem o lock renovado. Isso garante
    // que nenhum socket do WhatsApp seja aberto antes de confirmarmos exclusividade.
    if (!temosLockDeSessao) {
          await adquirirLockDeSessaoComEspera();
    }
    if (!authRestauradoNesteProcesso) {
// Controlled re-pair: separate auth namespace preserves the previous backup.
    let estadoAuth = await downloadAuthStateFromSupabase();
    let esperaRetentativaMs = 5000;
    while (!estadoAuth.ok) {
          connectionStatus = 'verificando_sessao';
          console.error(`[Auth] Nao foi possivel confirmar o estado da sessao no Supabase (falha de comunicacao) - aguardando ${esperaRetentativaMs / 1000}s antes de tentar de novo, SEM prosseguir para criar um socket novo.`);
          await new Promise((r) => setTimeout(r, esperaRetentativaMs));
          esperaRetentativaMs = Math.min(esperaRetentativaMs * 1.5, 60000);
          estadoAuth = await downloadAuthStateFromSupabase();
    }
    if (estadoAuth.restaurou) {
          console.log('[Auth] Sessao existente confirmada e restaurada - prosseguindo com a sessao recuperada (sem novo pareamento).');
    } else {
          console.log('[Auth] Confirmado: nao ha sessao salva ainda (ausencia real de credenciais) - prosseguindo para gerar QR/pareamento novo, normalmente.');
    }

authRestauradoNesteProcesso = true;
    } else {
        await filaUploadAuthState;
    }

const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
    const setKeysOriginal = state.keys.set.bind(state.keys);
    // claude-estabilidade-whatsapp (revisao 2026-12-08): so agenda o backup
    // DEPOIS que a escrita local (setKeysOriginal, que e assincrona de
    // verdade dentro do useMultiFileAuthState do Baileys) confirma ter
    // terminado - nunca antes, e nunca se essa escrita falhar (nesse caso
    // so loga o erro, sem agendar backup nenhum, pra nao persistir um
    // estado incompleto/desatualizado). O retorno continua sendo a mesma
    // promise da escrita local, entao o Baileys continua esperando
    // exatamente o que ja esperava antes. Ver criarGravadorDeChavesComPersistencia
    // em lib/estabilidade.js para a logica isolada e testada.
    state.keys.set = criarGravadorDeChavesComPersistencia({
        setKeysOriginal,
        agendadorPersistencia,
        rastreador: rastreadorEscritasLocais,
        aoFalhar: (e) => {
            console.error('[Auth] Escrita local de chaves Signal falhou - NAO vou agendar backup pra nao persistir um estado incompleto/desatualizado:', e.message);
        },
    });
    const version = await resolverVersaoProtocolo();
    if (!temosLockDeSessao || encerrandoProcesso) throw new Error('Sessao sem lock exclusivo');

const sock = makeWASocket({
    version,
    auth: state,
    logger: pino({ level: BAILEYS_LOG_LEVEL, hooks: { logMethod(args, method) {
        try {
            const texto = args.map(a => typeof a === 'string' ? a : JSON.stringify(a)).join(' ');
            if (pareceErroDeSessaoCorrompida(texto)) registrarFalhaDecrypt();
        } catch (_) {}
        return method.apply(this, args);
    } } }),
    printQRInTerminal: false,
    browser: Browsers.ubuntu('Chrome'),
    connectTimeoutMs: 60000,
    defaultQueryTimeoutMs: 45000,
    keepAliveIntervalMs: 25000,
    fireInitQueries: false,
    // claude-fila-interna (2026-12-10): o robo so le mensagens novas dos grupos e
    // nunca usa o historico. Com o padrao do Baileys (sincronizar todo historico),
    // cada conexao baixava o historico e rodava a sincronizacao de estado DENTRO
    // da fila unica de mensagens - ponto em que a fila travou em 10/12. Desligar
    // isso tira esse trabalho da fila e ainda economiza banda no Render.
    shouldSyncHistoryMessage: () => false,
    msgRetryCounterCache: cacheDeRetryDeMensagens,
    // Os downloads internos do Baileys (historico, midia, patches) nao tinham
    // timeout nenhum; um download parado segurava a fila para sempre.
    options: { timeout: 30000 },
});

sockRef = sock;

// claude-lotes-offline (2026-12-10): ver criarPedidorDeLotesOffline em lib/estabilidade.js.
// Sem isto, a entrega das mensagens acumuladas parava no primeiro lote e o servidor
// segurava todas as mensagens novas dos grupos com o robo aparecendo "conectado".
const pedidorDeLotesOffline = criarPedidorDeLotesOffline({
    enviarPedido: (no) => sock.sendNode(no),
    aoPedir: (n) => console.log(`[Offline] Pedindo o lote ${n} de mensagens acumuladas ao WhatsApp.`),
    aoFalhar: (e) => console.warn('[Offline] Falha ao pedir o proximo lote (vou tentar de novo):', e.message),
});
sock.ws.on('CB:ib,,offline_preview', () => pedidorDeLotesOffline.aoPreview());
sock.ws.on('frame', (quadro) => {
    try { pedidorDeLotesOffline.aoQuadro(quadro); } catch (_) {}
});
sock.ws.on('CB:ib,,offline', (no) => {
    pedidorDeLotesOffline.aoFim();
    const total = no?.content?.[0]?.attrs?.count;
    console.log(`[Offline] Entrega das mensagens acumuladas concluida (${total ?? '?'} itens) - leitura ao vivo liberada.`);
});
sock.ws.on('close', () => pedidorDeLotesOffline.parar());

sock.ev.on('creds.update', async () => {
    if (sockRef !== sock || encerrandoProcesso || !temosLockDeSessao) return;
    try {
          await salvarCredenciaisSerializado(saveCreds);
    } catch (e) {
          console.error('[Auth] Falha ao persistir credenciais apos creds.update (processo continua rodando, mas o backup no Supabase ficou desatualizado):', e.message);
    }
});

sock.ev.on('connection.update', async (update) => {
    if (sockRef !== sock || encerrandoProcesso || !temosLockDeSessao) return;
    const { connection, lastDisconnect, qr } = update;

             if (qr) {
                   latestQr = qr;
                   latestQrAt = Date.now();
                   connectionStatus = 'aguardando_qr';
                   console.log('[WhatsApp] Novo QR code gerado. Acesse /qr para escanear.');
             }

             if (connection === 'open') {
                   latestQr = null;
                   connectionStatus = 'validando_conexao';
                   contadorDecrypt.aoConectar();
                   conexaoValidadaEm = 0;
                   tentativasReconexaoSeguidas = 0;
                   console.log('[WhatsApp] Conectado!');
                   atualizarSelfJidDasCreds(sock);
                   try {
                         await uploadAuthStateToSupabaseSerializado();
                         console.log('[Auth] Sessao persistida com sucesso no Supabase apos conectar.');
                   } catch (e) {
                         console.error('[Auth] Falha ao confirmar persistencia da sessao no Supabase apos conectar (sessao local em disco continua valida):', e.message);
                   }
                   if (!(await refreshGroupList(sock))) {
                         if (sockRef === sock && connectionStatus === 'validando_conexao' && !encerrandoProcesso) {
                               console.error('[WhatsApp] Validacao inicial falhou; encerrando socket sem logout.');
                               sock.end(new Error('Falha na validacao inicial'));
                         }
                         return;
                   }
                   if (sockRef !== sock || connectionStatus !== 'validando_conexao' || encerrandoProcesso) return;
                   connectionStatus = 'conectado';
                   conexaoValidadaEm = Date.now();
                   console.log('[WhatsApp] Comunicacao validada.');
             }

             if (connection === 'close') {
                   if (encerrandoProcesso) {
                         console.log('[WhatsApp] Conexao fechada durante encerramento do processo (SIGTERM) - nao reconectando.');
                         return;
                   }
                   connectionStatus = 'desconectado';
                   conexaoValidadaEm = 0;
                   contadorDecrypt.aoDesconectar();
                   contadoresBanda.reconexao();
                   latestQr = null;
                   const statusCode = lastDisconnect?.error?.output?.statusCode;
                   const motivoDetalhado = lastDisconnect?.error?.message || lastDisconnect?.error?.output?.payload?.message || '(sem detalhe)';
                   const shouldReconnect = statusCode !== DisconnectReason.loggedOut;
                   console.log('[WhatsApp] Conexao fechada. Reconectar?', shouldReconnect, 'statusCode:', statusCode, '| motivo:', motivoDetalhado);

                   // Adicionado 2026-12-07 (URGENTE - causa raiz real encontrada): statusCode 440
                   // com motivo "Stream Errored (conflict)" significa que OUTRO socket (quase
                   // sempre a instancia NOVA do proprio Render, durante um deploy) acabou de se
                   // autenticar com as MESMAS credenciais e "expulsou" este. Confirmado nos logs:
                   // durante toda janela de handover de um deploy (instancia antiga ainda viva +
                   // instancia nova subindo), as duas ficavam se derrubando uma a outra a cada
                   // poucos segundos - e e exatamente nessas janelas de disputa que os picos de
                   // falha de decrypt (Bad MAC / No matching sessions) aconteciam, nao por acaso.
                   // Antes, essa instancia tentava reconectar com o MESMO backoff curto (poucos
                   // segundos) de qualquer outra desconexao, entao as duas instancias ficavam
                   // brigando repetidamente pela mesma sessao ate o Render finalmente derrubar a
                   // antiga (minutos depois). Agora: ao detectar especificamente esse motivo de
                   // conflito, esta instancia espera bem mais (30-45s, bem mais que o tempo que o
                   // Render leva pra finalizar o handover de deploy) antes de tentar de novo, em
                   // vez de entrar na briga imediatamente - encurtando (idealmente eliminando) a
                   // janela de disputa e, com isso, a causa mais provavel dos picos de decrypt
                   // observados logo apos deploys e reconexoes.
                   const ehConflitoDeOutraInstancia =
                         statusCode === 440 || /conflict/i.test(motivoDetalhado);

                   // 2026-12-08 (incidente 401 apos pareamento): o 515 "restart required"
                   // e o passo NORMAL logo depois de escanear o QR - o WhatsApp exige que o
                   // socket reconecte na hora para concluir o pareamento. Antes, ele caia no
                   // backoff exponencial (que ja estava em ~4-5 min por causa dos ciclos de QR
                   // expirado) e o celular desistia, devolvendo 401. Agora reconecta em 1s.
                   // Da mesma forma, QR expirado sem ninguem escanear (408 "QR refs attempts
                   // ended") nao e falha de conexao: gera um QR novo em 2s sem aumentar o
                   // contador, para a pagina /qr nunca ficar minutos sem QR.
                   const ehReinicioPosPareamento = statusCode === DisconnectReason.restartRequired;
                   const ehQrExpirado = statusCode === 408 && /QR refs attempts ended/i.test(motivoDetalhado);

                   if (shouldReconnect && ehReinicioPosPareamento) {
                           console.log('[WhatsApp] Pareamento aceito (515 restart required) - reconectando imediatamente para concluir o login.');
                           tentativasReconexaoSeguidas = 0;
                           agendarReconexao(1000);
                   } else if (shouldReconnect && ehQrExpirado) {
                           console.log('[WhatsApp] QR expirou sem leitura - gerando um novo em 2s.');
                           agendarReconexao(2000);
                   } else if (shouldReconnect && ehConflitoDeOutraInstancia) {
                           const delayConflito = 30000 + Math.round(Math.random() * 15000);
                           console.log(`[WhatsApp] Conflito de sessao (outra instancia conectou - provavelmente deploy em andamento). Esperando ${Math.round(delayConflito / 1000)}s antes de tentar reconectar, em vez de brigar imediatamente pela sessao.`);
                           agendarReconexao(delayConflito);
                   } else if (shouldReconnect) {
                           tentativasReconexaoSeguidas += 1;
                           const delay = calcularDelayReconexao();
                           console.log(`[WhatsApp] Tentativa de reconexao #${tentativasReconexaoSeguidas} em ${Math.round(delay / 1000)}s.`);
                           agendarReconexao(delay);
                   } else {
                           console.log('[WhatsApp] Deslogado (loggedOut). Apague a sessao salva e escaneie o QR de novo.');
                   }
             }
});

sock.ev.on('messages.upsert', async ({ messages, type }) => {
    if (sockRef !== sock || encerrandoProcesso || !temosLockDeSessao) return;
    console.log(`[Entrada WA] upsert tipo=${type} total=${messages.length} grupos=${messages.filter(m => m.key?.remoteJid?.endsWith('@g.us')).length} autorizados=${messages.filter(m => TARGET_GROUP_IDS.includes(m.key?.remoteJid)).length}`);
    if (type !== 'notify') {
          // Baileys as vezes entrega mensagens realmente novas com type !== 'notify'
          // (por exemplo 'append') logo apos uma reconexao/resync de sessao - se a
          // gente simplesmente ignorar tudo que nao for 'notify', mensagens novas de
          // grupo e respostas de aprovacao do proprio numero podem ser descartadas em
          // silencio exatamente nas janelas de instabilidade (exatamente o padrao do
          // "furo" relatado). Para nao reprocessar um dump inteiro de historico antigo
          // num resync, so aceitamos esse tipo alternativo quando a mensagem em si e
          // recente (ultimos 10 minutos) - mensagens de verdade novas, mensagens de
          // historico antigo continuam sendo ignoradas.
          const JANELA_RECUPERACAO_S = 60 * 60;
          const agora = Math.floor(Date.now() / 1000);
          messages = messages.filter((m) => {
                const ts = Number(m.messageTimestamp) || 0;
                return ts > 0 && agora >= ts && agora - ts <= (TARGET_GROUP_IDS.includes(m.key?.remoteJid) ? JANELA_RECUPERACAO_S : 10 * 60);
          });
          if (!messages.length) {
                console.log(`[Mensagem] Upsert type="${type}" ignorado (${messages.length} msg(ns), nenhuma recente - provavelmente resync de historico antigo).`);
                return;
          }
          console.log(`[Mensagem] Recebido upsert com type="${type}" contendo mensagem(ns) recente(s) - processando mesmo assim (nao descartando como historico antigo).`);
    }
    for (const msg of messages) {
          const grupo = msg.key?.remoteJid;
          if (TARGET_GROUP_IDS.includes(grupo) && msg.message && !msg.key?.fromMe) {
              ultimaEntradaPorGrupo.set(grupo, Date.now());
              vigiaSilencio.aoReceberMensagemDeGrupo();
              console.log('[Leitura grupo] ' + JSON.stringify({grupo, recebidoEm: new Date().toISOString()}));
          }
          try {
                  await handleIncomingMessage(sock, msg);
          } catch (e) {
                  console.error('[Mensagem] Erro ao processar:', e.message);
          }
    }
});

return sock;
    } finally {
          socketIniciando = false;
    }
}

async function refreshGroupList(sock) {
    try {
          const groups = await sock.groupFetchAllParticipating();
          knownGroups = Object.values(groups).map((g) => ({ id: g.id, nome: g.subject }));
          try {
                lidParaNumero = mapaLidParaNumero(Object.values(groups).filter((g) => TARGET_GROUP_IDS.includes(g.id)));
                console.log(`[Fonte] ${lidParaNumero.size} participante(s) dos grupos autorizados com numero conhecido.`);
          } catch (e) {
                console.error('[Fonte] Erro ao montar numeros dos participantes:', e.message);
          }
          console.log('[Auditoria Connect] ' + JSON.stringify(Object.values(groups).filter(g => /CONNECT REPASSES/i.test(g.subject || '')).map(g => ({id:g.id, comunidade:g.isCommunity === true, avisos:g.isCommunityAnnounce === true, parent:g.linkedParent || null, autorizado:TARGET_GROUP_IDS.includes(g.id)}))));
          console.log(`[Grupos] ${knownGroups.length} grupo(s) encontrado(s); autorizados configurados=${TARGET_GROUP_IDS.length}, encontrados=${knownGroups.filter(g => TARGET_GROUP_IDS.includes(g.id)).length}`);
          console.log('[Grupos autorizados] ' + JSON.stringify(knownGroups.filter(g => TARGET_GROUP_IDS.includes(g.id)).map(g => g.nome)));
          return true;
    } catch (e) {
          console.error('[Grupos] Erro ao listar:', e.message);
          return false;
    }
}

function extractText(msg) {
    const m = msg.message;
    if (!m) return '';
    return (
          m.conversation ||
          m.extendedTextMessage?.text ||
          m.imageMessage?.caption ||
          m.videoMessage?.caption ||
          ''
          );
}

function parseAprovacao(texto) {
    const match = (texto || '').trim().match(/^(A76-\d{4})\s*[:\-]?\s*([\d.,]+)/i);
    if (!match) return null;
    const codigo = match[1].toUpperCase();
    const valorBruto = match[2].replace(/\./g, '').replace(',', '.');
    const valor = parseFloat(valorBruto);
    if (!valor || valor <= 0) return null;
    return { codigo, valor };
}

async function handleAprovacaoPreco(sock, texto) {
    const parsed = parseAprovacao(texto);
    if (!parsed) return false;

const { data: veiculo, error: buscaErr } = await supabaseSite
  .from('veiculos')
  .select('id, codigo, marca, modelo, status')
  .eq('codigo', parsed.codigo)
  .maybeSingle();

  if (buscaErr) {
        console.error('[Aprovacao] Erro ao buscar veiculo:', buscaErr.message);
        return true;
  }
    if (!veiculo) {
          await enviarComConfirmacao(sock, selfTargetJid, { text: `Nao encontrei nenhum carro com o codigo ${parsed.codigo}.` }, 'Aprovacao-NaoEncontrado');
          return true;
    }
    if (veiculo.status !== 'preparacao') {
          await enviarComConfirmacao(sock, selfTargetJid, { text: `${parsed.codigo} ja esta com status "${veiculo.status}", nao precisa aprovar de novo.` }, 'Aprovacao-JaAprovado');
          return true;
    }

const { data: atualizados, error: updateErr } = await supabaseSite
  .from('veiculos')
  .update({ preco: parsed.valor, status: 'aguardando_publicacao' })
  .eq('id', veiculo.id).eq('status', 'preparacao').select('id');

  if (updateErr) {
        console.error('[Aprovacao] Erro ao atualizar veiculo:', updateErr.message);
        await enviarComConfirmacao(sock, selfTargetJid, { text: `Deu erro ao aprovar ${parsed.codigo}. Tenta de novo em alguns minutos.` }, 'Aprovacao-ErroUpdate');
        return true;
  }

  if (!atualizados?.length) {
      await enviarComConfirmacao(sock, selfTargetJid, { text: `${parsed.codigo} ja foi processado ou mudou de status.` }, 'Aprovacao-SemAlteracao');
      return true;
  }
  dispararPublicacaoInstantanea(parsed.codigo);

  await enviarComConfirmacao(
        sock,
        selfTargetJid,
        { text: `${parsed.codigo} (${veiculo.marca} ${veiculo.modelo}) aprovado com valor R$ ${parsed.valor.toLocaleString('pt-BR')}. Vou publicar no site e no Instagram/Facebook em instantes.` },
        'Aprovacao-Confirmacao'
  );
    return true;
}

// claude-fotos (2026-12-15): recebimento de fotos dos grupos de repasse.
const fotosEmAndamento = new Set();
const loggerMidia = pino({ level: 'warn' });

async function buscarMensagemSalva(messageId) {
    try {
        const { data, error } = await supabase
            .from('repasse_grupo_mensagens')
            .select('id, tem_foto, foto_url')
            .eq('mensagem_id', messageId)
            .limit(1);
        if (error) {
            console.warn('[Foto] Nao consegui conferir a mensagem no banco (sigo com o download):', error.message);
            return null;
        }
        return (data && data[0]) || null;
    } catch (e) {
        console.warn('[Foto] Erro ao conferir a mensagem no banco (sigo com o download):', e.message);
        return null;
    }
}

async function salvarFotoDaMensagem(msg, remoteJid, messageId) {
    try {
        const ctx = { logger: loggerMidia };
        if (sockRef && typeof sockRef.updateMediaMessage === 'function') {
            ctx.reuploadRequest = (m) => sockRef.updateMediaMessage(m);
        }
        const buffer = await downloadMediaMessage(msg, 'buffer', { timeout: 30000 }, ctx);
        const filename = `${remoteJid.replace('@g.us', '')}_${messageId}.jpg`;
        const { error: upErr } = await supabase.storage
            .from('repasse-raw')
            .upload(filename, buffer, { contentType: 'image/jpeg', upsert: true });
        if (upErr) {
            console.error('[Foto] Erro no upload:', upErr.message);
            return null;
        }
        const { data } = supabase.storage.from('repasse-raw').getPublicUrl(filename);
        return data.publicUrl;
    } catch (e) {
        console.error('[Foto] Erro ao baixar midia:', e.message);
        return null;
    }
}

async function gravarFotoUrl(messageId, fotoUrl) {
    const { error } = await supabase
        .from('repasse_grupo_mensagens')
        .update({ foto_url: fotoUrl })
        .eq('mensagem_id', messageId)
        .is('foto_url', null);
    if (error) {
        console.error('[Foto] Erro ao gravar o link da foto:', error.message);
        return false;
    }
    return true;
}

const filaFotos = criarFilaRetentativaFotos({
    tentar: async ({ msg, remoteJid, messageId }) => {
        const url = await salvarFotoDaMensagem(msg, remoteJid, messageId);
        if (!url) return false;
        return gravarFotoUrl(messageId, url);
    },
});

async function handleIncomingMessage(sock, msg) {
    const remoteJid = msg.key.remoteJid || '';
    const isSelfChat = !remoteJid.endsWith('@g.us') && (ehJidDoAugusto(remoteJid) || ehJidDoAugusto(msg.key.remoteJidAlt));

  if (msg.key.fromMe && !isSelfChat) {
        if (parseAprovacao(extractText(msg))) console.warn('[Aprovacao] Comando descartado: self-chat nao reconhecido; alt presente=' + Boolean(msg.key.remoteJidAlt));
        return;
    }

  if (isSelfChat) {
        const texto = extractText(msg);
        if (msg.key.fromMe && parseAprovacao(texto)) {
            console.log('[Aprovacao] Comando autorizado recebido: ' + parseAprovacao(texto).codigo);
            await handleAprovacaoPreco(sock, texto);
        }
        return;
  }

  if (!remoteJid.endsWith('@g.us')) return;

if (TARGET_GROUP_IDS.length === 0) {
    console.warn('[Grupos] TARGET_GROUP_IDS vazio - ignorando mensagem de grupo (nenhum grupo autorizado). Configure a env var pra voltar a ler os grupos de repasse.');
    return;
}
if (!TARGET_GROUP_IDS.includes(remoteJid)) return;
    if (!msg.message || !msg.key.id) return;

const grupoInfo = knownGroups.find((g) => g.id === remoteJid);
    const grupoNome = grupoInfo?.nome || remoteJid;
    const texto = extractText(msg);
    const hasImage = !!msg.message?.imageMessage;
    const messageId = msg.key.id;
    const remetente = msg.key.participant || msg.participant || 'desconhecido';
    const { nome: remetenteNome, numero: remetenteNumero } = extrairRemetente(msg, lidParaNumero);
    lembrarNome(nomesPorRemetente, remetente, remetenteNome);

let fotoUrl = null;
    if (hasImage) {
        // claude-fotos (2026-12-15): antes de baixar, confere pelo ID da mensagem
        // se a foto ja foi salva. Foto que falhou antes ganha nova tentativa.
        const existente = await buscarMensagemSalva(messageId);
        const decisao = decidirFoto(messageId, existente, fotosEmAndamento);
        if (decisao.acao === 'pular') {
            console.log(`[Foto] ${messageId}: download pulado (${decisao.motivo}).`);
            return;
        }
        fotosEmAndamento.add(messageId);
        try {
            fotoUrl = await salvarFotoDaMensagem(msg, remoteJid, messageId);
        } finally {
            fotosEmAndamento.delete(messageId);
        }
        if (!fotoUrl) {
            filaFotos.adicionar(messageId, { msg, remoteJid, messageId });
        } else if (decisao.acao === 'retentar') {
            await gravarFotoUrl(messageId, fotoUrl);
            console.log(`[Foto] ${messageId}: foto que tinha falhado foi salva agora.`);
        }
    }

console.log(`[Grupo: ${grupoNome}] ${remetente}: ${texto || '(sem texto)'}${hasImage ? ' [+ foto]' : ''}`);

const linhaMensagem = {
        grupo_id: remoteJid,
        grupo_nome: grupoNome,
        remetente,
        mensagem_id: messageId,
        texto,
        tem_foto: hasImage,
        foto_url: fotoUrl,
        remetente_nome: remetenteNome,
        remetente_numero: remetenteNumero,
};
let { error } = await supabase.from('repasse_grupo_mensagens').upsert(
  linhaMensagem,
  { onConflict: 'mensagem_id', ignoreDuplicates: true }
    );
    if (error && /remetente_(nome|numero)/.test(error.message || '')) {
        // Colunas novas ainda nao existem no banco: salva como antes.
        console.warn('[DB] Colunas de fonte ausentes - salvando sem nome/numero do remetente.');
        const { remetente_nome, remetente_numero, ...semFonte } = linhaMensagem;
        ({ error } = await supabase.from('repasse_grupo_mensagens').upsert(
            semFonte,
            { onConflict: 'mensagem_id', ignoreDuplicates: true }
        ));
    }
    if (error) console.error('[DB] Erro ao salvar mensagem:', error.message);
    else console.log('[DB] Mensagem de grupo autorizado persistida com sucesso.');
}

app.get('/', (req, res) => {
    res.send(`Status: ${connectionStatus}`);
});

app.get('/banda', (req, res) => {
    res.set('Cache-Control', 'no-store');
    res.json(contadoresBanda.resumo());
});

app.get('/qr-status', (req, res) => {
    res.set('Cache-Control', 'no-store, no-cache, must-revalidate');
    res.json({ status: connectionStatus, hasQr: !!latestQr, qrAgeMs: latestQr ? Date.now() - latestQrAt : null, tentativasReconexaoSeguidas });
});

function autorizadoParaQr(req) {
    if (!NOTIFY_SECRET) return true;
    const chave = req.query.key || req.header('x-notify-secret');
    return chave === NOTIFY_SECRET;
}

app.get('/qr', async (req, res) => {
    res.set('Cache-Control', 'no-store, no-cache, must-revalidate');
    res.set('Pragma', 'no-cache');
    if (!autorizadoParaQr(req)) {
          return res.status(401).send('<h2>Nao autorizado</h2><p>Acesse com ?key=SEU_NOTIFY_SECRET</p>');
    }
    if (connectionStatus === 'conectado') {
          return res.send('<h2>Ja conectado</h2>');
    }
    if (!latestQr) {
          return res.send(`
              <html>
                  <head><meta http-equiv="refresh" content="3"></head>
                      <body style="display:flex;flex-direction:column;align-items:center;justify-content:center;height:100vh;font-family:sans-serif;">
                          <h2>Gerando QR code... esta pagina atualiza sozinha.</h2>
                              </body>
                                  </html>
                                      `);
    }
    const dataUrl = await QRCode.toDataURL(latestQr);
    res.send(`
      <html>
        <head>
          <meta http-equiv="refresh" content="7">
            <style>
              body { display:flex;flex-direction:column;align-items:center;justify-content:center;height:100vh;font-family:sans-serif;margin:0; }
                img { width:320px;height:320px; }
                  p { color:#666;font-size:14px; }
                    </style>
                      </head>
                        <body>
                          <h2>Escaneie com o WhatsApp (Aparelhos conectados)</h2>
                            <img src="${dataUrl}" />
                              <p>O QR code muda sozinho a cada poucos segundos. Esta pagina atualiza automaticamente, nao precisa recarregar manualmente.</p>
                                </body>
                                  </html>
                                    `);
});

app.get('/grupos', (req, res) => {
    res.json({ status: connectionStatus, grupos: knownGroups });
});

app.get('/self-jid', (req, res) => {
    res.json({
          status: connectionStatus,
          selfTargetJid,
          selfLidBare,
          augustoPhoneJid: AUGUSTO_PHONE_JID,
    });
});

app.post('/pair-code', async (req, res) => {
    if (NOTIFY_SECRET && req.header('x-notify-secret') !== NOTIFY_SECRET && req.query.key !== NOTIFY_SECRET) {
          return res.status(401).json({ error: 'nao autorizado' });
    }
    if (!sockRef) {
          return res.status(503).json({ error: 'socket ainda nao inicializado, tente novamente em instantes' });
    }
    if (sockRef.authState?.creds?.registered) {
          return res.status(400).json({ error: 'sessao ja esta registrada/conectada - nao precisa de codigo de pareamento' });
    }
    const telefone = (req.body?.telefone || req.query.telefone || '').replace(/\D/g, '');
    if (!telefone || telefone.length < 10) {
          return res.status(400).json({ error: 'informe "telefone" com DDI+DDD+numero, so digitos (ex: 5511999999999)' });
    }
    try {
          const code = await sockRef.requestPairingCode(telefone);
          console.log(`[Pareamento] Codigo gerado para ${telefone}: ${code}`);
          return res.json({ ok: true, telefone, code });
    } catch (e) {
          console.error('[Pareamento] Erro ao gerar codigo:', e.message);
          return res.status(500).json({ error: 'falha ao gerar codigo de pareamento: ' + e.message });
    }
});

// Fonte do anuncio: mensagem de origem do veiculo em repasse_grupo_mensagens.
// Nunca impede o aviso: qualquer erro cai no que o n8n mandou (nome do grupo).
async function buscarFonteDoVeiculo({ veiculoId, fonteN8n }) {
    let origem = null;
    const idValido = typeof veiculoId === 'string' && /^[0-9a-f-]{36}$/i.test(veiculoId);
    if (idValido) {
        const consultar = (colunas) => supabase
            .from('repasse_grupo_mensagens')
            .select(colunas)
            .eq('veiculo_id', veiculoId)
            .order('id', { ascending: true })
            .limit(50)
            .abortSignal(AbortSignal.timeout(5000));
        try {
            let { data, error } = await consultar('id, grupo_nome, remetente, remetente_nome, remetente_numero, texto, status');
            if (error && /remetente_(nome|numero)/.test(error.message || '')) {
                ({ data, error } = await consultar('id, grupo_nome, remetente, texto, status'));
            }
            if (error) console.error('[Fonte] Erro ao buscar mensagem de origem:', error.message);
            else origem = escolherMensagemOrigem(data);
        } catch (e) {
            console.error('[Fonte] Falha ao buscar mensagem de origem:', e.message);
        }
    }
    const resultado = montarFonte({ fonteN8n, origem, nomesPorRemetente, lidParaNumero });
    console.log(`[Fonte] veiculo=${idValido ? veiculoId : '-'} origem=${origem ? origem.id : '-'} grupo=${resultado.grupo ? 'sim' : 'nao'} nome=${resultado.nome ? 'sim' : 'nao'} numero=${resultado.numero ? 'sim' : 'nao'}`);
    return resultado;
}

app.post('/notify-approval', async (req, res) => {
    if (NOTIFY_SECRET && req.header('x-notify-secret') !== NOTIFY_SECRET) {
          return res.status(401).json({ error: 'nao autorizado' });
    }
    if (!selfTargetJid) {
          return res.status(500).json({ error: 'AUGUSTO_PHONE nao configurado' });
    }
    if (connectionStatus !== 'conectado' || !sockRef) {
          return res.status(503).json({ error: 'whatsapp nao conectado' });
    }
    const { codigo, marca, modelo, ano, km, cambio, combustivel, fipe, preco_repasse, fotos_count, fonte, veiculo_id } = req.body || {};
    if (!codigo) {
          return res.status(400).json({ error: 'codigo e obrigatorio' });
    }
    const dadosFonte = await buscarFonteDoVeiculo({ veiculoId: veiculo_id, fonteN8n: fonte });

           const linhas = [
                 `Novo repasse pronto pra revisar: ${codigo}`,
                 `${marca || ''} ${modelo || ''} ${ano || ''}`.trim(),
                 km != null ? `KM: ${Number(km).toLocaleString('pt-BR')}` : null,
                 cambio ? `Cambio: ${cambio}` : null,
                 combustivel ? `Combustivel: ${combustivel}` : null,
                 fipe != null ? `FIPE: R$ ${Number(fipe).toLocaleString('pt-BR')}` : 'FIPE: nao encontrada',
                 preco_repasse != null ? `Pedido no grupo: R$ ${Number(preco_repasse).toLocaleString('pt-BR')}` : null,
                 fotos_count != null ? `Fotos: ${fotos_count}` : null,
                 '',
                 ...linhasFonte(dadosFonte),
                 '',
                 `Pra aprovar, responda com: ${codigo} VALOR`,
                 `Ex: ${codigo} 139990`,
               ].filter(Boolean);

           try {
                 await enviarComConfirmacao(sockRef, selfTargetJid, { text: linhas.join('\n') }, `NotifyApproval-${codigo}`);
                 return res.json({ ok: true, enviadoPara: selfTargetJid });
           } catch (e) {
                 console.error('[Notificacao] Erro ao enviar:', e.message);
                 return res.status(500).json({ error: 'falha ao enviar mensagem' });
           }
});

app.post('/notify-generic', async (req, res) => {
    if (NOTIFY_SECRET && req.header('x-notify-secret') !== NOTIFY_SECRET) {
          return res.status(401).json({ error: 'nao autorizado' });
    }
    if (!selfTargetJid) {
          return res.status(500).json({ error: 'AUGUSTO_PHONE nao configurado' });
    }
    if (connectionStatus !== 'conectado' || !sockRef) {
          return res.status(503).json({ error: 'whatsapp nao conectado' });
    }
    const { texto } = req.body || {};
    if (!texto) {
          return res.status(400).json({ error: 'texto e obrigatorio' });
    }
    try {
          await enviarComConfirmacao(sockRef, selfTargetJid, { text: texto }, 'NotifyGenerico');
          return res.json({ ok: true, enviadoPara: selfTargetJid });
    } catch (e) {
          console.error('[Notificacao Generica] Erro ao enviar:', e.message);
          return res.status(500).json({ error: 'falha ao enviar mensagem' });
    }
});

app.listen(PORT, () => console.log(`Servidor na porta ${PORT}`));

// claude-estabilidade-whatsapp: antes, um erro inesperado QUALQUER durante a
// primeira inicializacao (nao um dos erros ja tratados com retry/backoff la
// dentro, mas algo que escapasse ate aqui) derrubava o processo inteiro com
// process.exit(1) - a causa mais provavel do "Exited with status 1" relatado
// pelo Render durante a inicializacao do WhatsApp. Isso fazia o Render
// reiniciar o container do zero (mais lento e mais disruptivo do que uma
// nova tentativa dentro do mesmo processo, ja que precisa readquirir o lock,
// rebaixar a versao do protocolo etc.) em vez de simplesmente tentar de novo
// com backoff, como qualquer outra desconexao normal ja fazia. Agora, um erro
// inesperado na inicializacao tenta de novo (com o mesmo backoff exponencial
// das reconexoes) em vez de encerrar o processo - a UNICA excecao e se o
// processo ja estiver em encerramento controlado (SIGTERM), caso em que nao
// faz sentido tentar iniciar de novo.
async function iniciarComRecuperacao() {
    try {
        await startSock();
    } catch (e) {
        console.error('[WhatsApp] Erro ao iniciar:', e.message);
        const { deveTentarNovamente } = decidirAposErroDeInicializacao({ encerrandoProcesso });
        if (!deveTentarNovamente) {
            console.log('[WhatsApp] Erro durante encerramento controlado - nao tentando iniciar de novo.');
            return;
        }
        tentativasReconexaoSeguidas += 1;
        const delay = calcularDelayReconexao();
        console.log(`[WhatsApp] Erro inesperado ao iniciar - tentando de novo em ${Math.round(delay / 1000)}s em vez de encerrar o processo.`);
        setTimeout(() => {
            if (encerrandoProcesso) return;
            iniciarComRecuperacao();
        }, delay);
    }
}

iniciarComRecuperacao();