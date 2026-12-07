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

const PORT = process.env.PORT || 10000;
const AUTH_DIR = path.join(__dirname, 'auth_info');
const AUTH_STATE_ID = 'a76-repasse';

const SUPABASE_URL = process.env.SUPABASE_URL;
const SUPABASE_KEY = process.env.SUPABASE_SERVICE_KEY;
const TARGET_GROUP_IDS = (process.env.TARGET_GROUP_IDS || '')
.split(',')
.map((s) => s.trim())
.filter(Boolean);

const AUGUSTO_PHONE = (process.env.AUGUSTO_PHONE || '').replace(/[^0-9]/g, '');
const AUGUSTO_PHONE_JID = AUGUSTO_PHONE ? `${AUGUSTO_PHONE}@s.whatsapp.net` : null;
const NOTIFY_SECRET = process.env.NOTIFY_SECRET || '';

// Adicionado 2026-12-07 (diagnostico de pareamento): permite subir o nivel de log do
// Baileys sem precisar editar codigo - so setar BAILEYS_LOG_LEVEL=debug (ou 'trace') nas
// env vars do Render e reiniciar o servico. Nao expõe credenciais (o Baileys ja redige
// esses campos no logger internamente), mas e bem mais verboso - recomendado deixar em
// 'warn' (o padrao) fora de uma sessao de diagnostico ativa.
const BAILEYS_LOG_LEVEL = process.env.BAILEYS_LOG_LEVEL || 'warn';
if (BAILEYS_LOG_LEVEL !== 'warn') {
    console.warn(`[Diagnostico] BAILEYS_LOG_LEVEL=${BAILEYS_LOG_LEVEL} - logs bem mais verbosos que o normal. Volte pra 'warn' depois de diagnosticar.`);
}

if (!NOTIFY_SECRET) {
    console.warn('[Seguranca] ⚠️ NOTIFY_SECRET nao configurado! As rotas /notify-approval, /notify-generic e /qr ficam SEM protecao nenhuma enquanto isso - qualquer pessoa com a URL consegue disparar mensagens ou escanear o QR code. Configure a env var NOTIFY_SECRET no Render assim que possivel.');
}

// Webhook do n8n (self-host) que dispara imediatamente a publicacao de carros
// aprovados no site/Instagram/Facebook, em vez de esperar o ciclo agendado de 30 min
// do workflow "A76 Repasse - Publicar Aprovados". Pode ser sobrescrito por env var;
// se a chamada falhar por qualquer motivo, o ciclo de 30 min continua existindo como
// rede de seguranca (nao removido do n8n).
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

// Banco/schema onde o site e o pipeline de repasse realmente leem/gravam os veiculos
// (projeto "Premium Automarcas", schema a76) - diferente do projeto/schema padrao acima,
// que e so onde ficam as mensagens cruas dos grupos do WhatsApp (repasse_grupo_mensagens).
// Antes essa funcao de aprovacao consultava o schema padrao (public) deste MESMO projeto,
// que tem uma tabela veiculos antiga/parada (parou no A76-0130) - por isso toda aprovacao
// de carro novo (A76-0131 em diante) dava "nao encontrei nenhum carro com esse codigo".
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

const CONNECT_GRACE_MS = 3 * 60 * 1000;
const DECRYPT_FAIL_WINDOW_MS = 2 * 60 * 1000;
const DECRYPT_FAIL_THRESHOLD = 15;
let decryptFailTimestamps = [];
let autoRecuperacaoEmAndamento = false;
let lastConnectAt = 0;

// ---------- Reconexao progressiva (backoff) ----------
// Antes: reconectava sempre com um delay fixo de 3s, o que gerava um loop martelando o
// WhatsApp varias vezes por minuto quando a conexao era recusada repetidamente (por
// exemplo pelo bug do fetchLatestBaileysVersion() descrito abaixo). Agora o delay cresce
// a cada tentativa consecutiva sem sucesso (1.5s, 3s, 6s, 12s... ate um teto de 5min),
// com uma variacao aleatoria pra nao bater sempre no mesmo instante. Zera assim que a
// conexao abre de verdade (connection === 'open').
const RECONNECT_BASE_MS = 1500;
const RECONNECT_MAX_MS = 5 * 60 * 1000;
let tentativasReconexaoSeguidas = 0;

// Adicionado 2026-12-07 (auditoria externa): garante que exista no maximo UM socket ativo
// e UM temporizador de reconexao pendente por vez. Sem isso, em tese, uma corrida entre o
// startSock() inicial e uma reconexao agendada (ou duas reconexoes agendadas em sequencia
// rapida) poderia abrir dois sockets concorrentes disputando a mesma sessao.
let socketIniciando = false;
let reconnectTimer = null;

function agendarReconexao(delayMs) {
    if (reconnectTimer) {
          clearTimeout(reconnectTimer);
          reconnectTimer = null;
    }
    reconnectTimer = setTimeout(() => {
          reconnectTimer = null;
          startSock().catch((e) => console.error('[WhatsApp] Erro ao reconectar:', e));
    }, delayMs);
}

function calcularDelayReconexao() {
    const expo = RECONNECT_BASE_MS * Math.pow(2, tentativasReconexaoSeguidas);
    const comTeto = Math.min(expo, RECONNECT_MAX_MS);
    const jitter = comTeto * (0.8 + Math.random() * 0.4); // +-20%
    return Math.round(jitter);
}

const PADROES_SESSAO_CORROMPIDA = [
    'Failed to decrypt message',
    'MessageCounterError',
    'No matching sessions found',
    'No session found to decrypt message',
    'SessionError',
  ];

function pareceErroDeSessaoCorrompida(texto) {
    return PADROES_SESSAO_CORROMPIDA.some((p) => texto.includes(p));
}

function registrarFalhaDecrypt() {
    if (!lastConnectAt || Date.now() - lastConnectAt < CONNECT_GRACE_MS) {
          return;
    }
    const agora = Date.now();
    decryptFailTimestamps.push(agora);
    decryptFailTimestamps = decryptFailTimestamps.filter((t) => agora - t < DECRYPT_FAIL_WINDOW_MS);
    if (decryptFailTimestamps.length >= DECRYPT_FAIL_THRESHOLD && !autoRecuperacaoEmAndamento) {
          autoRecuperacaoEmAndamento = true;
          originalConsoleError(`[AutoRecovery] ${decryptFailTimestamps.length} falhas de descriptografia em menos de ${DECRYPT_FAIL_WINDOW_MS / 1000}s (fora da carencia pos-conexao) - sessao provavelmente corrompida. Limpando e reiniciando.`);
          recuperarSessaoCorrompida().catch((e) => originalConsoleError('[AutoRecovery] Erro ao recuperar:', e.message));
    }
}

// IMPORTANTE - ATUALIZADO 2026-12-07 apos incidente real confirmado: esta funcao disparou
// as 09:01:50 (BRT) hoje com "15 falhas de decrypt detectadas" bem no meio de uma sessao
// que JA ESTAVA conectada e funcionando havia ~20 minutos, capturando mensagens reais dos
// grupos de repasse normalmente. O gatilho (muitas falhas de decrypt em pouco tempo) se
// mostrou um FALSO POSITIVO disparado por trafego legitimo e pesado (muitos grupos grandes
// mandando fotos ao mesmo tempo logo apos o pareamento) - nao uma sessao corrompida de
// verdade. A funcao entao apagou a linha de `whatsapp_auth_state` no Supabase E a pasta
// local, e forcou `process.exit(1)` - o Render reiniciou o processo (confirmado no evento
// server_failed as 09:01:52 BRT) e, sem credenciais salvas, o bot teve que pedir QR code
// de novo, MESMO com o celular ainda mostrando o aparelho como vinculado (prova de que a
// sessao em si nunca esteve realmente corrompida).
//
// Por isso: esta funcao agora SO REGISTRA o evento pra visibilidade (fica no bot_eventos
// pro Augusto ver que houve um pico de falhas de decrypt), e NAO apaga mais nada nem forca
// reinicio. Se um dia uma sessao realmente corrompida de verdade precisar ser limpa, isso
// deve ser uma decisao manual (ver bot_eventos e decidir), nao mais automatica.
async function recuperarSessaoCorrompida() {
    const quantidade = decryptFailTimestamps.length;
    originalConsoleError(`[AutoRecovery] ${quantidade} falhas de decrypt detectadas em menos de ${DECRYPT_FAIL_WINDOW_MS / 1000}s. NAO vou apagar credenciais nem reiniciar o processo automaticamente (mudanca de 2026-12-07, apos confirmar que esse gatilho pode ser falso positivo de trafego pesado legitimo). Registrando apenas para visibilidade - se a sessao realmente ficar com problema de verdade (mensagens nao decodificando por muito tempo), decida manualmente se vale limpar a sessao salva.`);
    try {
          await supabase.from('bot_eventos').insert({
                  tipo: 'pico_falhas_decrypt_sem_acao_automatica',
                  detalhe: `${quantidade} falhas de decrypt detectadas em ${DECRYPT_FAIL_WINDOW_MS / 1000}s - nenhuma acao automatica tomada (credenciais preservadas).`,
          });
    } catch (e) {
          originalConsoleError('[AutoRecovery] Erro ao registrar evento:', e.message);
    }
    // Reseta a janela de contagem pra nao ficar re-disparando o mesmo aviso a cada nova
    // falha enquanto o pico ainda estiver em andamento.
    decryptFailTimestamps = [];
    autoRecuperacaoEmAndamento = false;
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

async function avisarSeHouveAutoRecuperacao(sock) {
    try {
          const { data, error } = await supabase
          .from('bot_eventos')
          .select('id, detalhe, criado_em')
          .eq('tipo', 'auto_recovery_sessao_corrompida')
          .eq('notificado', false)
          .order('criado_em', { ascending: false })
          .limit(1)
          .maybeSingle();
          if (error || !data) return;
          if (!selfTargetJid) return;
          await sock.sendMessage(selfTargetJid, {
                  text: `⚠️ O robo detectou uma falha de sessao do WhatsApp e se recuperou sozinho (sem precisar escanear QR de novo). Se alguma aprovacao de preco enviada por volta de ${new Date(data.criado_em).toLocaleString('pt-BR')} nao foi processada, manda de novo.`,
          });
          await supabase.from('bot_eventos').update({ notificado: true }).eq('id', data.id);
    } catch (e) {
          originalConsoleError('[AutoRecovery] Erro ao avisar sobre recuperacao anterior:', e.message);
    }
}

// Atualizado 2026-12-07 (auditoria externa, item 1 - revisado apos segunda rodada de revisao):
// diferencia explicitamente dois cenarios bem diferentes:
//   (a) FALHA DE COMUNICACAO com o Supabase (erro de rede/timeout/servico fora) - nesse caso
//       NAO devemos seguir em frente como se nao houvesse sessao, porque pode MUITO BEM existir
//       uma sessao valida que so nao conseguimos ler agora. Retorna { ok: false } depois de
//       varias tentativas com espera crescente; quem chama (startSock) deve esperar e tentar de
//       novo, em vez de criar uma sessao nova/pedir QR.
//   (b) AUSENCIA REAL de credenciais (a consulta funcionou, mas nao ha linha salva ainda - ex:
//       primeira vez rodando) - isso SIM e seguro seguir em frente pedindo QR normalmente.
// Retorna { ok: true, restaurou: boolean }. Lanca pra quem chamou decidir o que fazer com
// { ok: false }.
async function downloadAuthStateFromSupabase(tentativa = 1, maxTentativas = 5) {
    const { data, error } = await supabase
    .from('whatsapp_auth_state')
    .select('files')
    .eq('id', AUTH_STATE_ID)
    .maybeSingle();

if (error) {
    if (tentativa < maxTentativas) {
          const espera = Math.min(3000 * tentativa, 15000);
          console.error(`[Auth] Erro de comunicacao ao buscar estado salvo (tentativa ${tentativa}/${maxTentativas}), tentando de novo em ${espera / 1000}s:`, error.message);
          await new Promise((r) => setTimeout(r, espera));
          return downloadAuthStateFromSupabase(tentativa + 1, maxTentativas);
    }
    console.error(`[Auth] 🚨 CRITICO: falha de comunicacao com o Supabase apos ${tentativa} tentativas (${error.message}). NAO vou tratar isso como "sem sessao" - sinalizando falha de comunicacao pra quem chamou decidir (normalmente: esperar mais e tentar de novo, sem pedir QR).`);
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

// Adicionado 2026-12-07 (auditoria externa): o Baileys dispara 'creds.update' varias vezes
// seguidas durante o pareamento (cada etapa do handshake salva um pedaco novo das
// credenciais). Antes, cada disparo chamava uploadAuthStateToSupabase() direto, e como essa
// funcao le TODOS os arquivos da pasta e grava num upsert so, duas chamadas concorrentes
// podiam se sobrepor e uma delas gravar um estado parcial/desatualizado por cima da outra.
// Essa fila garante que os uploads rodem um de cada vez, na ordem em que foram pedidos.
let filaUploadAuthState = Promise.resolve();
function uploadAuthStateToSupabaseSerializado() {
    filaUploadAuthState = filaUploadAuthState
    .catch(() => {})
    .then(() => uploadAuthStateToSupabase());
    return filaUploadAuthState;
}

// Atualizado 2026-12-07 (auditoria externa, item 3): versao que encadeia saveCreds() (grava
// os arquivos locais) e o upload pro Supabase na MESMA fila, na ordem certa, pra garantir
// que nunca upload um estado local que ainda esta sendo escrito por uma chamada anterior.
function salvarCredenciaisSerializado(saveCredsFn) {
    filaUploadAuthState = filaUploadAuthState
    .catch(() => {})
    .then(() => saveCredsFn())
    .then(() => uploadAuthStateToSupabase());
    return filaUploadAuthState;
}

// Atualizado 2026-12-07 (auditoria externa, item 2 - revisado): tenta ate 2 vezes antes de
// desistir de um upload que falhou (falha de rede pontual nao deveria custar a atualizacao
// mais recente da sessao). MUDANCA: antes, ao esgotar as tentativas, a funcao so logava um
// erro critico e retornava normalmente - ninguem que chamou essa funcao tinha como saber
// que a persistencia realmente falhou. Agora ela LANCA (throw) nesse caso, pra quem chamou
// (a fila serializada, o handler de creds.update, o handler de connection=open) conseguir
// detectar a falha de verdade e reagir (web registra em ultimaPersistenciaFalhouEm e loga
// bem visivel) em vez de achar silenciosamente que esta tudo bem.
let ultimaPersistenciaFalhouEm = null;
async function uploadAuthStateToSupabase(tentativa = 1) {
    try {
          if (!fs.existsSync(AUTH_DIR)) return;
          const filenames = fs.readdirSync(AUTH_DIR);
          const files = {};
          for (const filename of filenames) {
                  const full = path.join(AUTH_DIR, filename);
                  if (fs.statSync(full).isFile()) {
                            files[filename] = fs.readFileSync(full).toString('base64');
                  }
          }
          const { error } = await supabase
          .from('whatsapp_auth_state')
          .upsert({ id: AUTH_STATE_ID, files, atualizado_em: new Date().toISOString() });
          if (error) {
                  if (tentativa < 3) {
                            console.error(`[Auth] Erro ao salvar estado (tentativa ${tentativa}), tentando novamente em 2s:`, error.message);
                            await new Promise((r) => setTimeout(r, 2000));
                            return uploadAuthStateToSupabase(tentativa + 1);
                  }
                  console.error(`[Auth] 🚨 Falha ao salvar estado apos ${tentativa} tentativas:`, error.message);
                  ultimaPersistenciaFalhouEm = new Date().toISOString();
                  throw new Error(`Falha ao persistir auth state no Supabase apos ${tentativa} tentativas: ${error.message}`);
          }
          ultimaPersistenciaFalhouEm = null;
    } catch (e) {
          if (e && e.message && e.message.startsWith('Falha ao persistir auth state')) {
                  // ja tratado e logado acima - so repropaga.
                  throw e;
          }
          if (tentativa < 3) {
                  console.error(`[Auth] Erro inesperado ao salvar estado (tentativa ${tentativa}), tentando novamente em 2s:`, e.message);
                  await new Promise((r) => setTimeout(r, 2000));
                  return uploadAuthStateToSupabase(tentativa + 1);
          }
          console.error(`[Auth] 🚨 Erro inesperado ao salvar estado apos ${tentativa} tentativas:`, e.message);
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

function ehJidDoAugusto(jid) {
    if (!jid) return false;
    const bare = jid.split(':')[0];
    if (AUGUSTO_PHONE_JID && bare === AUGUSTO_PHONE_JID.split('@')[0] + '@s.whatsapp.net') return true;
    if (selfLidBare && bare === `${selfLidBare}@lid`) return true;
    return false;
}

function dispararPublicacaoInstantanea(codigo) {
    if (!N8N_PUBLICAR_WEBHOOK_URL) return;
    fetch(N8N_PUBLICAR_WEBHOOK_URL, { method: 'POST' })
    .then(() => console.log(`[Publicacao] Webhook instantaneo disparado para ${codigo}.`))
    .catch((e) => console.error(`[Publicacao] Falha ao disparar webhook instantaneo para ${codigo} (vai cair no ciclo de 30 min mesmo assim):`, e.message));
}

// ---------- Versao de protocolo usada para conectar ----------
// Historico do bug (resolvido em 2026-12-06): fetchLatestBaileysVersion() busca um
// arquivo JSON estatico no repositorio do Baileys no GitHub (nao pergunta ao WhatsApp).
// Esse arquivo so e atualizado por um job semanal do proprio Baileys. Entre ~30/11 e
// 01/12/2026 o WhatsApp passou a rejeitar a versao que estava nesse arquivo (ainda
// rejeitada mesmo agora, dias depois - https://github.com/WhiskeySockets/Baileys/issues/2943),
// e toda tentativa de conexao recebia "statusCode: 405" sem nem chegar a gerar QR code -
// exatamente o sintoma que tivemos aqui. A correcao recomendada pelos mantenedores e usar
// fetchLatestWaWebVersion(), que le a versao direto do service worker publico do proprio
// web.whatsapp.com (sw.js) - a mesma versao que o WhatsApp Web oficial usa, sempre em dia.
// Mantemos fetchLatestBaileysVersion() como fallback só se a busca acima falhar (rede fora,
// por exemplo), para o processo nao travar sem tentar nada.
//
// Nota 2026-12-07 (auditoria externa confirmou funcionando): NAO alterar essa funcao nem
// trocar de versao do Baileys sem necessidade comprovada - o 405 ja nao aparece mais nos
// logs desde que essa correcao foi implantada.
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

async function startSock() {
    // Adicionado 2026-12-07 (auditoria externa): impede que duas chamadas de startSock()
    // rodem ao mesmo tempo (ex: uma reconexao agendada disparando antes da anterior
    // terminar de subir). Enquanto um socket esta sendo criado, qualquer nova chamada e
    // ignorada - quem precisar de outra tentativa cai no fluxo normal de reconexao via
    // connection.update/close.
    if (socketIniciando) {
          console.log('[WhatsApp] startSock() ja em andamento - ignorando chamada duplicada.');
          return sockRef;
    }
    socketIniciando = true;
    try {
    // Atualizado 2026-12-07 (auditoria externa, segunda rodada, item 1): antes o retorno
    // dessa funcao era ignorado - mesmo numa falha de COMUNICACAO com o Supabase (rede
    // fora, timeout), o codigo seguia em frente e chamava useMultiFileAuthState/makeWASocket
    // normalmente, o que na pratica cria uma sessao vazia/nao-autenticada e acaba pedindo
    // QR code novo, MESMO QUE a sessao real estivesse perfeitamente valida e so nao desse
    // pra confirmar isso no momento. Agora: se vier { ok: false } (falha de comunicacao,
    // nao ausencia real de credenciais), esperamos um pouco e tentamos buscar de novo,
    // em vez de prosseguir - sem limite de tentativas aqui, porque desistir e seguir sem
    // a sessao e pior do que esperar mais um pouco (o endpoint /qr-status continua
    // reportando 'verificando_sessao' nesse meio tempo, entao da pra ver que nao travou).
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

const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
    const version = await resolverVersaoProtocolo();

// Adicionado 2026-12-07 (diagnostico de pareamento): antes usavamos um identificador de
// navegador totalmente customizado (['A76 Repasse Agent', 'Chrome', '1.0']). O WhatsApp as
// vezes rejeita silenciosamente (ou expira sem aviso claro) a vinculacao de um "navegador"
// que ele nao reconhece como um dos perfis padrao - trocando para Browsers.ubuntu('Chrome'),
// um perfil padrao e testado da propria biblioteca Baileys, eliminamos essa variavel como
// possivel causa do "QR refs attempts ended" (408) que estamos vendo.
const sock = makeWASocket({
    version,
    auth: state,
    logger: pino({ level: BAILEYS_LOG_LEVEL }),
    printQRInTerminal: false,
    browser: Browsers.ubuntu('Chrome'),
});

sockRef = sock;

// Atualizado 2026-12-07 (auditoria externa, item 3): saveCreds() e uploadAuthStateToSupabase()
// agora entram juntos na mesma fila serializada - antes so o upload era serializado, mas o
// saveCreds() (que escreve os arquivos locais que o upload depois le) podia rodar fora de
// ordem entre dois 'creds.update' disparados em sequencia rapida durante o pareamento.
sock.ev.on('creds.update', async () => {
    try {
          await salvarCredenciaisSerializado(saveCreds);
    } catch (e) {
          // Nao deixa isso virar unhandledRejection (que derrubaria o processo). A falha
          // ja foi logada dentro de uploadAuthStateToSupabase com nivel critico; aqui so
          // garantimos que o processo continua rodando - a sessao local ainda esta valida
          // em disco, so a copia no Supabase que ficou desatualizada temporariamente.
          console.error('[Auth] 🚨 Falha ao persistir credenciais apos creds.update (processo continua rodando, mas o backup no Supabase ficou desatualizado):', e.message);
    }
});

sock.ev.on('connection.update', async (update) => {
    const { connection, lastDisconnect, qr } = update;

             if (qr) {
                   latestQr = qr;
                   latestQrAt = Date.now();
                   connectionStatus = 'aguardando_qr';
                   console.log('[WhatsApp] Novo QR code gerado. Acesse /qr para escanear.');
             }

             if (connection === 'open') {
                   latestQr = null;
                   connectionStatus = 'conectado';
                   lastConnectAt = Date.now();
                   decryptFailTimestamps = [];
                   autoRecuperacaoEmAndamento = false;
                   tentativasReconexaoSeguidas = 0;
                   console.log('[WhatsApp] Conectado!');
                   atualizarSelfJidDasCreds(sock);
                   // Atualizado 2026-12-07 (auditoria externa, item 4): forca um upload do estado
                   // de autenticacao pro Supabase assim que a conexao abre de verdade, em vez de
                   // confiar so no proximo 'creds.update' eventual - garante que uma sessao recem
                   // conectada fique persistida o quanto antes, mesmo que nenhum evento de credencial
                   // dispare logo em seguida.
                   // Atualizado 2026-12-07 (auditoria externa, segunda rodada, item 3): antes isso
                   // so disparava o upload em segundo plano (fire-and-forget) sem confirmar se deu
                   // certo. Agora aguardamos o resultado de verdade e logamos uma confirmacao
                   // explicita de sucesso ou falha - continuamos a inicializacao (refreshGroupList
                   // etc.) de qualquer jeito, ja que a sessao local em disco ja esta valida mesmo
                   // que o backup no Supabase tenha falhado momentaneamente.
                   try {
                         await uploadAuthStateToSupabaseSerializado();
                         console.log('[Auth] ✅ Sessao persistida com sucesso no Supabase apos conectar.');
                   } catch (e) {
                         console.error('[Auth] 🚨 Falha ao confirmar persistencia da sessao no Supabase apos conectar (sessao local em disco continua valida):', e.message);
                   }
                   await refreshGroupList(sock);
                   await avisarSeHouveAutoRecuperacao(sock);
             }

             if (connection === 'close') {
                   connectionStatus = 'desconectado';
                   // Adicionado 2026-12-07 (auditoria externa): limpa o QR anterior assim que a
                   // conexao cai. Antes, se a reconexao demorasse (o backoff progressivo pode
                   // chegar a varios minutos), a pagina /qr continuava mostrando um QR code ja
                   // expirado/invalido ate o proximo evento 'qr' chegar - explicando casos onde o
                   // WhatsApp recusava um QR que parecia valido na tela mas ja tinha morrido.
                   latestQr = null;
                   const statusCode = lastDisconnect?.error?.output?.statusCode;
                   const motivoDetalhado = lastDisconnect?.error?.message || lastDisconnect?.error?.output?.payload?.message || '(sem detalhe)';
                   const shouldReconnect = statusCode !== DisconnectReason.loggedOut;
                   console.log('[WhatsApp] Conexao fechada. Reconectar?', shouldReconnect, 'statusCode:', statusCode, '| motivo:', motivoDetalhado);
                   if (shouldReconnect) {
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
    if (type !== 'notify') return;
    for (const msg of messages) {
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
          console.log(`[Grupos] ${knownGroups.length} grupo(s) encontrado(s):`);
          knownGroups.forEach((g) => console.log(`  - ${g.nome}  (${g.id})`));
    } catch (e) {
          console.error('[Grupos] Erro ao listar:', e.message);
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
          await sock.sendMessage(selfTargetJid, { text: `Nao encontrei nenhum carro com o codigo ${parsed.codigo}.` });
          return true;
    }
    if (veiculo.status !== 'preparacao') {
          await sock.sendMessage(selfTargetJid, { text: `${parsed.codigo} ja esta com status "${veiculo.status}", nao precisa aprovar de novo.` });
          return true;
    }

const { error: updateErr } = await supabaseSite
  .from('veiculos')
  .update({ preco: parsed.valor, status: 'aguardando_publicacao' })
  .eq('id', veiculo.id);

  if (updateErr) {
        console.error('[Aprovacao] Erro ao atualizar veiculo:', updateErr.message);
        await sock.sendMessage(selfTargetJid, { text: `Deu erro ao aprovar ${parsed.codigo}. Tenta de novo em alguns minutos.` });
        return true;
  }

  dispararPublicacaoInstantanea(parsed.codigo);

  await sock.sendMessage(selfTargetJid, {
        text: `✅ ${parsed.codigo} (${veiculo.marca} ${veiculo.modelo}) aprovado com valor R$ ${parsed.valor.toLocaleString('pt-BR')}. Vou publicar no site e no Instagram/Facebook em instantes.`,
  });
    return true;
}

async function handleIncomingMessage(sock, msg) {
    const remoteJid = msg.key.remoteJid || '';
    const isSelfChat = ehJidDoAugusto(remoteJid);

  if (msg.key.fromMe && !isSelfChat) return;

  if (isSelfChat) {
        const texto = extractText(msg);
        await handleAprovacaoPreco(sock, texto);
        return;
  }

  if (!remoteJid.endsWith('@g.us')) return;

// Adicionado 2026-12-07 (auditoria externa): antes, uma lista TARGET_GROUP_IDS vazia
// significava "nenhum filtro" e o bot processava e gravava mensagens de QUALQUER grupo em
// que estivesse. Agora, lista vazia = nenhum grupo autorizado (falha fechada) - evita
// coletar mensagens de grupos nao intencionais caso a env var seja apagada por engano.
if (TARGET_GROUP_IDS.length === 0) {
    console.warn('[Grupos] TARGET_GROUP_IDS vazio - ignorando mensagem de grupo (nenhum grupo autorizado). Configure a env var pra voltar a ler os grupos de repasse.');
    return;
}
if (!TARGET_GROUP_IDS.includes(remoteJid)) return;

const grupoInfo = knownGroups.find((g) => g.id === remoteJid);
    const grupoNome = grupoInfo?.nome || remoteJid;
    const texto = extractText(msg);
    const hasImage = !!msg.message?.imageMessage;
    const messageId = msg.key.id;
    const remetente = msg.key.participant || msg.participant || 'desconhecido';

let fotoUrl = null;
    if (hasImage) {
          try {
                  const buffer = await downloadMediaMessage(msg, 'buffer', {});
                  const filename = `${remoteJid.replace('@g.us', '')}_${messageId}.jpg`;
                  const { error: upErr } = await supabase.storage
                  .from('repasse-raw')
                  .upload(filename, buffer, { contentType: 'image/jpeg', upsert: true });
                  if (!upErr) {
                            const { data } = supabase.storage.from('repasse-raw').getPublicUrl(filename);
                            fotoUrl = data.publicUrl;
                  } else {
                            console.error('[Foto] Erro no upload:', upErr.message);
                  }
          } catch (e) {
                  console.error('[Foto] Erro ao baixar midia:', e.message);
          }
    }

console.log(`[Grupo: ${grupoNome}] ${remetente}: ${texto || '(sem texto)'}${hasImage ? ' [+ foto]' : ''}`);

const { error } = await supabase.from('repasse_grupo_mensagens').upsert(
  {
        grupo_id: remoteJid,
        grupo_nome: grupoNome,
        remetente,
        mensagem_id: messageId,
        texto,
        tem_foto: hasImage,
        foto_url: fotoUrl,
  },
  { onConflict: 'mensagem_id' }
    );
    if (error) console.error('[DB] Erro ao salvar mensagem:', error.message);
}

app.get('/', (req, res) => {
    res.send(`Status: ${connectionStatus}`);
});

app.get('/qr-status', (req, res) => {
    res.set('Cache-Control', 'no-store, no-cache, must-revalidate');
    res.json({ status: connectionStatus, hasQr: !!latestQr, qrAgeMs: latestQr ? Date.now() - latestQrAt : null, tentativasReconexaoSeguidas });
});

// Adicionado 2026-12-07 (auditoria externa): protege a rota /qr. Enquanto o QR code estiver
// valido, quem acessa essa URL consegue vincular um novo aparelho na conta do WhatsApp -
// entao, se NOTIFY_SECRET estiver configurado, agora exige ?key=SECRET (ou o mesmo header
// x-notify-secret usado nas rotas de notificacao) pra ver a pagina. Se NOTIFY_SECRET nao
// estiver configurado, a rota continua acessivel sem senha (pra nao travar quem ainda nao
// configurou essa env var) mas um aviso ja fica nos logs desde o boot.
function autorizadoParaQr(req) {
    if (!NOTIFY_SECRET) return true;
    const chave = req.query.key || req.header('x-notify-secret');
    return chave === NOTIFY_SECRET;
}

app.get('/qr', async (req, res) => {
    // Adicionado 2026-12-07 (diagnostico de pareamento, item 2 do pedido): garante que esta
    // pagina nunca seja servida de algum cache intermediario (proxy/CDN/navegador) - sem
    // isso, era possivel em teoria ver um QR code velho mesmo depois dele ja ter expirado e
    // sido substituido por um novo (latestQr ja e limpo no close/open, isso aqui e so pra
    // garantir que a resposta HTTP em si tambem nunca fique em cache).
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

// Adicionado 2026-12-07 (diagnostico de pareamento, item 3 do pedido): caminho alternativo
// ao QR code. Em vez de escanear um codigo, o WhatsApp oferece "Vincular com numero de
// telefone", onde voce digita um codigo de 8 caracteres gerado aqui. Isso evita qualquer
// problema especifico do fluxo de QR (camera, expiracao rapida, etc) - se o 408 for algo
// relacionado so ao QR, pareamento por codigo pode funcionar mesmo assim.
// So funciona enquanto a sessao ainda nao estiver registrada (antes do primeiro escaneamento
// bem-sucedido) e exige a mesma NOTIFY_SECRET das outras rotas sensiveis.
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
          return res.status(400).json({ error: 'informe "telefone" com DDI+DDD+numero, só dígitos (ex: 5511999999999)' });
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
    const { codigo, marca, modelo, ano, km, cambio, combustivel, fipe, preco_repasse, fotos_count } = req.body || {};
    if (!codigo) {
          return res.status(400).json({ error: 'codigo e obrigatorio' });
    }

           const linhas = [
                 `🚗 Novo repasse pronto pra revisar: ${codigo}`,
                 `${marca || ''} ${modelo || ''} ${ano || ''}`.trim(),
                 km != null ? `KM: ${Number(km).toLocaleString('pt-BR')}` : null,
                 cambio ? `Cambio: ${cambio}` : null,
                 combustivel ? `Combustivel: ${combustivel}` : null,
                 fipe != null ? `FIPE: R$ ${Number(fipe).toLocaleString('pt-BR')}` : 'FIPE: nao encontrada',
                 preco_repasse != null ? `Pedido no grupo: R$ ${Number(preco_repasse).toLocaleString('pt-BR')}` : null,
                 fotos_count != null ? `Fotos: ${fotos_count}` : null,
                 '',
                 `Pra aprovar, responda com: ${codigo} VALOR`,
                 `Ex: ${codigo} 139990`,
               ].filter(Boolean);

           try {
                 await sockRef.sendMessage(selfTargetJid, { text: linhas.join('\n') });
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
          await sockRef.sendMessage(selfTargetJid, { text: texto });
          return res.json({ ok: true, enviadoPara: selfTargetJid });
    } catch (e) {
          console.error('[Notificacao Generica] Erro ao enviar:', e.message);
          return res.status(500).json({ error: 'falha ao enviar mensagem' });
    }
});

app.listen(PORT, () => console.log(`Servidor na porta ${PORT}`));

startSock().catch((e) => {
    console.error('[WhatsApp] Erro fatal ao iniciar:', e);
    process.exit(1);
});
