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

// IMPORTANTE: esta funcao so e chamada pelo gatilho acima (muitas falhas de decrypt
// seguidas, tipicas de sessao corrompida). Um 405/loop de versao de protocolo (ver
// fetchLatestWaWebVersion abaixo) ou qualquer outro motivo de desconexao NAO passa por
// aqui e NAO apaga credenciais - so a reconexao progressiva entra em acao nesses casos.
async function recuperarSessaoCorrompida() {
    try {
          await supabase.from('bot_eventos').insert({
                  tipo: 'auto_recovery_sessao_corrompida',
                  detalhe: `${decryptFailTimestamps.length} falhas de decrypt detectadas - sessao limpa e processo reiniciado automaticamente.`,
          });
    } catch (e) {
          originalConsoleError('[AutoRecovery] Erro ao registrar evento:', e.message);
    }
    try {
          await supabase.from('whatsapp_auth_state').delete().eq('id', AUTH_STATE_ID);
    } catch (e) {
          originalConsoleError('[AutoRecovery] Erro ao limpar estado salvo no Supabase:', e.message);
    }
    try {
          if (fs.existsSync(AUTH_DIR)) fs.rmSync(AUTH_DIR, { recursive: true, force: true });
    } catch (e) {
          originalConsoleError('[AutoRecovery] Erro ao limpar pasta local:', e.message);
    }
    originalConsoleError('[AutoRecovery] Sessao limpa. Reiniciando processo para reconectar do zero.');
    setTimeout(() => process.exit(1), 1000);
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

async function downloadAuthStateFromSupabase() {
    const { data, error } = await supabase
    .from('whatsapp_auth_state')
    .select('files')
    .eq('id', AUTH_STATE_ID)
    .maybeSingle();

if (error) {
    console.error('[Auth] Erro ao buscar estado salvo:', error.message);
    return;
}
    if (!data || !data.files) return;

fs.mkdirSync(AUTH_DIR, { recursive: true });
    const files = data.files;
    for (const [filename, base64Content] of Object.entries(files)) {
          fs.writeFileSync(path.join(AUTH_DIR, filename), Buffer.from(base64Content, 'base64'));
    }
    console.log(`[Auth] Restaurada sessao salva (${Object.keys(files).length} arquivos).`);
}

async function uploadAuthStateToSupabase() {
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
          if (error) console.error('[Auth] Erro ao salvar estado:', error.message);
    } catch (e) {
          console.error('[Auth] Erro inesperado ao salvar estado:', e.message);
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
    await downloadAuthStateFromSupabase();

const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
    const version = await resolverVersaoProtocolo();

const sock = makeWASocket({
    version,
    auth: state,
    logger: pino({ level: 'warn' }),
    printQRInTerminal: false,
    browser: ['A76 Repasse Agent', 'Chrome', '1.0'],
});

sockRef = sock;

sock.ev.on('creds.update', async () => {
    await saveCreds();
    await uploadAuthStateToSupabase();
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
                   await refreshGroupList(sock);
                   await avisarSeHouveAutoRecuperacao(sock);
             }

             if (connection === 'close') {
                   connectionStatus = 'desconectado';
                   const statusCode = lastDisconnect?.error?.output?.statusCode;
                   const motivoDetalhado = lastDisconnect?.error?.message || lastDisconnect?.error?.output?.payload?.message || '(sem detalhe)';
                   const shouldReconnect = statusCode !== DisconnectReason.loggedOut;
                   console.log('[WhatsApp] Conexao fechada. Reconectar?', shouldReconnect, 'statusCode:', statusCode, '| motivo:', motivoDetalhado);
                   if (shouldReconnect) {
                           tentativasReconexaoSeguidas += 1;
                           const delay = calcularDelayReconexao();
                           console.log(`[WhatsApp] Tentativa de reconexao #${tentativasReconexaoSeguidas} em ${Math.round(delay / 1000)}s.`);
                           setTimeout(() => startSock().catch((e) => console.error('[WhatsApp] Erro ao reconectar:', e)), delay);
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

if (TARGET_GROUP_IDS.length > 0 && !TARGET_GROUP_IDS.includes(remoteJid)) return;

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
    res.json({ status: connectionStatus, hasQr: !!latestQr, qrAgeMs: latestQr ? Date.now() - latestQrAt : null, tentativasReconexaoSeguidas });
});

app.get('/qr', async (req, res) => {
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
