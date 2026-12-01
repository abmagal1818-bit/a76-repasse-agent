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

// Numero do Augusto para notificacoes de aprovacao de preco.
// Formato esperado da env var: apenas digitos com DDI+DDD, ex: 5551993716729
const AUGUSTO_PHONE = (process.env.AUGUSTO_PHONE || '').replace(/[^0-9]/g, '');
const AUGUSTO_PHONE_JID = AUGUSTO_PHONE ? `${AUGUSTO_PHONE}@s.whatsapp.net` : null;
const NOTIFY_SECRET = process.env.NOTIFY_SECRET || '';

// O WhatsApp migrou contas para um identificador "LID" (linked id) separado do
// numero de telefone. Em contas ja migradas (como a nossa - confirmado no
// creds.json salvo: tem tanto "id" quanto "lid"), mandar mensagem pra si mesmo
// (self-chat) usando o JID antigo baseado em telefone nao aparece em lugar
// nenhum - precisa usar o JID @lid.
// selfTargetJid comeca com o JID de telefone (fallback) e, assim que o socket
// conectar, e atualizado para o @lid real da conta, se existir.
let selfTargetJid = AUGUSTO_PHONE_JID;
let selfLidBare = null; // numero puro do lid, ex: "214688268865651", sem sufixo de device

if (!AUGUSTO_PHONE_JID) {
  console.warn('[Aprovacao] AUGUSTO_PHONE nao configurado - notificacoes de preco ficarao desativadas.');
}

if (!SUPABASE_URL || !SUPABASE_KEY) {
  console.error('Faltam SUPABASE_URL / SUPABASE_SERVICE_KEY nas env vars.');
  process.exit(1);
}

const supabase = createClient(SUPABASE_URL, SUPABASE_KEY);
const app = express();
app.use(express.json());

let latestQr = null;
let latestQrAt = 0;
let connectionStatus = 'iniciando';
let knownGroups = [];
let sockRef = null;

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

// Atualiza selfTargetJid/selfLidBare a partir das creds reais do socket conectado.
// Chamado sempre que a conexao abre, porque e o unico jeito confiavel de saber
// se essa conta tem um @lid (contas migradas tem; algumas ainda nao tem).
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

// Compara um remoteJid recebido contra qualquer forma conhecida do "self"
// (telefone ou lid, com ou sem sufixo de device), pra identificar respostas
// do Augusto no chat de self-notes independente de qual JID o WhatsApp reportar.
function ehJidDoAugusto(jid) {
  if (!jid) return false;
  const bare = jid.split(':')[0];
  if (AUGUSTO_PHONE_JID && bare === AUGUSTO_PHONE_JID.split('@')[0] + '@s.whatsapp.net') return true;
  if (selfLidBare && bare === `${selfLidBare}@lid`) return true;
  return false;
}

async function startSock() {
  await downloadAuthStateFromSupabase();

const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
  const { version } = await fetchLatestBaileysVersion();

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
             console.log('[WhatsApp] Conectado!');
             atualizarSelfJidDasCreds(sock);
             await refreshGroupList(sock);
           }

           if (connection === 'close') {
             connectionStatus = 'desconectado';
             const statusCode = lastDisconnect?.error?.output?.statusCode;
             const shouldReconnect = statusCode !== DisconnectReason.loggedOut;
             console.log('[WhatsApp] Conexao fechada. Reconectar?', shouldReconnect, 'statusCode:', statusCode);
             if (shouldReconnect) {
               setTimeout(() => startSock().catch((e) => console.error('[WhatsApp] Erro ao reconectar:', e)), 3000);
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

// Espera algo como "A76-0003 249990" ou "a76-0003: 249.990,00"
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

  const { data: veiculo, error: buscaErr } = await supabase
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

  const { error: updateErr } = await supabase
  .from('veiculos')
  .update({ preco: parsed.valor, status: 'aguardando_publicacao' })
  .eq('id', veiculo.id);

  if (updateErr) {
    console.error('[Aprovacao] Erro ao atualizar veiculo:', updateErr.message);
    await sock.sendMessage(selfTargetJid, { text: `Deu erro ao aprovar ${parsed.codigo}. Tenta de novo em alguns minutos.` });
    return true;
  }

  await sock.sendMessage(selfTargetJid, {
    text: `✅ ${parsed.codigo} (${veiculo.marca} ${veiculo.modelo}) aprovado com valor R$ ${parsed.valor.toLocaleString('pt-BR')}. Vou publicar no site e no Instagram/Facebook em instantes.`,
  });
  return true;
}

async function handleIncomingMessage(sock, msg) {
  const remoteJid = msg.key.remoteJid || '';
  const isSelfChat = ehJidDoAugusto(remoteJid);

  // No chat "mensagens para voce mesmo", TODA mensagem chega marcada como
  // fromMe:true pro Baileys - inclusive as que o Augusto manda do celular
  // dele - porque os dois lados da conversa sao a mesma conta. Por isso o
  // filtro de fromMe so pode ser aplicado fora desse chat (ex: pra nao reagir
  // ao proprio eco do bot nos grupos).
  if (msg.key.fromMe && !isSelfChat) return;

  // Mensagem no chat de self-notes = possivel aprovacao de preco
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
  res.json({ status: connectionStatus, hasQr: !!latestQr, qrAgeMs: latestQr ? Date.now() - latestQrAt : null });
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

// Diagnostico: mostra qual JID esta sendo usado pra mandar as notificacoes de
// self-chat pro Augusto, e se a conta tem um @lid migrado.
app.get('/self-jid', (req, res) => {
  res.json({
    status: connectionStatus,
    selfTargetJid,
    selfLidBare,
    augustoPhoneJid: AUGUSTO_PHONE_JID,
  });
});

// Chamado pelo n8n para pedir a aprovacao de preco de um carro em rascunho.
// Protegido por um segredo simples via header x-notify-secret (defina NOTIFY_SECRET nas env vars).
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

// Endpoint generico pra avisar o Augusto de qualquer coisa (ex: "postado no Instagram").
// Protegido pelo mesmo segredo do /notify-approval.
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
