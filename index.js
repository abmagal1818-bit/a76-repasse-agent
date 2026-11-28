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

if (!SUPABASE_URL || !SUPABASE_KEY) {
    console.error('Faltam SUPABASE_URL / SUPABASE_SERVICE_KEY nas env vars.');
    process.exit(1);
}

const supabase = createClient(SUPABASE_URL, SUPABASE_KEY);
const app = express();

let latestQr = null;
let connectionStatus = 'iniciando';
let knownGroups = [];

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

  sock.ev.on('creds.update', async () => {
        await saveCreds();
        await uploadAuthStateToSupabase();
  });

  sock.ev.on('connection.update', async (update) => {
        const { connection, lastDisconnect, qr } = update;

                 if (qr) {
                         latestQr = qr;
                         connectionStatus = 'aguardando_qr';
                         console.log('[WhatsApp] Novo QR code gerado. Acesse /qr para escanear.');
                 }

                 if (connection === 'open') {
                         latestQr = null;
                         connectionStatus = 'conectado';
                         console.log('[WhatsApp] Conectado!');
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

async function handleIncomingMessage(sock, msg) {
    const remoteJid = msg.key.remoteJid || '';
    if (!remoteJid.endsWith('@g.us')) return;
    if (msg.key.fromMe) return;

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

app.get('/qr', async (req, res) => {
    if (connectionStatus === 'conectado') {
          return res.send('<h2>Ja conectado</h2>');
    }
    if (!latestQr) {
          return res.send('<h2>Aguardando QR code gerar... atualize a pagina em alguns segundos.</h2>');
    }
    const dataUrl = await QRCode.toDataURL(latestQr);
    res.send(`
        <html>
              <body style="display:flex;flex-direction:column;align-items:center;justify-content:center;height:100vh;font-family:sans-serif;">
                      <h2>Escaneie com o WhatsApp (Aparelhos conectados)</h2>
                              <img src="${dataUrl}" style="width:320px;height:320px;" />
                                    </body>
                                        </html>
                                          `);
});

app.get('/grupos', (req, res) => {
    res.json({ status: connectionStatus, grupos: knownGroups });
});

app.listen(PORT, () => console.log(`Servidor na porta ${PORT}`));

startSock().catch((e) => {
    console.error('[WhatsApp] Erro fatal ao iniciar:', e);
    process.exit(1);
});
