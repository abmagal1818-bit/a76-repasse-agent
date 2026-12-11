'use strict';

// Persistencia incremental da sessao do WhatsApp (2026-12-10).
//
// Antes, cada backup regravava o diretorio de auth INTEIRO como um unico
// JSON numa linha do Supabase. Depois da entrega offline de 10/12 o
// diretorio passou de 1.700 arquivos (~3 MB de JSON), e o upsert dessa
// linha comecou a estourar o statement_timeout de 8 s do Supabase - o
// backup ficava desatualizado e um reinicio voltaria com chaves velhas.
//
// Aqui cada arquivo vira uma linha (state_id, arquivo). A cada backup so
// sobem os arquivos que mudaram desde o ultimo backup bem-sucedido (por
// hash), em lotes pequenos, e os que sumiram do disco sao apagados.

const crypto = require('crypto');

const ARQUIVO_CREDS = 'creds.json';

function hashDe(conteudo) {
    return crypto.createHash('sha1').update(conteudo).digest('hex');
}

// arquivos: { nome: Buffer }. base: Map nome -> hash do ultimo backup.
// creds.json vai sempre por ultimo, para que um backup interrompido no
// meio nunca deixe o creds mais novo que as chaves que ele referencia.
// Tamanho em base64 de um arquivo, sem precisar converter (usado so para
// contar quantos bytes deixaram de ser enviados).
function tamanhoBase64(bytes) {
    return Math.ceil(bytes / 3) * 4;
}

function calcularDiferenca(base, arquivos) {
    const alterados = [];
    let identicos = 0;
    let bytesEvitados = 0;
    for (const [arquivo, conteudo] of Object.entries(arquivos)) {
        const hash = hashDe(conteudo);
        if (base.get(arquivo) !== hash) {
            alterados.push({ arquivo, conteudo: conteudo.toString('base64'), hash });
        } else {
            identicos++;
            bytesEvitados += tamanhoBase64(conteudo.length);
        }
    }
    alterados.sort((a, b) => (a.arquivo === ARQUIVO_CREDS) - (b.arquivo === ARQUIVO_CREDS));
    const removidos = [];
    for (const arquivo of base.keys()) {
        if (!Object.prototype.hasOwnProperty.call(arquivos, arquivo)) removidos.push(arquivo);
    }
    return { alterados, removidos, identicos, bytesEvitados };
}

function emLotes(lista, tamanho) {
    const lotes = [];
    for (let i = 0; i < lista.length; i += tamanho) lotes.push(lista.slice(i, i + tamanho));
    return lotes;
}

// armazenamento: { gravar(linhas), apagar(nomes) } - ambos async e lancam erro em falha.
// Se devolverem um numero, ele e somado como bytes enviados (corpo da requisicao).
function criarSincronizadorDeSessao({ armazenamento, tamanhoLote = 100 }) {
    let base = new Map();

    return {
        definirBase(mapaHashes) {
            base = new Map(mapaHashes);
        },
        base() {
            return new Map(base);
        },
        // Sobe so o que mudou. Em caso de erro, os lotes ja gravados ficam
        // registrados na base e o resto sobe na proxima tentativa.
        async sincronizar(arquivos) {
            const { alterados, removidos, identicos, bytesEvitados } = calcularDiferenca(base, arquivos);
            let bytesEnviados = 0;
            let requisicoes = 0;
            for (const lote of emLotes(alterados, tamanhoLote)) {
                const bytes = await armazenamento.gravar(lote);
                requisicoes++;
                if (Number.isFinite(bytes)) bytesEnviados += bytes;
                for (const l of lote) base.set(l.arquivo, l.hash);
            }
            for (const lote of emLotes(removidos, tamanhoLote)) {
                const bytes = await armazenamento.apagar(lote);
                requisicoes++;
                if (Number.isFinite(bytes)) bytesEnviados += bytes;
                for (const nome of lote) base.delete(nome);
            }
            return {
                gravados: alterados.length,
                apagados: removidos.length,
                identicos,
                bytesEnviados,
                bytesEvitados,
                requisicoes,
            };
        },
    };
}

module.exports = { hashDe, calcularDiferenca, criarSincronizadorDeSessao, ARQUIVO_CREDS };
