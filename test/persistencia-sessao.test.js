const test = require('node:test');
const assert = require('node:assert');
const { calcularDiferenca, criarSincronizadorDeSessao, hashDe } = require('../lib/persistencia-sessao');

function armazenamentoFalso({ falharNoLote } = {}) {
    const linhas = new Map();
    let chamadas = 0;
    return {
        linhas,
        chamadasGravar: () => chamadas,
        async gravar(lote) {
            chamadas++;
            if (falharNoLote === chamadas) throw new Error('statement timeout');
            for (const l of lote) linhas.set(l.arquivo, l);
        },
        async apagar(nomes) {
            for (const n of nomes) linhas.delete(n);
        },
    };
}

const buf = (s) => Buffer.from(s);

test('primeiro backup sobe todos os arquivos, com creds.json por ultimo', async () => {
    const arm = armazenamentoFalso();
    const s = criarSincronizadorDeSessao({ armazenamento: arm, tamanhoLote: 2 });
    const r = await s.sincronizar({ 'creds.json': buf('c'), 'session-a.json': buf('a'), 'session-b.json': buf('b') });
    assert.deepStrictEqual({ gravados: r.gravados, apagados: r.apagados }, { gravados: 3, apagados: 0 });
    assert.strictEqual(arm.linhas.size, 3);
    const { alterados } = calcularDiferenca(new Map(), { 'creds.json': buf('c'), 'x.json': buf('x') });
    assert.strictEqual(alterados[alterados.length - 1].arquivo, 'creds.json');
});

test('backups seguintes sobem so o que mudou', async () => {
    const arm = armazenamentoFalso();
    const s = criarSincronizadorDeSessao({ armazenamento: arm });
    await s.sincronizar({ 'creds.json': buf('c'), 'session-a.json': buf('a'), 'session-b.json': buf('b') });
    const r = await s.sincronizar({ 'creds.json': buf('c'), 'session-a.json': buf('a2'), 'session-b.json': buf('b') });
    assert.deepStrictEqual({ gravados: r.gravados, apagados: r.apagados }, { gravados: 1, apagados: 0 });
    assert.strictEqual(Buffer.from(arm.linhas.get('session-a.json').conteudo, 'base64').toString(), 'a2');
});

test('arquivo que sumiu do disco e apagado no backup', async () => {
    const arm = armazenamentoFalso();
    const s = criarSincronizadorDeSessao({ armazenamento: arm });
    await s.sincronizar({ 'creds.json': buf('c'), 'pre-key-1.json': buf('k') });
    const r = await s.sincronizar({ 'creds.json': buf('c') });
    assert.deepStrictEqual({ gravados: r.gravados, apagados: r.apagados }, { gravados: 0, apagados: 1 });
    assert.ok(!arm.linhas.has('pre-key-1.json'));
});

test('falha no meio: lotes gravados ficam na base e o resto sobe na proxima', async () => {
    const arm = armazenamentoFalso({ falharNoLote: 2 });
    const s = criarSincronizadorDeSessao({ armazenamento: arm, tamanhoLote: 1 });
    const arquivos = { 'a.json': buf('a'), 'b.json': buf('b'), 'creds.json': buf('c') };
    await assert.rejects(s.sincronizar(arquivos), /statement timeout/);
    assert.strictEqual(s.base().size, 1);
    const r = await s.sincronizar(arquivos);
    assert.deepStrictEqual({ gravados: r.gravados, apagados: r.apagados }, { gravados: 2, apagados: 0 });
    assert.strictEqual(arm.linhas.size, 3);
});

test('base vinda da restauracao evita regravar o que ja esta salvo', async () => {
    const arm = armazenamentoFalso();
    const s = criarSincronizadorDeSessao({ armazenamento: arm });
    s.definirBase(new Map([['creds.json', hashDe(buf('c'))], ['a.json', hashDe(buf('a'))]]));
    const r = await s.sincronizar({ 'creds.json': buf('c'), 'a.json': buf('a') });
    assert.deepStrictEqual({ gravados: r.gravados, apagados: r.apagados }, { gravados: 0, apagados: 0 });
    assert.strictEqual(arm.chamadasGravar(), 0);
});

test('conta arquivos identicos, bytes evitados, bytes enviados e requisicoes', async () => {
    const linhas = new Map();
    const arm = {
        async gravar(lote) { for (const l of lote) linhas.set(l.arquivo, l); return 1000; },
        async apagar() { return 50; },
    };
    const s = criarSincronizadorDeSessao({ armazenamento: arm, tamanhoLote: 2 });
    const primeiro = await s.sincronizar({ 'creds.json': buf('c'), 'a.json': buf('aaa'), 'b.json': buf('bbbbbb') });
    assert.strictEqual(primeiro.requisicoes, 2);
    assert.strictEqual(primeiro.bytesEnviados, 2000);
    assert.strictEqual(primeiro.identicos, 0);
    const segundo = await s.sincronizar({ 'creds.json': buf('c'), 'a.json': buf('aaa'), 'b.json': buf('bbbbbb') });
    assert.deepStrictEqual(segundo, { gravados: 0, apagados: 0, identicos: 3, bytesEnviados: 0, bytesEvitados: 4 + 4 + 8, requisicoes: 0 });
    const terceiro = await s.sincronizar({ 'creds.json': buf('c'), 'a.json': buf('a2') });
    assert.strictEqual(terceiro.gravados, 1);
    assert.strictEqual(terceiro.apagados, 1);
    assert.strictEqual(terceiro.identicos, 1);
    assert.strictEqual(terceiro.requisicoes, 2);
    assert.strictEqual(terceiro.bytesEnviados, 1050);
});

test('falha no meio nao reenvia na tentativa seguinte o que ja foi gravado', async () => {
    let chamadas = 0;
    const enviados = [];
    const arm = {
        async gravar(lote) {
            chamadas++;
            if (chamadas === 2) throw new Error('timeout');
            enviados.push(...lote.map((l) => l.arquivo));
        },
        async apagar() {},
    };
    const s = criarSincronizadorDeSessao({ armazenamento: arm, tamanhoLote: 1 });
    const arquivos = { 'a.json': buf('a'), 'b.json': buf('b'), 'creds.json': buf('c') };
    await assert.rejects(() => s.sincronizar(arquivos));
    const r = await s.sincronizar(arquivos);
    assert.strictEqual(r.gravados, 2);
    assert.deepStrictEqual(enviados, ['a.json', 'b.json', 'creds.json']);
});
