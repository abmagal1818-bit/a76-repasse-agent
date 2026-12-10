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
    assert.deepStrictEqual(r, { gravados: 3, apagados: 0 });
    assert.strictEqual(arm.linhas.size, 3);
    const { alterados } = calcularDiferenca(new Map(), { 'creds.json': buf('c'), 'x.json': buf('x') });
    assert.strictEqual(alterados[alterados.length - 1].arquivo, 'creds.json');
});

test('backups seguintes sobem so o que mudou', async () => {
    const arm = armazenamentoFalso();
    const s = criarSincronizadorDeSessao({ armazenamento: arm });
    await s.sincronizar({ 'creds.json': buf('c'), 'session-a.json': buf('a'), 'session-b.json': buf('b') });
    const r = await s.sincronizar({ 'creds.json': buf('c'), 'session-a.json': buf('a2'), 'session-b.json': buf('b') });
    assert.deepStrictEqual(r, { gravados: 1, apagados: 0 });
    assert.strictEqual(Buffer.from(arm.linhas.get('session-a.json').conteudo, 'base64').toString(), 'a2');
});

test('arquivo que sumiu do disco e apagado no backup', async () => {
    const arm = armazenamentoFalso();
    const s = criarSincronizadorDeSessao({ armazenamento: arm });
    await s.sincronizar({ 'creds.json': buf('c'), 'pre-key-1.json': buf('k') });
    const r = await s.sincronizar({ 'creds.json': buf('c') });
    assert.deepStrictEqual(r, { gravados: 0, apagados: 1 });
    assert.ok(!arm.linhas.has('pre-key-1.json'));
});

test('falha no meio: lotes gravados ficam na base e o resto sobe na proxima', async () => {
    const arm = armazenamentoFalso({ falharNoLote: 2 });
    const s = criarSincronizadorDeSessao({ armazenamento: arm, tamanhoLote: 1 });
    const arquivos = { 'a.json': buf('a'), 'b.json': buf('b'), 'creds.json': buf('c') };
    await assert.rejects(s.sincronizar(arquivos), /statement timeout/);
    assert.strictEqual(s.base().size, 1);
    const r = await s.sincronizar(arquivos);
    assert.deepStrictEqual(r, { gravados: 2, apagados: 0 });
    assert.strictEqual(arm.linhas.size, 3);
});

test('base vinda da restauracao evita regravar o que ja esta salvo', async () => {
    const arm = armazenamentoFalso();
    const s = criarSincronizadorDeSessao({ armazenamento: arm });
    s.definirBase(new Map([['creds.json', hashDe(buf('c'))], ['a.json', hashDe(buf('a'))]]));
    const r = await s.sincronizar({ 'creds.json': buf('c'), 'a.json': buf('a') });
    assert.deepStrictEqual(r, { gravados: 0, apagados: 0 });
    assert.strictEqual(arm.chamadasGravar(), 0);
});
