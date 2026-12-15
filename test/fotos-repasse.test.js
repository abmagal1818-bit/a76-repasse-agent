const test = require('node:test');
const assert = require('node:assert');
const { decidirFoto, criarFilaRetentativaFotos } = require('../lib/fotos-repasse');

const logMudo = { log() {}, warn() {}, error() {} };

test('decidirFoto: nova, ja salva, falhou, em andamento', () => {
    assert.strictEqual(decidirFoto('A', null, new Set()).acao, 'baixar');
    assert.strictEqual(decidirFoto('A', { foto_url: 'https://x/a.jpg', tem_foto: true }, new Set()).acao, 'pular');
    assert.strictEqual(decidirFoto('A', { foto_url: null, tem_foto: true }, new Set()).acao, 'retentar');
    assert.strictEqual(decidirFoto('A', { foto_url: null, tem_foto: false }, new Set()).acao, 'retentar');
    assert.strictEqual(decidirFoto('A', null, new Set(['A'])).acao, 'pular');
    assert.strictEqual(decidirFoto('A', null, undefined).acao, 'baixar');
});

function agendadorManual() {
    const fila = [];
    const agendar = (fn, ms) => { fila.push({ fn, ms }); return { unref() {} }; };
    const rodar = async () => { const item = fila.shift(); await item.fn(); return item.ms; };
    return { fila, agendar, rodar };
}

test('fila: tenta de novo e para quando salva', async () => {
    const ag = agendadorManual();
    const chamadas = [];
    const fila = criarFilaRetentativaFotos({
        tentar: async (ctx) => { chamadas.push(ctx); return chamadas.length === 2; },
        esperasMs: [10, 20, 30],
        agendar: ag.agendar,
        log: logMudo,
    });
    assert.strictEqual(fila.adicionar('M1', { id: 'M1' }), true);
    assert.strictEqual(fila.adicionar('M1', { id: 'M1' }), false, 'nao duplica');
    assert.strictEqual(await ag.rodar(), 10);
    assert.strictEqual(fila.tamanho(), 1);
    assert.strictEqual(await ag.rodar(), 20);
    assert.strictEqual(fila.tamanho(), 0);
    assert.strictEqual(ag.fila.length, 0);
    assert.strictEqual(chamadas.length, 2);
});

test('fila: desiste depois da ultima espera e aguenta erro', async () => {
    const ag = agendadorManual();
    let n = 0;
    const fila = criarFilaRetentativaFotos({
        tentar: async () => { n += 1; if (n === 1) throw new Error('rede'); return false; },
        esperasMs: [5, 6],
        agendar: ag.agendar,
        log: logMudo,
    });
    fila.adicionar('M2', {});
    await ag.rodar();
    await ag.rodar();
    assert.strictEqual(n, 2);
    assert.strictEqual(fila.tamanho(), 0);
    assert.strictEqual(ag.fila.length, 0);
});

test('fila: respeita o limite', () => {
    const ag = agendadorManual();
    const fila = criarFilaRetentativaFotos({ tentar: async () => true, limite: 1, agendar: ag.agendar, log: logMudo });
    assert.strictEqual(fila.adicionar('A', {}), true);
    assert.strictEqual(fila.adicionar('B', {}), false);
    assert.strictEqual(fila.tamanho(), 1);
});
