const test = require('node:test');
const assert = require('node:assert');
const { criarPedidorDeLotesOffline } = require('../lib/estabilidade');

function relogioFalso() {
    let fila = [];
    return {
        agendar(fn, ms) { const t = { fn, ms }; fila.push(t); return t; },
        cancelar(t) { fila = fila.filter(x => x !== t); },
        rodar() { const atuais = fila; fila = []; atuais.forEach(t => t.fn()); },
        pendentes() { return fila.length; },
    };
}

function montar() {
    const r = relogioFalso();
    const enviados = [];
    const p = criarPedidorDeLotesOffline({
        enviarPedido: async (n) => { enviados.push(n); },
        agendar: r.agendar, cancelar: r.cancelar,
    });
    return { r, enviados, p };
}

const offline = (n) => ({ tag: 'message', attrs: { id: 'm' + n, offline: '1' } });

test('pede o proximo lote quando o lote atual para de chegar', async () => {
    const { r, enviados, p } = montar();
    p.aoPreview();
    for (let i = 0; i < 100; i++) p.aoQuadro(offline(i));
    assert.strictEqual(enviados.length, 0, 'nao pede enquanto o lote ainda chega');
    r.rodar();
    await Promise.resolve();
    assert.strictEqual(enviados.length, 1);
    assert.strictEqual(enviados[0].tag, 'ib');
    assert.strictEqual(enviados[0].content[0].tag, 'offline_batch');
    assert.strictEqual(enviados[0].content[0].attrs.count, '100');
});

test('continua pedindo lote apos lote ate o marcador de fim', async () => {
    const { r, enviados, p } = montar();
    p.aoPreview();
    for (let lote = 0; lote < 3; lote++) {
        for (let i = 0; i < 100; i++) p.aoQuadro(offline(i));
        r.rodar();
        await Promise.resolve();
    }
    assert.strictEqual(enviados.length, 3);
    p.aoFim();
    p.aoQuadro(offline(999));
    r.rodar();
    await Promise.resolve();
    assert.strictEqual(enviados.length, 3, 'depois do fim nao pede mais');
    assert.strictEqual(r.pendentes(), 0);
});

test('ignora quadros sem marca offline e quadros fora da recuperacao', async () => {
    const { r, enviados, p } = montar();
    p.aoQuadro(offline(1));
    r.rodar();
    p.aoPreview();
    p.aoQuadro({ tag: 'message', attrs: { id: 'ao-vivo' } });
    p.aoQuadro(new Uint8Array([1, 2]));
    r.rodar();
    await Promise.resolve();
    assert.strictEqual(enviados.length, 0);
});

test('parar (queda da conexao) cancela o pedido pendente', async () => {
    const { r, enviados, p } = montar();
    p.aoPreview();
    p.aoQuadro(offline(1));
    p.parar();
    r.rodar();
    await Promise.resolve();
    assert.strictEqual(enviados.length, 0);
});

test('se o pedido falha, tenta de novo', async () => {
    const r = relogioFalso();
    let tentativas = 0;
    const p = criarPedidorDeLotesOffline({
        enviarPedido: async () => { tentativas += 1; if (tentativas === 1) throw new Error('socket ocupado'); },
        agendar: r.agendar, cancelar: r.cancelar,
    });
    p.aoPreview();
    p.aoQuadro(offline(1));
    r.rodar();
    await new Promise(res => setImmediate(res));
    assert.strictEqual(tentativas, 1);
    r.rodar();
    await new Promise(res => setImmediate(res));
    assert.strictEqual(tentativas, 2);
});
