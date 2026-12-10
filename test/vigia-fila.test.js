'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { criarVigiaDaFilaInterna } = require('../lib/estabilidade');

// Mesma semantica do makeMutex do Baileys 6.7.24 (fila sequencial de promises).
function makeMutex() {
    let task = Promise.resolve();
    return {
        mutex(code) {
            task = (async () => {
                try { await task; } catch { }
                return code();
            })();
            return task;
        },
    };
}

function sockFalso({ buffering = false } = {}) {
    let buf = buffering;
    return {
        processingMutex: makeMutex(),
        ev: { isBuffering: () => buf, flush: () => { buf = false; } },
        setBuffering(v) { buf = v; },
    };
}

const esperar = () => new Promise(r => setImmediate(r));

test('vigia: fila livre nunca dispara trava', async () => {
    let t = 0;
    const travas = [];
    const vigia = criarVigiaDaFilaInterna({ agora: () => t, limiteFilaMs: 1000, limiteBufferMs: 1000, aoTravar: x => travas.push(x), aoBufferPreso: () => {} });
    const sock = sockFalso();
    for (let i = 0; i < 10; i++) {
        vigia.verificar(sock, true);
        await esperar();
        t += 600;
    }
    assert.equal(travas.length, 0);
});

test('vigia: tarefa que nunca termina trava a fila e dispara uma unica vez', async () => {
    let t = 0;
    const travas = [];
    const vigia = criarVigiaDaFilaInterna({ agora: () => t, limiteFilaMs: 1000, limiteBufferMs: 99999, aoTravar: x => travas.push(x), aoBufferPreso: () => {} });
    const sock = sockFalso();
    sock.processingMutex.mutex(() => new Promise(() => {})); // trava como o download sem timeout
    assert.equal(vigia.verificar(sock, true), 'ok');
    await esperar();
    t = 500;
    assert.equal(vigia.verificar(sock, true), 'ok');
    t = 1000;
    assert.equal(vigia.verificar(sock, true), 'fila_travada');
    t = 5000;
    assert.equal(vigia.verificar(sock, true), 'ok');
    assert.equal(travas.length, 1);
    assert.equal(travas[0].pendenteMs, 1000);
});

test('vigia: tarefa lenta que termina antes do limite nao dispara', async () => {
    let t = 0;
    const travas = [];
    const vigia = criarVigiaDaFilaInterna({ agora: () => t, limiteFilaMs: 1000, limiteBufferMs: 99999, aoTravar: x => travas.push(x), aoBufferPreso: () => {} });
    const sock = sockFalso();
    let liberar;
    sock.processingMutex.mutex(() => new Promise(r => { liberar = r; }));
    vigia.verificar(sock, true);
    await esperar();
    t = 800;
    liberar();
    await esperar(); await esperar(); await esperar();
    t = 1500;
    assert.equal(vigia.verificar(sock, true), 'ok');
    assert.equal(travas.length, 0);
});

test('vigia: socket novo zera a deteccao (reconexao)', async () => {
    let t = 0;
    const travas = [];
    const vigia = criarVigiaDaFilaInterna({ agora: () => t, limiteFilaMs: 1000, limiteBufferMs: 99999, aoTravar: x => travas.push(x), aoBufferPreso: () => {} });
    const velho = sockFalso();
    velho.processingMutex.mutex(() => new Promise(() => {}));
    vigia.verificar(velho, true);
    t = 900;
    const novo = sockFalso();
    vigia.verificar(novo, true);
    await esperar();
    t = 1500;
    assert.equal(vigia.verificar(novo, true), 'ok');
    assert.equal(travas.length, 0);
});

test('vigia: desconectado nao sonda nem dispara', () => {
    const travas = [];
    const vigia = criarVigiaDaFilaInterna({ agora: () => 99999, limiteFilaMs: 1, limiteBufferMs: 1, aoTravar: x => travas.push(x), aoBufferPreso: x => travas.push(x) });
    const sock = sockFalso({ buffering: true });
    sock.processingMutex.mutex(() => new Promise(() => {}));
    assert.equal(vigia.verificar(sock, false), 'ignorado');
    assert.equal(vigia.verificar(null, true), 'ignorado');
    assert.equal(travas.length, 0);
});

test('vigia: buffer de eventos preso por tempo demais e liberado', async () => {
    let t = 0;
    const presos = [];
    const vigia = criarVigiaDaFilaInterna({ agora: () => t, limiteFilaMs: 99999, limiteBufferMs: 1000, aoTravar: () => {}, aoBufferPreso: x => { presos.push(x); x.sock.ev.flush(); } });
    const sock = sockFalso({ buffering: true });
    assert.equal(vigia.verificar(sock, true), 'ok');
    t = 999;
    assert.equal(vigia.verificar(sock, true), 'ok');
    t = 1000;
    assert.equal(vigia.verificar(sock, true), 'buffer_liberado');
    assert.equal(presos.length, 1);
    assert.equal(sock.ev.isBuffering(), false);
});

test('vigia: buffer que liga e desliga normalmente nao e tratado como preso', () => {
    let t = 0;
    const presos = [];
    const vigia = criarVigiaDaFilaInterna({ agora: () => t, limiteFilaMs: 99999, limiteBufferMs: 1000, aoTravar: () => {}, aoBufferPreso: x => presos.push(x) });
    const sock = sockFalso({ buffering: true });
    vigia.verificar(sock, true);
    t = 600; sock.setBuffering(false); vigia.verificar(sock, true);
    t = 1200; sock.setBuffering(true); vigia.verificar(sock, true);
    t = 1800; vigia.verificar(sock, true);
    assert.equal(presos.length, 0);
});
