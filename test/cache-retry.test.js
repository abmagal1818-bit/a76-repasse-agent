'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { criarCacheDeRetry } = require('../lib/estabilidade');

const MAX_BAILEYS = 5; // maxMsgRetryCount padrao do Baileys 6.7.24

// Reproduz a decisao do sendRetryRequest do Baileys 6.7.24 com o cache dado.
function simularRetry(cache, chave) {
    let retryCount = cache.get(chave) || 0;
    if (retryCount >= MAX_BAILEYS) {
        cache.del(chave);
        return { recibo: false, placeholder: false };
    }
    retryCount += 1;
    cache.set(chave, retryCount);
    return { recibo: true, placeholder: retryCount === 1, comChaves: retryCount > 1, retryCount };
}

test('cache de retry: primeira tentativa ja pula o placeholder (que falha com 400) e manda recibo com chaves', () => {
    const cache = criarCacheDeRetry();
    const r = simularRetry(cache, 'AC0F:undefined');
    assert.equal(r.recibo, true);
    assert.equal(r.placeholder, false);
    assert.equal(r.comChaves, true);
});

test('cache de retry: reconexoes repetidas nunca chegam no limite em que o Baileys desiste sem recibo', () => {
    const cache = criarCacheDeRetry();
    for (let i = 0; i < 50; i++) {
        const r = simularRetry(cache, 'AC0F:undefined');
        assert.equal(r.recibo, true, `tentativa ${i + 1} deveria mandar recibo`);
        assert.ok(cache.get('AC0F:undefined') < MAX_BAILEYS);
    }
});

test('cache de retry: o cache padrao (zerado a cada reconexao) reproduz o defeito', () => {
    // NodeCache novo por socket = sempre retryCount 1 = sempre placeholder primeiro.
    for (let reconexao = 0; reconexao < 5; reconexao++) {
        const cachePadrao = new Map();
        const r = simularRetry({ get: k => cachePadrao.get(k), set: (k, v) => cachePadrao.set(k, v), del: k => cachePadrao.delete(k) }, 'AC0F:undefined');
        assert.equal(r.placeholder, true);
    }
});

test('cache de retry: valor expira depois do ttl e volta ao piso', () => {
    let t = 0;
    const cache = criarCacheDeRetry({ ttlMs: 1000, agora: () => t });
    cache.set('x', 3);
    assert.equal(cache.get('x'), 3);
    t = 1001;
    assert.equal(cache.get('x'), 1);
    assert.equal(cache.tamanho(), 0);
});

test('cache de retry: del e flushAll limpam', () => {
    const cache = criarCacheDeRetry();
    cache.set('a', 2); cache.set('b', 3);
    cache.del('a');
    assert.equal(cache.get('a'), 1);
    cache.flushAll();
    assert.equal(cache.tamanho(), 0);
});

test('cache de retry: mensagens proprias reenviadas continuam limitadas pelo teto (nunca 5)', () => {
    const cache = criarCacheDeRetry();
    for (let i = 0; i < 20; i++) cache.set('id:p', (cache.get('id:p') || 0) + 1);
    assert.equal(cache.get('id:p'), 4);
});
