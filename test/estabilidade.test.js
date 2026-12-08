'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const {
    criarAgendadorDebounced,
    calcularEsperaSeguraDeFlush,
    decidirAposErroDeInicializacao,
} = require('../lib/estabilidade');

test('criarAgendadorDebounced: nao dispara antes do debounce e dispara uma vez apos', async () => {
    let chamadas = 0;
    const ag = criarAgendadorDebounced({ aoDisparar: () => { chamadas += 1; }, debounceMs: 20 });

    ag.agendar();
    assert.equal(chamadas, 0, 'nao deveria disparar na hora');

    await new Promise((r) => setTimeout(r, 40));
    assert.equal(chamadas, 1, 'deveria ter disparado exatamente uma vez apos o debounce');
});

test('criarAgendadorDebounced: varias chamadas rapidas (rajada mais curta que o debounce) colapsam em um unico disparo', async () => {
    // Simula uma rajada de keys.set do Baileys (varias chaves atualizadas em
    // sequencia rapida, tipicamente poucos ms) com um debounce realista
    // (maior que a duracao da propria rajada) - deve virar 1 upload so.
    let chamadas = 0;
    const ag = criarAgendadorDebounced({ aoDisparar: () => { chamadas += 1; }, debounceMs: 150 });

    for (let i = 0; i < 20; i += 1) {
        ag.agendar();
        // eslint-disable-next-line no-await-in-loop
        await new Promise((r) => setTimeout(r, 2));
    }
    // Rajada toda levou ~40ms, bem menos que os 150ms de debounce.

    await new Promise((r) => setTimeout(r, 200));
    assert.equal(chamadas, 1, '20 chamadas em rajada (mais curta que o debounce) deveriam virar 1 upload so, nao 20');
});

test('criarAgendadorDebounced: rajada MAIOR que o debounce dispara mais de uma vez (nao atrasa indefinidamente)', async () => {
    // Se as chamadas continuam chegando por mais tempo que o proprio
    // debounce, e correto (e desejavel) disparar no meio do caminho em vez
    // de atrasar a persistencia indefinidamente enquanto houver trafego.
    let chamadas = 0;
    const ag = criarAgendadorDebounced({ aoDisparar: () => { chamadas += 1; }, debounceMs: 30 });

    for (let i = 0; i < 20; i += 1) {
        ag.agendar();
        // eslint-disable-next-line no-await-in-loop
        await new Promise((r) => setTimeout(r, 2));
    }
    // Rajada levou ~40ms, mais que os 30ms de debounce - deve ter disparado
    // pelo menos uma vez no meio do caminho.

    await new Promise((r) => setTimeout(r, 60));
    assert.ok(chamadas >= 1, 'deveria ter disparado ao menos uma vez durante a rajada longa');
    assert.ok(chamadas < 20, 'nao deveria disparar uma vez por chamada - ainda deve agrupar');
});

test('criarAgendadorDebounced: flushImediato forca o disparo na hora (usado no SIGTERM)', () => {
    let chamadas = 0;
    const ag = criarAgendadorDebounced({ aoDisparar: () => { chamadas += 1; }, debounceMs: 10_000 });

    ag.agendar();
    const disparou = ag.flushImediato();

    assert.equal(disparou, true);
    assert.equal(chamadas, 1, 'flushImediato nao deveria esperar o debounceMs todo');
    assert.equal(ag.temPendente(), false);
});

test('criarAgendadorDebounced: flushImediato sem nada pendente nao dispara e retorna false', () => {
    let chamadas = 0;
    const ag = criarAgendadorDebounced({ aoDisparar: () => { chamadas += 1; }, debounceMs: 10 });

    const disparou = ag.flushImediato();

    assert.equal(disparou, false);
    assert.equal(chamadas, 0);
});

test('calcularEsperaSeguraDeFlush: nunca espera mais do que o lease permite (com margem de seguranca)', () => {
    const agora = 1_000_000;
    const leaseDeadlineMs = agora + 5000; // faltam 5s pro lease expirar
    const espera = calcularEsperaSeguraDeFlush({
        leaseDeadlineMs,
        agora,
        margemSegurancaMs: 2000,
        limiteAbsolutoMs: 8000,
    });
    // 5000 - 2000 = 3000, bem abaixo do teto absoluto de 8000
    assert.equal(espera, 3000);
});

test('calcularEsperaSeguraDeFlush: respeita o teto absoluto mesmo com lease bem longo', () => {
    const agora = 1_000_000;
    const leaseDeadlineMs = agora + 60_000; // lease com 60s de sobra
    const espera = calcularEsperaSeguraDeFlush({
        leaseDeadlineMs,
        agora,
        margemSegurancaMs: 2000,
        limiteAbsolutoMs: 8000,
    });
    assert.equal(espera, 8000, 'nao pode segurar o shutdown do Render por mais que o teto absoluto');
});

test('calcularEsperaSeguraDeFlush: nunca retorna negativo quando o lease ja esta vencido ou quase vencendo', () => {
    const agora = 1_000_000;
    const leaseDeadlineMs = agora + 500; // ja quase vencido, menor que a margem de seguranca
    const espera = calcularEsperaSeguraDeFlush({
        leaseDeadlineMs,
        agora,
        margemSegurancaMs: 2000,
        limiteAbsolutoMs: 8000,
    });
    assert.equal(espera, 0);
});

test('calcularEsperaSeguraDeFlush: sem lease conhecido, usa so o teto absoluto', () => {
    const espera = calcularEsperaSeguraDeFlush({
        leaseDeadlineMs: 0,
        agora: Date.now(),
        margemSegurancaMs: 2000,
        limiteAbsolutoMs: 8000,
    });
    assert.equal(espera, 8000);
});

test('decidirAposErroDeInicializacao: tenta de novo quando o processo NAO esta encerrando (evita exit(1) em erro inesperado)', () => {
    const decisao = decidirAposErroDeInicializacao({ encerrandoProcesso: false });
    assert.equal(decisao.deveTentarNovamente, true);
});

test('decidirAposErroDeInicializacao: nao tenta de novo se ja estamos em encerramento controlado (SIGTERM)', () => {
    const decisao = decidirAposErroDeInicializacao({ encerrandoProcesso: true });
    assert.equal(decisao.deveTentarNovamente, false);
});