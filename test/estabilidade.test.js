'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const {
    criarAgendadorDebounced,
    calcularEsperaSeguraDeFlush,
    decidirAposErroDeInicializacao,
    criarRastreadorDeEscritasPendentes,
    tempoRestanteAte,
    criarGravadorDeChavesComPersistencia,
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

test('criarRastreadorDeEscritasPendentes: registrar rastreia uma escrita em andamento e remove ao resolver', async () => {
    const rastreador = criarRastreadorDeEscritasPendentes();
    let resolver;
    const escrita = new Promise((r) => { resolver = r; });

    rastreador.registrar(escrita);
    assert.equal(rastreador.quantidadePendente(), 1, 'deveria contar a escrita como pendente logo apos registrar');

    resolver();
    await escrita;
    await Promise.resolve(); // da um tick pro .then interno de limpeza rodar
    assert.equal(rastreador.quantidadePendente(), 0, 'deveria remover a escrita apos ela resolver');
});

test('criarRastreadorDeEscritasPendentes: aguardarTodas espera TODAS as escritas pendentes, mesmo que uma falhe', async () => {
    const rastreador = criarRastreadorDeEscritasPendentes();
    let resolverA;
    let rejeitarB;
    const escritaA = new Promise((r) => { resolverA = r; });
    const escritaB = new Promise((_, rej) => { rejeitarB = rej; });

    rastreador.registrar(escritaA);
    rastreador.registrar(escritaB.catch(() => {})); // quem registra normalmente trata o proprio erro

    let terminou = false;
    const esperar = rastreador.aguardarTodas().then(() => { terminou = true; });

    await new Promise((r) => setTimeout(r, 10));
    assert.equal(terminou, false, 'nao deveria terminar enquanto ainda ha escrita pendente');

    resolverA();
    rejeitarB(new Error('falha simulada de escrita'));
    await esperar;
    assert.equal(terminou, true, 'deveria terminar depois que as duas escritas se resolverem (uma delas com erro)');
});

test('criarRastreadorDeEscritasPendentes: aguardarTodas resolve na hora quando nao ha nada pendente', async () => {
    const rastreador = criarRastreadorDeEscritasPendentes();
    const resultado = await rastreador.aguardarTodas();
    assert.deepEqual(resultado, []);
});

test('tempoRestanteAte: retorna o tempo restante ate o prazo', () => {
    assert.equal(tempoRestanteAte({ prazoMs: 10_000, agora: 7_000 }), 3_000);
});

test('tempoRestanteAte: nunca retorna negativo quando o prazo ja passou', () => {
    assert.equal(tempoRestanteAte({ prazoMs: 10_000, agora: 15_000 }), 0);
});

test('criarGravadorDeChavesComPersistencia: agenda o backup somente APOS a escrita local confirmar sucesso (corrige o achado do ChatGPT)', async () => {
    const eventos = [];
    let resolverEscrita;
    const escritaOriginal = () => new Promise((r) => {
        resolverEscrita = () => { eventos.push('escrita-resolvida'); r(); };
    });

    const agendadorFake = { agendar() { eventos.push('agendou-backup'); } };
    const rastreador = criarRastreadorDeEscritasPendentes();
    const setKeys = criarGravadorDeChavesComPersistencia({
        setKeysOriginal: escritaOriginal,
        agendadorPersistencia: agendadorFake,
        rastreador,
    });

    const resultado = setKeys({ foo: 'bar' });
    assert.deepEqual(eventos, [], 'nao deveria ter agendado nada enquanto a escrita local ainda esta em andamento');

    resolverEscrita();
    await resultado;
    await Promise.resolve();

    assert.deepEqual(eventos, ['escrita-resolvida', 'agendou-backup'], 'o backup so pode ser agendado DEPOIS que a escrita local resolver, nessa ordem');
});

test('criarGravadorDeChavesComPersistencia: NAO agenda backup se a escrita local falhar, e avisa via aoFalhar', async () => {
    let chamouAgendar = false;
    const erroSimulado = new Error('disco cheio');
    const escritaOriginal = () => Promise.reject(erroSimulado);
    const agendadorFake = { agendar() { chamouAgendar = true; } };
    const rastreador = criarRastreadorDeEscritasPendentes();
    let erroRecebido = null;

    const setKeys = criarGravadorDeChavesComPersistencia({
        setKeysOriginal: escritaOriginal,
        agendadorPersistencia: agendadorFake,
        rastreador,
        aoFalhar: (e) => { erroRecebido = e; },
    });

    const resultado = setKeys({});
    await assert.rejects(resultado, /disco cheio/);
    await Promise.resolve();

    assert.equal(chamouAgendar, false, 'nao deveria agendar backup se a escrita local falhou');
    assert.equal(erroRecebido, erroSimulado);
});

test('criarGravadorDeChavesComPersistencia: a escrita fica visivel no rastreador enquanto esta em andamento (base do SIGTERM esperar por ela)', async () => {
    let resolverEscrita;
    const escritaOriginal = () => new Promise((r) => { resolverEscrita = r; });
    const agendadorFake = { agendar() {} };
    const rastreador = criarRastreadorDeEscritasPendentes();
    const setKeys = criarGravadorDeChavesComPersistencia({
        setKeysOriginal: escritaOriginal,
        agendadorPersistencia: agendadorFake,
        rastreador,
    });

    const resultado = setKeys({});
    assert.equal(rastreador.quantidadePendente(), 1, 'deveria estar registrada como pendente enquanto a escrita local nao termina');

    resolverEscrita();
    await resultado;
    await Promise.resolve();
    assert.equal(rastreador.quantidadePendente(), 0, 'deveria sair do rastreador apos a escrita terminar');
});

test('criarGravadorDeChavesComPersistencia: o retorno continua sendo a mesma promise que o Baileys espera (contrato preservado)', async () => {
    const valorResolvido = { ok: true };
    const escritaOriginal = () => Promise.resolve(valorResolvido);
    const agendadorFake = { agendar() {} };
    const rastreador = criarRastreadorDeEscritasPendentes();
    const setKeys = criarGravadorDeChavesComPersistencia({
        setKeysOriginal: escritaOriginal,
        agendadorPersistencia: agendadorFake,
        rastreador,
    });

    const resultado = await setKeys({});
    assert.equal(resultado, valorResolvido, 'quem chama set() precisa continuar recebendo o que a escrita local resolveu');
});

test('duas escritas simultaneas: agenda somente apos a ultima', async () => {
    const resolvers = [];
    let backups = 0;
    const setKeys = criarGravadorDeChavesComPersistencia({
        setKeysOriginal: () => new Promise(r => resolvers.push(r)),
        agendadorPersistencia: { agendar() { backups++; } },
        rastreador: criarRastreadorDeEscritasPendentes(),
    });
    const a = setKeys({a: 1});
    const b = setKeys({b: 2});
    resolvers[0](); await a;
    assert.equal(backups, 0);
    resolvers[1](); await b;
    assert.equal(backups, 1);
});


test('retry Baileys: exige assinatura e tres frames especificos', () => {
    const { ehErroConhecidoDeRetryBaileys: reconhece } = require('../lib/estabilidade');
    const frames = [
        '    at async assertSessions (file:///app/node_modules/@whiskeysockets/baileys/lib/Socket/messages-send.js:176:28)',
        '    at async sendPeerDataOperationMessage (file:///app/node_modules/@whiskeysockets/baileys/lib/Socket/messages-send.js:211:23)',
        '    at async sendRetryRequest (file:///app/node_modules/@whiskeysockets/baileys/lib/Socket/messages-recv.js:100:27)'
    ];
    const erro = {isBoom:true,message:'bad-request',data:400,stack:['Error: bad-request',...frames].join('\n')};
    assert.equal(reconhece(erro), true);
    for (const key of ['isBoom','message','data','stack']) {
        assert.equal(reconhece({...erro,[key]:undefined}), false);
    }
    for (let i=0;i<frames.length;i++) {
        assert.equal(reconhece({...erro,stack:['Error: bad-request',...frames.filter((_,j)=>j!==i)].join('\n')}), false);
    }
    assert.equal(reconhece({...erro,data:401}),false);
    assert.equal(reconhece({...erro,stack:erro.stack.replaceAll('@whiskeysockets/baileys','outra-lib')}),false);
    assert.equal(reconhece(null),false);
});
