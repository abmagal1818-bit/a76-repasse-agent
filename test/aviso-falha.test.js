'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
    criarContadorDeFalhasDecrypt,
    ehHorarioDosGrupos,
    criarVigiaDeSilencioDosGrupos,
    montarAvisoDeFalhas,
    podeEnviarAvisoAgora,
} = require('../lib/estabilidade');

const MIN = 60 * 1000;
// 2026-12-11 (quinta) 12:00 UTC = 9h em Sao Paulo.
const QUINTA_9H = Date.parse('2026-12-11T12:00:00Z');

test('contador: falhas durante a reconexao (conexao fechada) nao viram pico', () => {
    let t = 0;
    const c = criarContadorDeFalhasDecrypt({ agora: () => t, carenciaMs: 3 * MIN, janelaMs: 2 * MIN, limite: 15 });
    c.aoConectar();
    t += 50 * MIN;
    c.aoDesconectar();
    for (let i = 0; i < 400; i++) { t += 10; assert.equal(c.registrar(), 0); }
});

test('contador: falhas na carencia pos-conexao nao viram pico', () => {
    let t = 0;
    const c = criarContadorDeFalhasDecrypt({ agora: () => t, carenciaMs: 3 * MIN, janelaMs: 2 * MIN, limite: 15 });
    c.aoConectar();
    for (let i = 0; i < 400; i++) { t += 100; assert.equal(c.registrar(), 0); }
});

test('contador: pico real com a conexao estavel e detectado uma vez', () => {
    let t = 0;
    const c = criarContadorDeFalhasDecrypt({ agora: () => t, carenciaMs: 3 * MIN, janelaMs: 2 * MIN, limite: 15 });
    c.aoConectar();
    t += 10 * MIN;
    const resultados = [];
    for (let i = 0; i < 15; i++) { t += 1000; resultados.push(c.registrar()); }
    assert.equal(resultados.filter((r) => r > 0).length, 1);
    assert.equal(resultados.at(-1), 15);
});

test('contador: falhas espalhadas fora da janela nao somam', () => {
    let t = 0;
    const c = criarContadorDeFalhasDecrypt({ agora: () => t, carenciaMs: 3 * MIN, janelaMs: 2 * MIN, limite: 15 });
    c.aoConectar();
    t += 10 * MIN;
    for (let i = 0; i < 100; i++) { t += 30 * 1000; assert.equal(c.registrar(), 0); }
});

test('horario dos grupos: dias uteis 8h-19h30, sabado 8h-12h, domingo nunca (horario de Sao Paulo)', () => {
    const sp = (iso) => Date.parse(iso + '-03:00');
    assert.equal(ehHorarioDosGrupos(sp('2026-12-11T07:59:00')), false);
    assert.equal(ehHorarioDosGrupos(sp('2026-12-11T08:00:00')), true);
    assert.equal(ehHorarioDosGrupos(sp('2026-12-11T19:29:00')), true);
    assert.equal(ehHorarioDosGrupos(sp('2026-12-11T19:30:00')), false);
    assert.equal(ehHorarioDosGrupos(sp('2026-12-12T10:00:00')), true);
    assert.equal(ehHorarioDosGrupos(sp('2026-12-12T12:30:00')), false);
    assert.equal(ehHorarioDosGrupos(sp('2026-12-13T10:00:00')), false);
});

function vigia(t0) {
    const relogio = { t: t0 };
    const v = criarVigiaDeSilencioDosGrupos({
        agora: () => relogio.t,
        limiteSilencioMs: 45 * MIN,
        maxReconexoes: 2,
        ehHorarioAtivo: () => true,
    });
    return { v, relogio };
}

test('silencio: com mensagens chegando nunca reconecta', () => {
    const { v, relogio } = vigia(0);
    v.verificar(true);
    for (let i = 0; i < 300; i++) {
        relogio.t += MIN;
        if (i % 30 === 0) v.aoReceberMensagemDeGrupo();
        assert.equal(v.verificar(true), null);
    }
});

test('silencio: reconecta 2 vezes, pede ajuda uma vez so, e volta ao normal com mensagem', () => {
    const { v, relogio } = vigia(0);
    v.verificar(true);
    v.aoReceberMensagemDeGrupo();
    const ultimaMsg = relogio.t;
    const decisoes = [];
    for (let i = 0; i < 300; i++) {
        relogio.t += MIN;
        const d = v.verificar(true);
        if (d) decisoes.push({ ...d, em: relogio.t });
    }
    assert.deepEqual(decisoes.map((d) => d.acao), ['reconectar', 'reconectar', 'pedir_ajuda']);
    assert.equal(decisoes[0].em, 45 * MIN);
    assert.equal(decisoes[1].em, 90 * MIN);
    assert.equal(decisoes[2].em, 135 * MIN);
    assert.ok(decisoes.every((d) => d.silencioDesde === ultimaMsg));
    v.aoReceberMensagemDeGrupo();
    relogio.t += 30 * MIN;
    assert.equal(v.verificar(true), null);
    relogio.t += 20 * MIN;
    assert.equal(v.verificar(true).acao, 'reconectar');
});

test('silencio: desconectado ou fora do horario nao faz nada, e a noite nao conta como silencio', () => {
    let ativo = true;
    const relogio = { t: 0 };
    const v = criarVigiaDeSilencioDosGrupos({ agora: () => relogio.t, limiteSilencioMs: 45 * MIN, maxReconexoes: 2, ehHorarioAtivo: () => ativo });
    v.verificar(true);
    relogio.t += 60 * MIN;
    assert.equal(v.verificar(false), null);
    ativo = false;
    relogio.t += 12 * 60 * MIN;
    assert.equal(v.verificar(true), null);
    ativo = true;
    relogio.t += MIN;
    assert.equal(v.verificar(true), null);
    relogio.t += 44 * MIN;
    assert.equal(v.verificar(true), null);
    relogio.t += 2 * MIN;
    assert.equal(v.verificar(true).acao, 'reconectar');
});

test('aviso: fila travada diz que voltou sozinho e que nao precisa fazer nada', () => {
    const texto = montarAvisoDeFalhas([{ tipo: 'fila_interna_baileys_travada', detalhe: 'x', criado_em: '2026-12-11T14:05:00Z' }]);
    assert.equal(texto, 'Robô A76: às 11h05 o robô parou de receber as mensagens dos grupos e voltou sozinho, reconectando sem precisar de QR Code. Não precisa fazer nada.');
});

test('aviso: grupos sem mensagens pede ajuda com horario e tentativas', () => {
    const texto = montarAvisoDeFalhas([{
        tipo: 'grupos_sem_mensagens_precisa_ajuda',
        detalhe: JSON.stringify({ silencioDesde: Date.parse('2026-12-11T13:10:00Z'), tentativas: 2 }),
        criado_em: '2026-12-11T15:25:00Z',
    }]);
    assert.equal(texto, 'Robô A76: nenhuma mensagem dos grupos chegou desde 10h10, mesmo depois de 2 reconexões automáticas. Se os grupos estão com movimento, o robô travou e precisa de ajuda.');
});

test('aviso: varios eventos viram uma mensagem so, em ordem de horario, e tipos desconhecidos sao ignorados', () => {
    const texto = montarAvisoDeFalhas([
        { tipo: 'pico_falhas_decrypt_sem_acao_automatica', detalhe: 'x', criado_em: '2026-12-11T22:09:00Z' },
        { tipo: 'outro_tipo', detalhe: 'x', criado_em: '2026-12-11T21:00:00Z' },
        { tipo: 'fila_interna_baileys_travada', detalhe: 'x', criado_em: '2026-12-11T20:00:00Z' },
    ]);
    assert.equal(texto,
        'Robô A76, 2 avisos:\n'
        + '- Às 17h00 o robô parou de receber as mensagens dos grupos e voltou sozinho, reconectando sem precisar de QR Code. Não precisa fazer nada.\n'
        + '- Por volta das 19h09 algumas mensagens não puderam ser lidas. Se você mandou uma aprovação de preço nesse horário e não teve resposta, mande de novo.');
    assert.equal(montarAvisoDeFalhas([{ tipo: 'outro_tipo', criado_em: '2026-12-11T21:00:00Z' }]), null);
    assert.equal(montarAvisoDeFalhas([]), null);
});

test('envio do aviso: so com conexao validada e estavel, e longe de um pico', () => {
    const base = { conectado: true, validadoEm: QUINTA_9H, ultimoPicoEm: 0, estabilidadeMs: 2 * MIN };
    assert.equal(podeEnviarAvisoAgora({ ...base, agora: QUINTA_9H + MIN }), false);
    assert.equal(podeEnviarAvisoAgora({ ...base, agora: QUINTA_9H + 2 * MIN }), true);
    assert.equal(podeEnviarAvisoAgora({ ...base, conectado: false, agora: QUINTA_9H + 10 * MIN }), false);
    assert.equal(podeEnviarAvisoAgora({ ...base, validadoEm: 0, agora: QUINTA_9H + 10 * MIN }), false);
    assert.equal(podeEnviarAvisoAgora({ ...base, ultimoPicoEm: QUINTA_9H + 9 * MIN, agora: QUINTA_9H + 10 * MIN }), false);
});
