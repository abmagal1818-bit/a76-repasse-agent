const test = require('node:test');
const assert = require('node:assert');
const f = require('../lib/fonte-anuncio');

test('numeroDoJid aceita telefone e recusa lid', () => {
    assert.strictEqual(f.numeroDoJid('5551999998888@s.whatsapp.net'), '5551999998888');
    assert.strictEqual(f.numeroDoJid('5551999998888:12@s.whatsapp.net'), '5551999998888');
    assert.strictEqual(f.numeroDoJid('145243764748535@lid'), null);
    assert.strictEqual(f.numeroDoJid(''), null);
    assert.strictEqual(f.numeroDoJid(undefined), null);
});

test('mapa LID -> numero a partir dos participantes', () => {
    const mapa = f.mapaLidParaNumero([
        { participants: [
            { id: '111@lid', jid: '5551911112222@s.whatsapp.net', lid: '111@lid' },
            { id: '222@lid', jid: '', lid: '222@lid' },
            { id: '5551933334444@s.whatsapp.net', jid: '5551933334444@s.whatsapp.net', lid: '333@lid' },
        ] },
        { participants: undefined },
    ]);
    assert.strictEqual(mapa.get('111@lid'), '5551911112222');
    assert.strictEqual(mapa.has('222@lid'), false);
    assert.strictEqual(mapa.get('333@lid'), '5551933334444');
});

test('extrairRemetente usa participantPn, depois o mapa', () => {
    const mapa = new Map([['111@lid', '5551911112222']]);
    assert.deepStrictEqual(
        f.extrairRemetente({ key: { participant: '999@lid', participantPn: '5551955556666@s.whatsapp.net' }, pushName: ' Joao ' }, mapa),
        { nome: 'Joao', numero: '5551955556666' });
    assert.deepStrictEqual(
        f.extrairRemetente({ key: { participant: '111@lid' }, pushName: '' }, mapa),
        { nome: null, numero: '5551911112222' });
    assert.deepStrictEqual(
        f.extrairRemetente({ key: { participant: '777@lid' } }, mapa),
        { nome: null, numero: null });
});

test('formatarNumero', () => {
    assert.strictEqual(f.formatarNumero('5551999998888'), '(51) 99999-8888');
    assert.strictEqual(f.formatarNumero('555133334444'), '(51) 3333-4444');
    assert.strictEqual(f.formatarNumero('14155550123'), '+14155550123');
    assert.strictEqual(f.formatarNumero(null), null);
});

test('mensagem de origem: primeira com texto que nao e repost', () => {
    const origem = f.escolherMensagemOrigem([
        { id: 30, texto: 'Hilux 2020 repost', status: 'duplicado_ignorado' },
        { id: 12, texto: '', status: 'processado' },
        { id: 13, texto: 'Hilux 2020', status: 'processado' },
    ]);
    assert.strictEqual(origem.id, 13);
    assert.strictEqual(f.escolherMensagemOrigem([{ id: 5, texto: 'x', status: 'duplicado_ignorado' }]).id, 5);
    assert.strictEqual(f.escolherMensagemOrigem([]), null);
});

test('montarFonte junta banco, n8n e memoria', () => {
    const nomes = new Map([['111@lid', 'Mano']]);
    const mapa = new Map([['111@lid', '5551911112222']]);
    assert.deepStrictEqual(
        f.montarFonte({ fonteN8n: 'Mano Repasses', origem: { grupo_nome: 'Mano Repasses', remetente: '111@lid' }, nomesPorRemetente: nomes, lidParaNumero: mapa }),
        { grupo: 'Mano Repasses', nome: 'Mano', numero: '5551911112222' });
    assert.deepStrictEqual(
        f.montarFonte({ fonteN8n: 'Gilson', origem: null, nomesPorRemetente: nomes, lidParaNumero: mapa }),
        { grupo: 'Gilson', nome: null, numero: null });
    // nome salvo no banco vence a memoria; id de grupo cru perde para o nome do n8n
    assert.deepStrictEqual(
        f.montarFonte({ fonteN8n: 'CONNECT', origem: { grupo_nome: '120363@g.us', remetente: '111@lid', remetente_nome: 'Vendedor', remetente_numero: '5551900001111' }, nomesPorRemetente: nomes, lidParaNumero: mapa }),
        { grupo: 'CONNECT', nome: 'Vendedor', numero: '5551900001111' });
});

test('linhasFonte', () => {
    assert.deepStrictEqual(f.linhasFonte({ grupo: 'Mano Repasses', nome: 'Mano', numero: '5551911112222' }),
        ['Fonte: Mano Repasses', 'Quem mandou: Mano - (51) 91111-2222']);
    assert.deepStrictEqual(f.linhasFonte({ grupo: 'Mano Repasses', nome: null, numero: null }), ['Fonte: Mano Repasses']);
    assert.deepStrictEqual(f.linhasFonte({ grupo: null, nome: null, numero: '5551911112222' }),
        ['Fonte: grupo nao identificado', 'Quem mandou: (51) 91111-2222']);
});

test('lembrarNome respeita limite', () => {
    const c = new Map();
    f.lembrarNome(c, 'a', 'A');
    f.lembrarNome(c, 'a', null);
    assert.strictEqual(c.get('a'), 'A');
});
