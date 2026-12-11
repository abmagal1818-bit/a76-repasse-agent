const test = require('node:test');
const assert = require('node:assert');
const { criarContadoresDeBanda, formatarBytes } = require('../lib/contadores-banda');

test('acumula por periodo, registra uma linha e zera', () => {
    const linhas = [];
    let t = Date.parse('2026-12-11T16:00:00Z');
    const c = criarContadoresDeBanda({ registrar: (l) => linhas.push(l), agora: () => t });
    c.backupIncremental({ gravados: 3, apagados: 1, identicos: 4000, bytesEnviados: 12000, bytesEvitados: 3500000, requisicoes: 2 });
    c.backupIncremental({ gravados: 0, apagados: 0, identicos: 4004, bytesEnviados: 0, bytesEvitados: 3600000, requisicoes: 0 });
    c.backupCompleto(3000000);
    c.retentativa();
    c.falha();
    c.reconexao();
    c.reconexao();
    t += 60 * 60 * 1000;
    c.fecharPeriodo();
    assert.strictEqual(linhas.length, 1);
    assert.match(linhas[0], /^\[Banda\] Ultimos 60 min: backup por arquivo 1x \(11\.7 KB em 2 req; 3 arquivo\(s\) alterado\(s\), 1 apagado\(s\)\), 1x sem mudanca, 8004 envio/);
    assert.match(linhas[0], /backup completo 1x \(2\.86 MB\)/);
    assert.match(linhas[0], /retentativas 1, falhas 1, reconexoes WhatsApp 2\./);
    const r = c.resumo();
    assert.strictEqual(r.ultimaHora.arquivosModificados, 3);
    assert.strictEqual(r.periodoAtual.backupsIncrementais, 0);
});

test('linha nunca carrega conteudo de arquivo', () => {
    const linhas = [];
    const c = criarContadoresDeBanda({ registrar: (l) => linhas.push(l) });
    c.backupIncremental({ gravados: 1, requisicoes: 1, bytesEnviados: 10, conteudo: 'SEGREDO', arquivo: 'creds.json' });
    c.fecharPeriodo();
    assert.ok(!linhas[0].includes('SEGREDO'));
    assert.ok(!linhas[0].includes('creds.json'));
});

test('formatarBytes', () => {
    assert.strictEqual(formatarBytes(500), '500 B');
    assert.strictEqual(formatarBytes(2048), '2.0 KB');
    assert.strictEqual(formatarBytes(3 * 1024 * 1024), '3.00 MB');
});
