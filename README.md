# FF VOICE PARTY — servidor

Servidor Node + WebSocket (`ws`) do aplicativo FF VOICE PARTY:
presença, salas com código, salas públicas, amigos, convites, chat de texto
e sinalização WebRTC (a voz vai ponto a ponto entre os aparelhos).
Também atende o THS PARTY (câmera + relay de jogos `game`/`game-to`) e é a
autoridade do THS LUDO (v1.2.0, mensagens `{t:'ludo'}`: o servidor valida
turno/peça, gera o dado com `ludo-engine.js` e joga por bots, abandonados e
desconectados; tempos ajustáveis por `LUDO_BOT_MS`, `LUDO_IDLE_MS` e
`LUDO_DISCONNECT_GRACE_MS`).

## Rodar local

```bash
npm install
npm start          # porta 8080, ou PORT=xxxx npm start
curl localhost:8080/api/health
```

## Hospedar no Render (plano free)

1. Crie um repositório privado no GitHub chamado `ff-voice-party-servidor`
   e suba estes arquivos (sem `node_modules`).
2. No Render: **New → Blueprint**, conecte o repositório.
3. O `render.yaml` cria o serviço web `ff-voice-party` com health check em
   `/api/health`. Não mude o nome do serviço: o APK já vem com o endereço
   correspondente embutido e conecta sozinho.

O plano free dorme após ~15 min sem uso; a primeira conexão acorda o
servidor e pode levar até ~1 minuto (o app mostra "Conectando ao servidor..."
e tenta de novo sozinho).

## Limitações conhecidas

- Estado 100% em memória: salas, presença, amizades e histórico de convites
  zeram quando o servidor reinicia (o app guarda identidade e amigos no
  aparelho e reata as amizades ao reconectar).
- Sem servidor TURN: a voz usa STUN público. Em redes muito restritas
  (NAT simétrico, alguns Wi-Fi corporativos) a voz pode não conectar.
