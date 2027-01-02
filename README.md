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

## v1.3.0 — THS WATCH PARTY + Admin do criador + contas

Retrocompatível: FF VOICE PARTY, THS PARTY e THS LUDO continuam iguais,
mesmo endereço, sem reset. Novidades:

- Conta com e-mail, @ único, senha (hash scrypt) e código de recuperação.
  **Exige banco permanente Postgres**: crie um projeto no Neon e cole a
  connection string SÓ na variável `DATABASE_URL` do serviço no Render
  (Environment Variables). Nunca mande a connection string pelo chat.
  Sem `DATABASE_URL`, as contas ficam desligadas com erro claro no app
  (nada de conta temporária) e o resto continua funcionando.
- Pedidos de amizade com aceitar/recusar, selo verificado (só o criador
  dá/tira), título do que assistem nas salas públicas.
- Painel do CRIADOR (app Admin separado): ver online e todas as salas
  (públicas/privadas) e o que assistem, entrar invisível, fechar sala,
  expulsar, banir/desbanir, verificado, aviso geral. A reivindicação do
  criador exige a chave que mora só no APK Admin; a senha ele cria dentro
  do Admin. Estado do criador/selos/bans também persiste no Postgres
  quando o banco está ligado.
- `GET /api/health` reporta `version`, `storage` (postgres/memory) e
  `accounts` (true/false).


## Login com Google (v1.3.1, THS WATCH PARTY)

- Rotas: `GET /api/auth/google/start` (Admin: `?admin=1`) e callback
  exato `GET /api/auth/google/callback`.
- No Google Cloud, crie um cliente OAuth do tipo **Aplicativo da Web**
  e cadastre o URI de redirecionamento:
  `https://ff-voice-party.onrender.com/api/auth/google/callback`
- Cole `GOOGLE_CLIENT_ID` e `GOOGLE_CLIENT_SECRET` **só** nas
  Environment Variables do serviço no Render (nunca no chat/APK).
- Sem as chaves, o health reporta `google.configured: false` e o botão
  não aparece nos apps (sem função falsa).
- Primeira entrada cria a conta pedindo nome/@ único; Google com o
  mesmo e-mail de uma conta existente vincula nela. No Admin, o Google
  é restrito ao criador (primeira vez amarra o e-mail com a chave do
  Admin; depois só esse e-mail entra).
