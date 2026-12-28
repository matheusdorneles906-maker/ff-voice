// THS LUDO — motor de regras (puro, sem UI). Usado no app e nos testes Node.
// Regras: 4 peças/jogador, sair da base com 6, captura volta à base,
// casas seguras (saídas + estrelas), reta final da cor, chegada exata (56),
// turno extra ao tirar 6 / capturar / chegar peça; três 6 seguidos perdem a vez.
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else root.LudoEngine = factory();
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var COLORS = ['red', 'blue', 'yellow', 'green']; // sentido horário no tabuleiro
  var START = { red: 0, blue: 13, yellow: 26, green: 39 };
  var SAFE = [0, 8, 13, 21, 26, 34, 39, 47]; // saídas + estrelas
  var FINISH = 56; // progresso exato da chegada

  // Trilha principal: 52 casas [linha, coluna] num tabuleiro 15x15.
  var TRACK = [
    [6,1],[6,2],[6,3],[6,4],[6,5],[5,6],[4,6],[3,6],[2,6],[1,6],[0,6],[0,7],[0,8],
    [1,8],[2,8],[3,8],[4,8],[5,8],[6,9],[6,10],[6,11],[6,12],[6,13],[6,14],[7,14],[8,14],
    [8,13],[8,12],[8,11],[8,10],[8,9],[9,8],[10,8],[11,8],[12,8],[13,8],[14,8],[14,7],[14,6],
    [13,6],[12,6],[11,6],[10,6],[9,6],[8,5],[8,4],[8,3],[8,2],[8,1],[8,0],[7,0],[6,0]
  ];
  // Reta final de cada cor (progresso 51..55).
  var HOME = {
    red:    [[7,1],[7,2],[7,3],[7,4],[7,5]],
    blue:   [[1,7],[2,7],[3,7],[4,7],[5,7]],
    yellow: [[7,13],[7,12],[7,11],[7,10],[7,9]],
    green:  [[13,7],[12,7],[11,7],[10,7],[9,7]]
  };
  // Casas da base (centros em coordenadas de célula) e centro de chegada.
  var BASE_SLOTS = {
    red:    [[2,2],[2,4],[4,2],[4,4]],
    blue:   [[2,10],[2,12],[4,10],[4,12]],
    yellow: [[10,10],[10,12],[12,10],[12,12]],
    green:  [[10,2],[10,4],[12,2],[12,4]]
  };

  function trackIndex(color, progress) {
    if (progress < 0 || progress > 50) return -1;
    return (START[color] + progress) % 52;
  }
  function cellOf(color, progress, pieceIdx) {
    if (progress < 0) return BASE_SLOTS[color][pieceIdx || 0];
    if (progress <= 50) return TRACK[trackIndex(color, progress)];
    if (progress <= 55) return HOME[color][progress - 51];
    return [7, 7]; // centro
  }
  function isSafeTrack(idx) { return SAFE.indexOf(idx) >= 0; }

  // players: [{color, name, charId, type:'human'|'bot'|'online', userId?}]
  function createGame(players) {
    return {
      players: players.map(function (p) {
        return { color: p.color, name: p.name, charId: p.charId, type: p.type,
                 userId: p.userId || null, team: (p.team === undefined ? null : p.team),
                 pieces: [-1, -1, -1, -1], finished: 0 };
      }),
      teamMode: players.some(function (p) { return p.team !== undefined && p.team !== null; }),
      winningTeam: null,
      turn: 0, dice: 0, phase: 'roll', // roll | move | over
      consecutiveSix: 0, winner: -1, ranking: [], lastEvent: null, moveCount: 0
    };
  }
  function current(state) { return state.players[state.turn]; }

  function legalMoves(state, dice) {
    var p = current(state), out = [];
    for (var i = 0; i < 4; i++) {
      var prog = p.pieces[i];
      if (prog >= FINISH) continue;
      if (prog < 0) { if (dice === 6) out.push(i); continue; }
      if (prog + dice <= FINISH) out.push(i);
    }
    return out;
  }

  // Rola o dado (valor injetável p/ teste/online). Retorna evento.
  function roll(state, value) {
    if (state.phase !== 'roll') return { type: 'invalid' };
    var dice = value || (1 + Math.floor(Math.random() * 6));
    state.dice = dice;
    if (dice === 6) state.consecutiveSix++; else state.consecutiveSix = 0;
    if (state.consecutiveSix >= 3) {
      state.consecutiveSix = 0;
      var ev = { type: 'three-six', dice: dice, player: state.turn };
      nextTurn(state);
      state.lastEvent = ev;
      return ev;
    }
    var moves = legalMoves(state, dice);
    if (!moves.length) {
      var ev2 = { type: 'no-move', dice: dice, player: state.turn };
      nextTurn(state);
      state.lastEvent = ev2;
      return ev2;
    }
    state.phase = 'move';
    var ev3 = { type: 'rolled', dice: dice, player: state.turn, moves: moves };
    state.lastEvent = ev3;
    return ev3;
  }

  function isDone(p) { return p.pieces.every(function (x) { return x >= FINISH; }); }
  function nextTurn(state) {
    state.phase = 'roll';
    state.dice = 0;
    // no modo equipe, quem já levou as 4 peças passa a vez pro parceiro continuar
    for (var k = 0; k < state.players.length; k++) {
      state.turn = (state.turn + 1) % state.players.length;
      if (!state.teamMode || !isDone(state.players[state.turn])) break;
    }
  }

  // Move a peça pieceIdx do jogador da vez com state.dice. Retorna evento detalhado.
  function applyMove(state, pieceIdx) {
    if (state.phase !== 'move') return { type: 'invalid' };
    var p = current(state);
    if (legalMoves(state, state.dice).indexOf(pieceIdx) < 0) return { type: 'invalid' };
    var from = p.pieces[pieceIdx];
    var to = from < 0 ? 0 : from + state.dice;
    var path = [];
    if (from < 0) path = [0];
    else for (var s = from + 1; s <= to; s++) path.push(s);
    p.pieces[pieceIdx] = to;
    state.moveCount++;

    var captured = [];
    var idx = trackIndex(p.color, to);
    if (idx >= 0 && !isSafeTrack(idx)) {
      state.players.forEach(function (op, oi) {
        if (oi === state.turn) return;
        if (state.teamMode && op.team !== null && op.team === p.team) return; // parceiro não captura parceiro
        op.pieces.forEach(function (prog, pi) {
          if (prog >= 0 && prog <= 50 && trackIndex(op.color, prog) === idx) {
            op.pieces[pi] = -1;
            captured.push({ player: oi, piece: pi, color: op.color });
          }
        });
      });
    }
    var finishedPiece = to === FINISH;
    if (finishedPiece) p.finished = p.pieces.filter(function (x) { return x >= FINISH; }).length;

    var ev = { type: 'moved', player: state.turn, piece: pieceIdx, from: from, to: to,
               path: path, dice: state.dice, captured: captured,
               finishedPiece: finishedPiece, extraTurn: false, winner: -1 };

    if (p.pieces.every(function (x) { return x >= FINISH; })) {
      ev.finishedPlayer = true;
      if (state.teamMode) {
        var teamDone = state.players.filter(function (x) { return x.team === p.team; })
          .every(isDone);
        if (!teamDone) { // parceiro ainda joga: passa a vez (sem turno extra)
          state.consecutiveSix = 0;
          nextTurn(state);
          state.lastEvent = ev;
          return ev;
        }
        state.winningTeam = p.team;
      }
      state.phase = 'over';
      state.winner = state.turn;
      ev.winner = state.turn;
      ev.winningTeam = state.winningTeam;
      state.ranking = computeRanking(state);
      state.lastEvent = ev;
      return ev;
    }
    if (state.dice === 6 || captured.length || finishedPiece) {
      ev.extraTurn = true;
      state.phase = 'roll';
      state.dice = 0;
    } else {
      state.consecutiveSix = 0;
      nextTurn(state);
    }
    state.lastEvent = ev;
    return ev;
  }

  function scoreOf(p) {
    return p.pieces.reduce(function (a, x) { return a + (x < 0 ? 0 : x + 1); }, 0);
  }
  function computeRanking(state) {
    return state.players.map(function (p, i) { return i; }).sort(function (a, b) {
      if (state.teamMode && state.winningTeam !== null) {
        var ta = state.players[a].team === state.winningTeam ? 0 : 1;
        var tb = state.players[b].team === state.winningTeam ? 0 : 1;
        if (ta !== tb) return ta - tb;
      }
      if (a === state.winner) return -1;
      if (b === state.winner) return 1;
      var pa = state.players[a], pb = state.players[b];
      var fa = pa.pieces.filter(function (x) { return x >= FINISH; }).length;
      var fb = pb.pieces.filter(function (x) { return x >= FINISH; }).length;
      if (fb !== fa) return fb - fa;
      return scoreOf(pb) - scoreOf(pa);
    });
  }

  // IA do computador: pontua cada movimento legal e escolhe o melhor.
  function botChoose(state, rng) {
    rng = rng || Math.random;
    var moves = legalMoves(state, state.dice);
    if (!moves.length) return -1;
    var p = current(state);
    var best = moves[0], bestScore = -Infinity;
    moves.forEach(function (i) {
      var from = p.pieces[i];
      var to = from < 0 ? 0 : from + state.dice;
      var s = rng() * 4;
      if (from < 0) s += 60;                       // sair da base
      if (to === FINISH) s += 90;                  // chegar
      if (to >= 51 && to < FINISH) s += 35;        // entrar na reta final
      var idx = trackIndex(p.color, to);
      if (idx >= 0) {
        if (isSafeTrack(idx)) s += 28;             // casa segura
        state.players.forEach(function (op, oi) {  // capturar
          if (oi === state.turn) return;
          op.pieces.forEach(function (prog) {
            if (prog >= 0 && prog <= 50 && trackIndex(op.color, prog) === idx && !isSafeTrack(idx)) s += 80;
          });
        });
        // perigo: adversário até 6 casas atrás da casa de destino
        state.players.forEach(function (op, oi) {
          if (oi === state.turn) return;
          op.pieces.forEach(function (prog) {
            if (prog < 0 || prog > 50) return;
            var oi2 = trackIndex(op.color, prog);
            var dist = (idx - oi2 + 52) % 52;
            if (dist >= 1 && dist <= 6 && !isSafeTrack(idx)) s -= 22;
          });
        });
      }
      // sair de perigo atual
      var curIdx = trackIndex(p.color, from);
      if (curIdx >= 0 && !isSafeTrack(curIdx)) {
        state.players.forEach(function (op, oi) {
          if (oi === state.turn) return;
          op.pieces.forEach(function (prog) {
            if (prog < 0 || prog > 50) return;
            var dist = (curIdx - trackIndex(op.color, prog) + 52) % 52;
            if (dist >= 1 && dist <= 6) s += 18;
          });
        });
      }
      s += to * 0.35;                              // avançar a mais adiantada
      if (s > bestScore) { bestScore = s; best = i; }
    });
    return best;
  }

  return { COLORS: COLORS, START: START, SAFE: SAFE, FINISH: FINISH, TRACK: TRACK,
           HOME: HOME, BASE_SLOTS: BASE_SLOTS, trackIndex: trackIndex, cellOf: cellOf,
           isSafeTrack: isSafeTrack, createGame: createGame, current: current,
           legalMoves: legalMoves, roll: roll, applyMove: applyMove,
           botChoose: botChoose, computeRanking: computeRanking, scoreOf: scoreOf, isDone: isDone };
});
