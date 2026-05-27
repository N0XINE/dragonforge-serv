import { WebSocketServer } from 'ws'
import { readFileSync, writeFileSync, mkdirSync, existsSync } from 'fs'
import { join, dirname } from 'path'
import { fileURLToPath } from 'url'

const PORT = 8080
const wss  = new WebSocketServer({ port: PORT })
wss.on('error', (err) => {
  if (err.code === 'EADDRINUSE') {
    console.error(`\n❌ Port ${PORT} déjà utilisé — fermez l'autre instance puis relancez.\n`)
    process.exit(1)
  } else throw err
})

/** Salles actives en mémoire (reconstituées depuis le disque au besoin). */
const rooms = new Map()

// ── Persistance ────────────────────────────────────────────────
const __dirname = dirname(fileURLToPath(import.meta.url))
const DATA_DIR  = join(__dirname, 'data')
if (!existsSync(DATA_DIR)) mkdirSync(DATA_DIR, { recursive: true })

function safeName(str) {
  return (str || 'x').toLowerCase().replace(/[^a-z0-9_-]/g, '').slice(0, 40) || 'x'
}

// Fichier DM : entités + items
function dmFile(pseudo)   { return join(DATA_DIR, `dm_${safeName(pseudo)}.json`) }
function loadDmData(pseudo) {
  try { return JSON.parse(readFileSync(dmFile(pseudo), 'utf8')) }
  catch { return { entities: {}, items: {} } }
}
function saveDmData(pseudo, room) {
  try { writeFileSync(dmFile(pseudo), JSON.stringify({ entities: room.entities, items: room.items }, null, 2)) }
  catch (e) { console.error('saveDmData:', e.message) }
}

// Fichier joueur : personnage (survit à tout)
function playerFile(name) { return join(DATA_DIR, `player_${safeName(name)}.json`) }
function loadPlayerData(name) {
  try { return JSON.parse(readFileSync(playerFile(name), 'utf8')) }
  catch { return null }
}
function savePlayerData(name, character) {
  try { writeFileSync(playerFile(name), JSON.stringify({ character }, null, 2)) }
  catch (e) { console.error('savePlayerData:', e.message) }
}

// Fichier salle : état complet (grille, joueurs, tours…)
function roomFile(id) { return join(DATA_DIR, `room_${safeName(id)}.json`) }
function saveRoomState(room) {
  const data = {
    id: room.id, dmPseudo: room.dmPseudo,
    entities: room.entities, items: room.items,
    grid: room.grid, mapImageUrl: room.mapImageUrl,
    turnOrder: room.turnOrder, turnIndex: room.turnIndex,
    // Joueurs sans référence socket
    players: Object.fromEntries(
      Object.entries(room.players).map(([id, p]) => [id, {
        name: p.name, character: p.character, approved: p.approved
      }])
    )
  }
  try { writeFileSync(roomFile(room.id), JSON.stringify(data, null, 2)) }
  catch (e) { console.error('saveRoomState:', e.message) }
}
function loadRoomState(id) {
  try { return JSON.parse(readFileSync(roomFile(id), 'utf8')) }
  catch { return null }
}

// ── Utilitaires ────────────────────────────────────────────────
function genId(len = 6) { return Math.random().toString(36).slice(2, 2 + len).toUpperCase() }
function genGrid(w, h)  { return { width: w, height: h, obstacles: [], positions: {}, entityTokens: {} } }

/**
 * ID stable pour un joueur — basé sur son pseudo, pas sur la socket.
 * Permet la reconnexion au même "slot" dans la salle.
 */
function stablePlayerId(name) {
  return 'p_' + safeName(name).slice(0, 24)
}

function broadcast(room, msg, excludeWs = null) {
  const raw = JSON.stringify(msg)
  for (const { socket } of room.sockets.values())
    if (socket !== excludeWs && socket.readyState === 1) socket.send(raw)
}
function broadcastAll(room, msg) { broadcast(room, msg) }
function send(ws, type, payload) {
  if (ws.readyState === 1) ws.send(JSON.stringify({ type, payload }))
}

function turnKey(room) {
  if (room.turnIndex < 0 || !room.turnOrder.length) return null
  return room.turnOrder[room.turnIndex] ?? null
}
function resetTurnAction(room) {
  room.turnAction = { hasAttacked: false, hasMoved: false }
}

function snapshot(room, myId) {
  return {
    roomId: room.id, myPlayerId: myId, isDM: myId === 'dm',
    players: Object.fromEntries(
      Object.entries(room.players).map(([id, p]) => [id, { id, name: p.name, character: p.character, approved: p.approved }])
    ),
    entities: room.entities, grid: room.grid,
    turnOrder: room.turnOrder, turnIndex: room.turnIndex,
    currentTurnKey: turnKey(room), items: room.items,
    mapImageUrl: room.mapImageUrl || '', diceHistory: room.diceHistory,
    turnAction: room.turnAction
  }
}

// ── Connexion ──────────────────────────────────────────────────
wss.on('connection', (ws) => {
  const sid = genId(8)
  let room  = null
  let myId  = null

  ws.on('message', (raw) => {
    let msg; try { msg = JSON.parse(raw) } catch { return }
    const { type, payload: p } = msg

    // ── create-room ──────────────────────────────────────────────
    if (type === 'create-room') {
      const id     = genId()
      const pseudo = p.dmPseudo || 'anonymous'
      const dmData = loadDmData(pseudo)
      room = {
        id, dmPseudo: pseudo, dmSocket: ws,
        players: {}, entities: dmData.entities || {}, items: dmData.items || {},
        sockets: new Map([[sid, { socket: ws }]]),
        grid: genGrid(p.gridWidth || 10, p.gridHeight || 8),
        mapImageUrl: '', turnOrder: [], turnIndex: -1, diceHistory: [],
        turnAction: { hasAttacked: false, hasMoved: false }
      }
      rooms.set(id, room)
      myId = 'dm'
      saveRoomState(room)
      send(ws, 'room-created', {
        roomId: id, myPlayerId: 'dm', isDM: true,
        grid: room.grid, entities: room.entities, items: room.items,
        mapImageUrl: room.mapImageUrl, players: {}, turnOrder: [], turnIndex: -1,
        currentTurnKey: null, diceHistory: []
      })
      console.info(`[Room] Créée : ${id} (DM: ${pseudo})`)
      return
    }

    // ── rejoin-room (DM qui revient dans une salle existante) ────
    if (type === 'rejoin-room') {
      const roomId = (p.roomId || '').toUpperCase()
      let r = rooms.get(roomId)

      if (!r) {
        // Charger depuis le disque si la salle n'est plus en mémoire
        const saved = loadRoomState(roomId)
        if (!saved) { send(ws, 'error', { message: `Salle "${roomId}" introuvable.` }); return }
        r = {
          ...saved,
          dmSocket: null,
          sockets: new Map(),
          diceHistory: [],
          turnAction: { hasAttacked: false, hasMoved: false }
        }
        rooms.set(roomId, r)
        console.info(`[Room] Restaurée depuis le disque : ${roomId}`)
      }

      room = r
      room.dmSocket = ws
      room.sockets.set(sid, { socket: ws })
      myId = 'dm'
      send(ws, 'room-joined', snapshot(room, myId))
      console.info(`[Auth] DM reconnecté à la salle ${roomId}`)
      return
    }

    // ── join-room ────────────────────────────────────────────────
    if (type === 'join-room') {
      const roomId = (p.roomId || '').toUpperCase()
      let r = rooms.get(roomId)

      // La salle n'est pas en mémoire → essayer le disque
      if (!r) {
        const saved = loadRoomState(roomId)
        if (!saved) { send(ws, 'error', { message: `Salle "${roomId}" introuvable.` }); return }
        r = {
          ...saved,
          dmSocket: null,
          sockets: new Map(),
          diceHistory: [],
          turnAction: { hasAttacked: false, hasMoved: false }
        }
        rooms.set(roomId, r)
        console.info(`[Room] Restaurée depuis le disque : ${roomId}`)
      }

      room = r
      const pid = stablePlayerId(p.playerName)
      myId = pid

      // Charger la fiche depuis le disque
      const savedChar = loadPlayerData(p.playerName)
      const existing  = room.players[pid]

      if (existing) {
        // ── Reconnexion ──────────────────────────────────────────
        // Mettre à jour la fiche depuis le disque, conserver approved
        if (savedChar?.character) existing.character = savedChar.character
        console.info(`[Join] ${p.playerName} reconnecté (${pid}) → salle ${room.id}`)
      } else {
        // ── Nouveau joueur ───────────────────────────────────────
        room.players[pid] = {
          name:      p.playerName,
          character: savedChar?.character || null,
          approved:  false,
        }
        console.info(`[Join] ${p.playerName} rejoint (${pid}) → salle ${room.id}`)
      }

      room.sockets.set(sid, { socket: ws })
      send(ws, 'room-joined', snapshot(room, myId))
      // Notifier les autres avec l'état réel (approved inclus)
      broadcast(room, { type: 'player-joined', payload: {
        playerId: myId,
        name:     room.players[myId].name,
        character: room.players[myId].character,
        approved:  room.players[myId].approved,
      }}, ws)
      return
    }

    if (!room) return

    switch (type) {

      // ── Joueurs ───────────────────────────────────────────────
      case 'submit-character': {
        if (!room.players[myId]) break
        room.players[myId].character = p.character
        room.players[myId].approved  = false
        savePlayerData(room.players[myId].name, p.character)
        saveRoomState(room)
        broadcastAll(room, { type: 'character-submitted', payload: {
          playerId: myId, name: room.players[myId].name, character: p.character
        }})
        break
      }
      case 'approve-character': {
        if (ws !== room.dmSocket || !room.players[p.playerId]) break
        room.players[p.playerId].approved = true
        saveRoomState(room)
        broadcastAll(room, { type: 'character-approved', payload: { playerId: p.playerId } })
        break
      }
      case 'reject-character': {
        if (ws !== room.dmSocket || !room.players[p.playerId]) break
        room.players[p.playerId].character = null
        room.players[p.playerId].approved  = false
        saveRoomState(room)
        broadcastAll(room, { type: 'character-rejected', payload: { playerId: p.playerId } })
        break
      }
      case 'update-hp': {
        if (ws !== room.dmSocket) break
        const hpPlayer = room.players[p.playerId]
        if (hpPlayer?.character) {
          hpPlayer.character.hp = p.hp
          savePlayerData(hpPlayer.name, hpPlayer.character)
        }
        broadcastAll(room, { type: 'hp-updated', payload: { playerId: p.playerId, hp: p.hp } })
        break
      }

      // ── Dés ───────────────────────────────────────────────────
      case 'roll-dice': {
        const pl = room.players[myId]
        const entry = {
          playerId: myId,
          characterName: myId === 'dm' ? 'DM' : (pl?.character?.name || pl?.name || '?'),
          die: p.die, result: p.result, timestamp: Date.now()
        }
        room.diceHistory.unshift(entry)
        if (room.diceHistory.length > 50) room.diceHistory.pop()
        broadcastAll(room, { type: 'dice-rolled', payload: entry })
        break
      }

      // ── Grille ────────────────────────────────────────────────
      case 'player-move': {
        const curKey = turnKey(room)
        if (curKey !== `player:${myId}`) break
        if (!room.players[myId]?.approved) break
        if (room.turnAction.hasMoved) { send(ws, 'error', { message: 'Vous avez déjà bougé ce tour.' }); break }
        const from = room.grid.positions[myId] ?? null
        if (from) {
          const spd  = room.players[myId]?.character?.speed ?? 6
          const dist = Math.abs(p.to[0] - from[0]) + Math.abs(p.to[1] - from[1])
          if (dist > spd) { send(ws, 'error', { message: `Déplacement trop loin (max ${spd} cases).` }); break }
        }
        const destKey = `${p.to[0]},${p.to[1]}`
        if (room.grid.entityTokens[destKey]) { send(ws, 'error', { message: 'Case occupée.' }); break }
        if (room.grid.obstacles.some(([r,c]) => r === p.to[0] && c === p.to[1])) { send(ws, 'error', { message: 'Case bloquée.' }); break }
        room.grid.positions[myId] = p.to
        room.turnAction.hasMoved  = true
        broadcastAll(room, { type: 'player-moved',        payload: { playerId: myId, from, to: p.to } })
        broadcastAll(room, { type: 'turn-action-updated', payload: { ...room.turnAction } })
        break
      }

      case 'entity-move': {
        if (ws !== room.dmSocket) break
        const curKey = turnKey(room)
        if (curKey !== `entity:${p.entityId}`) break
        if (room.turnAction.hasMoved) { send(ws, 'error', { message: 'Créature a déjà bougé.' }); break }
        let fromKey = null, fromPos = null
        for (const [k, tok] of Object.entries(room.grid.entityTokens)) {
          if (tok.entityId === p.entityId) { fromKey = k; fromPos = k.split(',').map(Number); break }
        }
        if (!fromKey) break
        const ent  = room.entities[p.entityId]
        const spd  = ent?.speed ?? 6
        const dist = Math.abs(p.to[0] - fromPos[0]) + Math.abs(p.to[1] - fromPos[1])
        if (dist > spd) { send(ws, 'error', { message: `Trop loin (max ${spd} cases).` }); break }
        const toKey = `${p.to[0]},${p.to[1]}`
        if (room.grid.entityTokens[toKey]) { send(ws, 'error', { message: 'Case occupée.' }); break }
        if (Object.values(room.grid.positions).some(([r,c]) => r === p.to[0] && c === p.to[1])) { send(ws, 'error', { message: 'Case occupée par un joueur.' }); break }
        if (room.grid.obstacles.some(([r,c]) => r === p.to[0] && c === p.to[1])) { send(ws, 'error', { message: 'Case bloquée.' }); break }
        if (p.to[0] < 0 || p.to[0] >= room.grid.height || p.to[1] < 0 || p.to[1] >= room.grid.width) break
        const token = room.grid.entityTokens[fromKey]
        delete room.grid.entityTokens[fromKey]
        room.grid.entityTokens[toKey] = token
        room.turnAction.hasMoved = true
        broadcastAll(room, { type: 'entity-token-removed', payload: { pos: fromPos } })
        broadcastAll(room, { type: 'entity-token-placed',  payload: { pos: p.to, token } })
        broadcastAll(room, { type: 'turn-action-updated',  payload: { ...room.turnAction } })
        break
      }

      case 'place-player': {
        if (ws !== room.dmSocket) break
        room.grid.positions[p.playerId] = p.pos
        saveRoomState(room)
        broadcastAll(room, { type: 'player-placed', payload: { playerId: p.playerId, pos: p.pos } })
        break
      }
      case 'toggle-obstacle': {
        if (ws !== room.dmSocket) break
        const idx = room.grid.obstacles.findIndex(([r, c]) => r === p.pos[0] && c === p.pos[1])
        let isObstacle
        if (idx >= 0) { room.grid.obstacles.splice(idx, 1); isObstacle = false }
        else          { room.grid.obstacles.push(p.pos);    isObstacle = true }
        saveRoomState(room)
        broadcastAll(room, { type: 'obstacle-toggled', payload: { pos: p.pos, isObstacle } })
        break
      }
      case 'set-grid-size': {
        if (ws !== room.dmSocket) break
        const { width: w, height: h } = p
        room.grid.width = w; room.grid.height = h
        room.grid.obstacles = room.grid.obstacles.filter(([r,c]) => r < h && c < w)
        for (const [pid, pos] of Object.entries(room.grid.positions))
          if (pos[0] >= h || pos[1] >= w) delete room.grid.positions[pid]
        for (const key of Object.keys(room.grid.entityTokens)) {
          const [r, c] = key.split(',').map(Number)
          if (r >= h || c >= w) delete room.grid.entityTokens[key]
        }
        saveRoomState(room)
        broadcastAll(room, { type: 'grid-resized', payload: {
          width: w, height: h, obstacles: room.grid.obstacles,
          positions: room.grid.positions, entityTokens: room.grid.entityTokens
        }})
        break
      }

      // ── Tours ──────────────────────────────────────────────────
      case 'set-turn-order': {
        if (ws !== room.dmSocket) break
        room.turnOrder = p.order; room.turnIndex = -1
        resetTurnAction(room)
        broadcastAll(room, { type: 'turn-order-set', payload: { order: room.turnOrder } })
        broadcastAll(room, { type: 'turn-changed',   payload: { currentTurnKey: null, turnIndex: -1, turnAction: room.turnAction } })
        break
      }
      case 'start-turns': {
        if (ws !== room.dmSocket || !room.turnOrder.length) break
        room.turnIndex = 0; resetTurnAction(room)
        broadcastAll(room, { type: 'turn-changed', payload: {
          currentTurnKey: turnKey(room), turnIndex: room.turnIndex, turnAction: room.turnAction
        }})
        break
      }
      case 'end-turn': {
        const curKey = turnKey(room)
        if (!curKey) break
        if (curKey.startsWith('player:')) {
          if (myId !== curKey.replace('player:', '') && ws !== room.dmSocket) break
        } else {
          if (ws !== room.dmSocket) break
        }
        room.turnIndex = (room.turnIndex + 1) % room.turnOrder.length
        resetTurnAction(room)
        broadcastAll(room, { type: 'turn-changed', payload: {
          currentTurnKey: turnKey(room), turnIndex: room.turnIndex, turnAction: room.turnAction
        }})
        break
      }
      case 'stop-turns': {
        if (ws !== room.dmSocket) break
        room.turnIndex = -1; resetTurnAction(room)
        broadcastAll(room, { type: 'turn-changed', payload: { currentTurnKey: null, turnIndex: -1, turnAction: room.turnAction } })
        break
      }

      // ── Map image ─────────────────────────────────────────────
      case 'set-map-image': {
        if (ws !== room.dmSocket) break
        room.mapImageUrl = p.url || ''
        saveRoomState(room)
        broadcastAll(room, { type: 'map-image-set', payload: { url: room.mapImageUrl } })
        break
      }

      // ── Items DM ──────────────────────────────────────────────
      case 'create-item': {
        if (ws !== room.dmSocket) break
        const item = { ...p.item, id: genId(8) }
        room.items[item.id] = item
        saveDmData(room.dmPseudo, room)
        broadcastAll(room, { type: 'item-created', payload: { item } })
        break
      }
      case 'update-item': {
        if (ws !== room.dmSocket || !room.items[p.item.id]) break
        room.items[p.item.id] = { ...room.items[p.item.id], ...p.item }
        saveDmData(room.dmPseudo, room)
        broadcastAll(room, { type: 'item-updated', payload: { item: room.items[p.item.id] } })
        break
      }
      case 'delete-item': {
        if (ws !== room.dmSocket) break
        delete room.items[p.itemId]
        saveDmData(room.dmPseudo, room)
        broadcastAll(room, { type: 'item-deleted', payload: { itemId: p.itemId } })
        break
      }

      // ── Inventaire / Spells joueur ────────────────────────────
      case 'update-character-field': {
        const player = room.players[myId]
        if (!player?.character) break
        const allowed = ['imageUrl', 'spells', 'inventory', 'notes']
        for (const [key, val] of Object.entries(p.fields || {}))
          if (allowed.includes(key)) player.character[key] = val
        savePlayerData(player.name, player.character)
        broadcastAll(room, { type: 'character-updated', payload: { playerId: myId, character: player.character } })
        break
      }
      case 'dm-update-character': {
        if (ws !== room.dmSocket) break
        const dmEditPlayer = room.players[p.playerId]
        if (!dmEditPlayer) break
        dmEditPlayer.character = p.character
        savePlayerData(dmEditPlayer.name, p.character)
        broadcastAll(room, { type: 'character-updated', payload: { playerId: p.playerId, character: p.character } })
        break
      }
      case 'give-item': {
        if (ws !== room.dmSocket) break
        const pl   = room.players[p.playerId]
        const tmpl = room.items[p.itemId]
        if (!pl?.character || !tmpl) break
        if (!pl.character.inventory) pl.character.inventory = []
        pl.character.inventory.push({ ...tmpl, instanceId: genId(8) })
        savePlayerData(pl.name, pl.character)
        broadcastAll(room, { type: 'character-updated', payload: { playerId: p.playerId, character: pl.character } })
        break
      }

      // ── Combat ────────────────────────────────────────────────
      case 'attack-roll': {
        const combatKey = turnKey(room)
        if (combatKey && room.turnAction.hasAttacked) {
          send(ws, 'error', { message: 'Vous avez déjà attaqué ce tour.' }); break
        }
        const { hit, heal, damage, targetType, targetPlayerId, targetPos } = p
        if (hit && damage > 0) {
          if (heal) {
            if (targetType === 'player') {
              const pl = room.players[targetPlayerId]
              if (pl?.character) {
                pl.character.hp = Math.min(pl.character.maxHp, (pl.character.hp || 0) + damage)
                savePlayerData(pl.name, pl.character)
                broadcastAll(room, { type: 'hp-updated', payload: { playerId: targetPlayerId, hp: pl.character.hp } })
              }
            }
          } else {
            if (targetType === 'player') {
              const pl = room.players[targetPlayerId]
              if (pl?.character) {
                pl.character.hp = Math.max(0, (pl.character.hp || 0) - damage)
                savePlayerData(pl.name, pl.character)
                broadcastAll(room, { type: 'hp-updated', payload: { playerId: targetPlayerId, hp: pl.character.hp } })
              }
            } else if (targetType === 'entity' && targetPos) {
              const key   = `${targetPos[0]},${targetPos[1]}`
              const token = room.grid.entityTokens[key]
              if (token) {
                const ent   = room.entities[token.entityId]
                const curHp = token.hp ?? ent?.maxHp ?? 0
                token.hp    = Math.max(0, curHp - damage)
                broadcastAll(room, { type: 'token-hp-updated', payload: { pos: targetPos, hp: token.hp } })
              }
            }
          }
        }
        if (combatKey) {
          room.turnAction.hasAttacked = true
          broadcastAll(room, { type: 'turn-action-updated', payload: { ...room.turnAction } })
        }
        broadcastAll(room, { type: 'attack-rolled', payload: p })
        break
      }

      // ── Entités ───────────────────────────────────────────────
      case 'create-entity': {
        if (ws !== room.dmSocket) break
        const entity = { ...p.entity, id: genId(8) }
        room.entities[entity.id] = entity
        saveDmData(room.dmPseudo, room)
        broadcastAll(room, { type: 'entity-created', payload: { entity } })
        break
      }
      case 'update-entity': {
        if (ws !== room.dmSocket || !room.entities[p.entity.id]) break
        room.entities[p.entity.id] = { ...room.entities[p.entity.id], ...p.entity }
        saveDmData(room.dmPseudo, room)
        broadcastAll(room, { type: 'entity-updated', payload: { entity: room.entities[p.entity.id] } })
        break
      }
      case 'delete-entity': {
        if (ws !== room.dmSocket) break
        delete room.entities[p.entityId]
        for (const [key, token] of Object.entries(room.grid.entityTokens))
          if (token.entityId === p.entityId) delete room.grid.entityTokens[key]
        room.turnOrder = room.turnOrder.filter(k => k !== `entity:${p.entityId}`)
        saveDmData(room.dmPseudo, room)
        broadcastAll(room, { type: 'entity-deleted', payload: { entityId: p.entityId } })
        break
      }
      case 'place-entity-token': {
        if (ws !== room.dmSocket || !room.entities[p.entityId]) break
        const key = `${p.pos[0]},${p.pos[1]}`
        const ent = room.entities[p.entityId]
        room.grid.entityTokens[key] = { entityId: p.entityId, hp: ent.maxHp ?? ent.hp ?? null }
        saveRoomState(room)
        broadcastAll(room, { type: 'entity-token-placed', payload: { pos: p.pos, token: room.grid.entityTokens[key] } })
        break
      }
      case 'remove-entity-token': {
        if (ws !== room.dmSocket) break
        const key = `${p.pos[0]},${p.pos[1]}`
        delete room.grid.entityTokens[key]
        saveRoomState(room)
        broadcastAll(room, { type: 'entity-token-removed', payload: { pos: p.pos } })
        break
      }
      case 'update-token-hp': {
        if (ws !== room.dmSocket) break
        const key = `${p.pos[0]},${p.pos[1]}`
        if (room.grid.entityTokens[key]) {
          room.grid.entityTokens[key].hp = p.hp
          broadcastAll(room, { type: 'token-hp-updated', payload: { pos: p.pos, hp: p.hp } })
        }
        break
      }
    }
  })

  ws.on('close', () => {
    if (!room) return
    room.sockets.delete(sid)

    if (myId === 'dm') {
      room.dmSocket = null
      saveRoomState(room)   // Sauvegarder l'état quand le DM part
      console.info(`[DC] DM quitté — salle ${room.id} sauvegardée`)

    } else if (myId && room.players[myId]) {
      const name = room.players[myId].name
      // ── Déconnexion douce ──────────────────────────────────────
      // On NE supprime PAS le joueur : sa position, sa fiche et son statut
      // approved sont conservés. Il pourra revenir avec le même pseudo.
      broadcast(room, { type: 'player-left', payload: { playerId: myId, name } })
      console.info(`[DC] ${name} (${myId}) quitté — données conservées pour reconnexion`)
    }
  })
})

console.log(`🎲 D&D Server V4 → ws://localhost:${PORT}`)
