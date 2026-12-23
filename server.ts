import express from 'express';
import http from 'http';
import os from 'os';
import path from 'path';
import { fileURLToPath } from 'url';
import { WebSocketServer, WebSocket } from 'ws';
import { createServer as createViteServer } from 'vite';
import {
  ALL_MAPS,
  ClientMessage,
  GameMode,
  HardpointZone,
  KillFeedEntry,
  MAX_HP,
  MAX_SHIELD,
  MapId,
  MatchSummary,
  PLAYER_CROUCH_EYE_HEIGHT,
  PLAYER_CROUCH_HEIGHT,
  PLAYER_EYE_HEIGHT,
  PLAYER_HEIGHT,
  PLAYER_RADIUS,
  RoomFormat,
  RoomSettings,
  RoomState,
  RoomSummary,
  SUPPLY_WEAPONS,
  SafeZoneState,
  ServerMessage,
  SupplyDropItem,
  SupplyDropType,
  TeamId,
  Vec3,
  WEAPONS,
  WeaponId,
} from './src/shared/types.ts';
import {
  collidesWithMap,
  findRandomOpenDropPoint,
  findSafeSpawnPoint,
  generateVoxelMap,
  rayIntersectAABB,
  raycastVoxelMap,
} from './src/shared/voxelMap.ts';
import {
  CoopHostCallbacks,
  CoopRoomLike,
  CoopRuntime,
  ServerPlayer,
  createInitialCoopRuntime,
  processCoopShot,
  serializeCoopState,
  stepCoopAllyBot,
  stepCoopRoom,
} from './src/server/coopManager.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT || 3000);

interface ServerRoom extends CoopRoomLike {
  matchId: string;
  lastTickAt: number;
  lastBroadcastAt: number;
  alphaScore: number;
  bravoScore: number;
  scoreLimit: number;
  overdriveActive: boolean;
  overdriveTriggered: boolean;
  voteCandidates: MapId[];
  mapVotes: Map<string, MapId>;
  supplies: SupplyDropItem[];
  supplyCooldown: number;
  hardpoint?: HardpointZone;
  hardpointIndex: number;
  hardpointTick: number;
  safeZone?: SafeZoneState;
  safeZoneDamageTick: number;
  matchSummary?: MatchSummary;
  coop?: CoopRuntime;
}

interface ClientConn {
  id: string;
  ws: WebSocket;
  roomCode: string | null;
  sessionToken: string | null;
  isAlive: boolean;
}

interface PendingReconnect {
  roomCode: string;
  playerId: string;
  disconnectedAt: number;
  timer: ReturnType<typeof setTimeout>;
}

const rooms = new Map<string, ServerRoom>();
const clients = new Map<string, ClientConn>();
const pendingReconnects = new Map<string, PendingReconnect>();
const RECONNECT_GRACE_MS = 20_000;

function makeId(prefix = ''): string {
  return `${prefix}${Math.random().toString(36).slice(2, 10)}`;
}

function makeRoomCode(): string {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  do {
    code = '';
    for (let i = 0; i < 6; i++) {
      code += chars[Math.floor(Math.random() * chars.length)];
    }
  } while (rooms.has(code));
  return code;
}

function pickVoteCandidates(current?: MapId): MapId[] {
  const pool = [...ALL_MAPS];
  for (let i = pool.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [pool[i], pool[j]] = [pool[j], pool[i]];
  }
  const picks = pool.slice(0, 3);
  if (current && !picks.includes(current)) {
    picks[0] = current;
  }
  return picks;
}

function sendTo(ws: WebSocket, msg: ServerMessage): void {
  try {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(msg));
    }
  } catch (err) {
    console.warn('[ws] sendTo failed:', (err as Error)?.message ?? err);
  }
}

function serializeRoom(room: ServerRoom): RoomState {
  const votesObj: Record<string, MapId> = {};
  for (const [pid, mid] of room.mapVotes.entries()) {
    votesObj[pid] = mid;
  }
  return {
    code: room.code,
    matchId: room.matchId,
    name: room.name,
    hostId: room.hostId,
    status: room.status,
    countdownSec: Math.ceil(room.countdownSec),
    roundTimeLeft: Math.max(0, Math.ceil(room.roundTimeLeft)),
    roundNumber: room.roundNumber,
    settings: { ...room.settings },
    players: Array.from(room.players.values()).map((p) => ({
      id: p.id,
      name: p.name,
      isBot: p.isBot,
      team: p.team,
      hp: p.hp,
      maxHp: p.maxHp,
      shield: p.shield,
      maxShield: p.maxShield,
      alive: p.alive,
      downed: p.downed,
      downedTimeLeft: Math.max(0, Math.ceil(p.downedTimeLeft)),
      reviveProgress: p.reviveProgress,
      revivingTargetId: p.revivingTargetId,
      x: p.x,
      y: p.y,
      z: p.z,
      yaw: p.yaw,
      pitch: p.pitch,
      crouching: p.crouching,
      sprinting: p.sprinting,
      weaponId: p.weaponId,
      kills: p.kills,
      deaths: p.deaths,
      headshots: p.headshots,
      wins: p.wins,
      damageDealt: p.damageDealt,
      captures: p.captures,
      skinVariant: p.skinVariant,
      respawnIn: p.respawnTimer && p.respawnTimer > 0 ? Math.ceil(p.respawnTimer) : 0,
      connected: p.isBot ? true : p.connected !== false,
      spawnProtected: Boolean(p.spawnProtectedUntil && p.spawnProtectedUntil > Date.now()),
    })),
    alphaScore: room.alphaScore,
    bravoScore: room.bravoScore,
    scoreLimit: room.scoreLimit,
    overdriveActive: room.overdriveActive,
    voteCandidates: [...room.voteCandidates],
    mapVotes: votesObj,
    supplies: room.supplies.map((s) => ({ ...s })),
    hardpoint: room.hardpoint ? { ...room.hardpoint } : undefined,
    safeZone: room.safeZone ? { ...room.safeZone } : undefined,
    winnerText: room.winnerText,
    winnerId: room.winnerId,
    winnerTeam: room.winnerTeam,
    matchSummary: room.matchSummary ? { ...room.matchSummary } : undefined,
    coop: serializeCoopState(room.coop),
  };
}

function broadcastRoom(room: CoopRoomLike, msg: ServerMessage): void {
  let payload: string;
  try {
    payload = JSON.stringify(msg);
  } catch (err) {
    console.warn('[ws] broadcast stringify failed:', (err as Error)?.message ?? err);
    return;
  }
  for (const player of room.players.values()) {
    if (player.isBot) continue;
    const client = clients.get(player.id);
    if (client && client.ws.readyState === WebSocket.OPEN) {
      if (client.ws.bufferedAmount > 512_000) {
        if (msg.type === 'room:state') continue;
      }
      try {
        client.ws.send(payload);
      } catch (err) {
        console.warn('[MP] broadcast send failed:', (err as Error)?.message ?? err);
      }
    }
  }
}

const coopCallbacks: CoopHostCallbacks = {
  makeId,
  broadcastRoom,
  sendToPlayer: (playerId, msg) => {
    const c = clients.get(playerId);
    if (c) sendTo(c.ws, msg);
  },
};

function getRoomSummaries(): RoomSummary[] {
  const list: RoomSummary[] = [];
  for (const room of rooms.values()) {
    if (room.settings.isPrivate) continue;
    const humanPlayers = Array.from(room.players.values()).filter((p) => !p.isBot);
    if (humanPlayers.length === 0) continue;
    const host = room.players.get(room.hostId);
    list.push({
      code: room.code,
      name: room.name,
      hostName: host?.name ?? 'Host',
      mode: room.settings.mode,
      format: room.settings.format,
      mapId: room.settings.mapId,
      playerCount: humanPlayers.length,
      maxPlayers: room.settings.maxPlayers,
      status: room.status,
    });
  }
  return list;
}

function normalizeMapId(raw: unknown): MapId {
  if (typeof raw === 'string' && ALL_MAPS.includes(raw as MapId)) {
    return raw as MapId;
  }
  return 'magma';
}

function normalizeFormat(raw: unknown, fallbackMode?: string): RoomFormat {
  if (
    raw === 'coop' ||
    raw === 'solo' ||
    raw === 'ffa' ||
    raw === 'duo' ||
    raw === 'squad' ||
    raw === 'hardpoint'
  ) {
    return raw;
  }
  if (fallbackMode === 'coop') return 'coop';
  if (fallbackMode === 'hardpoint') return 'hardpoint';
  if (fallbackMode === 'ffa') return 'ffa';
  if (fallbackMode === 'tdm') return 'squad';
  return 'solo';
}

function modeFromFormat(format: RoomFormat): GameMode {
  if (format === 'coop') return 'coop';
  if (format === 'hardpoint') return 'hardpoint';
  if (format === 'ffa') return 'ffa';
  if (format === 'solo') return 'lms';
  return 'tdm';
}

function isTeamMode(mode: GameMode): boolean {
  return mode === 'tdm' || mode === 'hardpoint';
}

function autoBalanceTeams(room: ServerRoom): void {
  if (room.settings.mode === 'coop') {
    for (const p of room.players.values()) p.team = 'alpha';
    return;
  }
  if (!isTeamMode(room.settings.mode)) {
    for (const p of room.players.values()) p.team = 'none';
    return;
  }
  const all = Array.from(room.players.values());
  const humans = all.filter((p) => !p.isBot);
  const bots = all.filter((p) => p.isBot);
  let idx = 0;
  for (const p of humans) {
    p.team = idx % 2 === 0 ? 'alpha' : 'bravo';
    idx++;
  }
  for (const b of bots) {
    b.team = idx % 2 === 0 ? 'alpha' : 'bravo';
    idx++;
  }
}

function assignTeamForPlayer(room: ServerRoom): TeamId {
  if (room.settings.mode === 'coop') return 'alpha';
  if (!isTeamMode(room.settings.mode)) return 'none';
  let alphaCount = 0;
  let bravoCount = 0;
  for (const p of room.players.values()) {
    if (p.team === 'alpha') alphaCount++;
    else if (p.team === 'bravo') bravoCount++;
  }
  return alphaCount <= bravoCount ? 'alpha' : 'bravo';
}

function makeEmptyPlayer(
  id: string,
  name: string,
  isBot: boolean,
  team: TeamId,
  weaponId: WeaponId,
  skinVariant: number,
  alive = true
): ServerPlayer {
  return {
    id,
    name,
    isBot,
    team,
    hp: alive ? MAX_HP : 0,
    maxHp: MAX_HP,
    shield: 0,
    maxShield: MAX_SHIELD,
    alive,
    downed: false,
    downedTimeLeft: 0,
    reviveProgress: 0,
    revivingTargetId: null,
    x: 0.5,
    y: 0.02,
    z: 0.5,
    yaw: 0,
    pitch: 0,
    crouching: false,
    sprinting: false,
    weaponId,
    kills: 0,
    deaths: 0,
    headshots: 0,
    wins: 0,
    damageDealt: 0,
    captures: 0,
    skinVariant,
    connected: true,
    spawnProtectedUntil: 0,
    lastShotAt: 0,
    respawnTimer: 0,
    botTargetYaw: Math.random() * Math.PI * 2,
    botStrafeDir: Math.random() > 0.5 ? 1 : -1,
    botNextDecisionAt: 0,
    botBurstRemaining: 0,
  };
}

function syncBotsInRoom(room: ServerRoom): void {
  const existingBots = Array.from(room.players.values()).filter((p) => p.isBot);
  const desired = Math.max(0, Math.min(6, room.settings.botCount));

  while (existingBots.length > desired) {
    const bot = existingBots.pop()!;
    room.players.delete(bot.id);
  }

  const botNames = ['[BOT] Ghost', '[BOT] Soap', '[BOT] Price', '[BOT] Viper', '[BOT] Titan', '[BOT] Apex'];
  const botWeapons: WeaponId[] = ['m4a1', 'ak47', 'mp5', 'm4a1', 'shotgun', 'awp'];
  let idx = existingBots.length;
  while (idx < desired) {
    const id = makeId('bot_');
    const team = assignTeamForPlayer(room);
    const bot = makeEmptyPlayer(
      id,
      botNames[idx % botNames.length],
      true,
      team,
      botWeapons[idx % botWeapons.length],
      idx % 4,
      true
    );
    room.players.set(id, bot);
    idx++;
  }
}

function spawnSinglePlayer(room: ServerRoom, player: ServerPlayer, indexHint = 0): void {
  const mapData = generateVoxelMap(room.settings.mapId);
  player.hp = MAX_HP;
  player.maxHp = MAX_HP;
  player.shield = room.settings.mode === 'coop' ? 35 : 0;
  player.maxShield = MAX_SHIELD;
  player.alive = true;
  player.downed = false;
  player.downedTimeLeft = 0;
  player.reviveProgress = 0;
  player.revivingTargetId = null;
  player.reviving = false;
  player.respawnTimer = 0;
  player.lastShotAt = 0;
  player.spawnProtectedUntil = Date.now() + 1500;
  player.crouching = false;
  player.sprinting = false;
  player.pitch = 0;

  let preferred: Vec3;
  if (room.settings.mode === 'coop') {
    player.team = 'alpha';
    preferred = mapData.spawns.alpha[indexHint % mapData.spawns.alpha.length];
  } else if (isTeamMode(room.settings.mode)) {
    if (player.team !== 'alpha' && player.team !== 'bravo') {
      player.team = assignTeamForPlayer(room);
    }
    preferred =
      player.team === 'alpha'
        ? mapData.spawns.alpha[indexHint % mapData.spawns.alpha.length]
        : mapData.spawns.bravo[indexHint % mapData.spawns.bravo.length];
  } else {
    player.team = 'none';
    preferred = mapData.spawns.ffa[indexHint % mapData.spawns.ffa.length];
  }

  const safe = findSafeSpawnPoint(mapData.grid, preferred, 8);
  player.x = safe.x;
  player.y = safe.y;
  player.z = safe.z;
  player.yaw = Math.atan2(-safe.x, -safe.z);
}

function spawnAllPlayers(room: ServerRoom): void {
  let alphaIdx = 0;
  let bravoIdx = 0;
  let ffaIdx = 0;

  for (const player of room.players.values()) {
    if (player.weaponId === 'plasma') {
      player.weaponId = 'm4a1';
    }
    if (room.settings.mode === 'coop') {
      spawnSinglePlayer(room, player, alphaIdx++);
    } else if (isTeamMode(room.settings.mode)) {
      if (player.team !== 'alpha' && player.team !== 'bravo') {
        player.team = assignTeamForPlayer(room);
      }
      spawnSinglePlayer(room, player, player.team === 'alpha' ? alphaIdx++ : bravoIdx++);
    } else {
      spawnSinglePlayer(room, player, ffaIdx++);
    }
  }
}

function resolveVotedMap(room: ServerRoom): MapId {
  if (room.mapVotes.size === 0) return room.settings.mapId;
  const counts = new Map<MapId, number>();
  for (const vote of room.mapVotes.values()) {
    if (room.voteCandidates.includes(vote)) {
      counts.set(vote, (counts.get(vote) ?? 0) + 1);
    }
  }
  if (counts.size === 0) return room.settings.mapId;
  let bestMap = room.settings.mapId;
  let bestCount = -1;
  const hostVote = room.mapVotes.get(room.hostId);
  for (const [m, c] of counts.entries()) {
    if (c > bestCount || (c === bestCount && m === hostVote)) {
      bestMap = m;
      bestCount = c;
    }
  }
  return bestMap;
}

function spawnMultiplayerSupplyDrop(room: ServerRoom, forcedType?: SupplyDropType): void {
  const mapData = generateVoxelMap(room.settings.mapId);
  const maxDrops = mapData.isLarge ? 6 : 4;
  if (room.supplies.length >= maxDrops) return;
  const anchors = mapData.dropAnchors;
  const pos =
    anchors && anchors.length > 0 && Math.random() < 0.65
      ? anchors[Math.floor(Math.random() * anchors.length)]
      : findRandomOpenDropPoint(mapData.grid, 3, mapData.isLarge ? 35 : 19);
  const roll = Math.random();
  const type: SupplyDropType =
    forcedType ?? (roll < 0.3 ? 'health' : roll < 0.56 ? 'shield' : roll < 0.78 ? 'ammo' : 'weapon');
  const weaponId =
    type === 'weapon'
      ? SUPPLY_WEAPONS[Math.floor(Math.random() * SUPPLY_WEAPONS.length)]
      : undefined;
  const now = Date.now();
  room.supplies.push({
    id: makeId('drop_'),
    type,
    weaponId,
    x: pos.x,
    y: pos.y,
    z: pos.z,
    spawnedAt: now,
    expiresAt: now + 45_000,
  });
}

function buildMatchSummary(room: ServerRoom): MatchSummary {
  const players = Array.from(room.players.values());
  players.sort(
    (a, b) =>
      b.kills - a.kills ||
      b.captures - a.captures ||
      b.damageDealt - a.damageDealt ||
      a.deaths - b.deaths
  );
  const mvp = players[0];
  return {
    mvpId: mvp?.id ?? '',
    mvpName: mvp?.name ?? 'Unknown',
    mvpKills: mvp?.kills ?? 0,
    mvpHeadshots: mvp?.headshots ?? 0,
    mvpDamage: mvp?.damageDealt ?? 0,
    overdriveActive: room.overdriveActive,
    mode: room.settings.mode,
    alphaScore: room.alphaScore,
    bravoScore: room.bravoScore,
  };
}

function finalizeRound(room: ServerRoom, text: string, winnerId: string | null, winnerTeam: TeamId | null): void {
  room.status = 'round_end';
  room.roundEndAt = Date.now();
  room.winnerId = winnerId;
  room.winnerTeam = winnerTeam;
  room.winnerText = text;
  room.matchSummary = buildMatchSummary(room);
  broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
}

function startRound(room: ServerRoom): void {
  syncBotsInRoom(room);
  if (room.status === 'lobby') {
    room.settings.mapId = resolveVotedMap(room);
  }
  room.roundNumber += 1;
  room.matchId = makeId('m_');
  room.status = 'countdown';
  room.countdownSec = 3;
  room.winnerText = null;
  room.winnerId = null;
  room.winnerTeam = null;
  room.matchSummary = undefined;
  room.alphaScore = 0;
  room.bravoScore = 0;
  room.overdriveActive = false;
  room.overdriveTriggered = false;
  room.supplies = [];
  room.supplyCooldown = 7;

  for (const p of room.players.values()) {
    p.kills = 0;
    p.deaths = 0;
    p.headshots = 0;
    p.damageDealt = 0;
    p.captures = 0;
    p.lastShotAt = 0;
    p.respawnTimer = 0;
  }

  const mapData = generateVoxelMap(room.settings.mapId);
  if (room.settings.mode === 'coop') {
    room.coop = createInitialCoopRuntime();
    room.roundTimeLeft = room.coop.waveDuration;
    room.scoreLimit = 0;
    room.hardpoint = undefined;
    room.safeZone = undefined;
    for (const p of room.players.values()) p.wins = 0;
  } else if (room.settings.mode === 'hardpoint') {
    room.coop = undefined;
    room.roundTimeLeft = room.settings.roundTimeSec;
    room.scoreLimit = 100;
    room.hardpointIndex = 0;
    room.hardpointTick = 0;
    const hp = mapData.hardpoints[0] ?? { x: 0.5, z: 0.5, radius: 4.5 };
    room.hardpoint = {
      x: hp.x,
      z: hp.z,
      radius: hp.radius,
      owner: 'none',
      contested: false,
      timeLeft: 45,
    };
    room.safeZone = undefined;
  } else if (room.settings.mode === 'lms') {
    room.coop = undefined;
    room.roundTimeLeft = room.settings.roundTimeSec;
    room.scoreLimit = 0;
    room.hardpoint = undefined;
    const lmsMapData = generateVoxelMap(room.settings.mapId);
    room.safeZone = {
      centerX: 0,
      centerZ: 0,
      radius: lmsMapData.isLarge ? 42 : 26,
      targetRadius: lmsMapData.isLarge ? 8 : 6,
      damagePerSec: 12,
    };
    room.safeZoneDamageTick = 0;
  } else {
    // TDM or FFA
    room.coop = undefined;
    room.roundTimeLeft = room.settings.roundTimeSec;
    room.scoreLimit = 15;
    room.hardpoint = undefined;
    room.safeZone = undefined;
  }

  spawnAllPlayers(room);
  broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
}

function checkWinCondition(room: ServerRoom): void {
  if (room.status !== 'playing') return;
  if (room.settings.mode === 'coop') return;

  const players = Array.from(room.players.values());
  const alive = players.filter((p) => p.alive);

  if (room.settings.mode === 'lms') {
    if (players.length >= 2 && alive.length <= 1) {
      if (alive.length === 1) {
        alive[0].wins += 1;
        finalizeRound(room, `${alive[0].name} is the Last Man Standing!`, alive[0].id, null);
      } else {
        finalizeRound(room, 'Draw — Mutual Elimination!', null, null);
      }
    }
    return;
  }

  if (room.settings.mode === 'tdm' || room.settings.mode === 'hardpoint') {
    if (room.alphaScore >= room.scoreLimit) {
      for (const p of players) if (p.team === 'alpha') p.wins += 1;
      finalizeRound(room, 'Alpha Squad Wins!', null, 'alpha');
    } else if (room.bravoScore >= room.scoreLimit) {
      for (const p of players) if (p.team === 'bravo') p.wins += 1;
      finalizeRound(room, 'Bravo Squad Wins!', null, 'bravo');
    }
    return;
  }

  if (room.settings.mode === 'ffa') {
    const top = players.find((p) => p.kills >= room.scoreLimit);
    if (top) {
      top.wins += 1;
      finalizeRound(room, `${top.name} Wins Free-for-All!`, top.id, null);
    }
  }
}

function processShot(
  room: ServerRoom,
  shooter: ServerPlayer,
  origin: Vec3,
  directions: Vec3[],
  weaponId: WeaponId,
  roundId?: number,
  matchId?: string
): void {
  if (typeof matchId === 'string' && matchId !== room.matchId) {
    console.warn(`[MP] dropped stale shot matchId=${matchId} expected=${room.matchId}`);
    return;
  }
  if (typeof roundId === 'number' && roundId !== room.roundNumber) {
    return;
  }
  if (!origin || !Array.isArray(directions) || directions.length === 0) return;
  if (!Number.isFinite(origin.x) || !Number.isFinite(origin.y) || !Number.isFinite(origin.z)) return;
  if (room.settings.mode === 'coop') {
    processCoopShot(room, shooter, origin, directions, weaponId, coopCallbacks);
    return;
  }
  if (room.status !== 'playing' || !shooter.alive || shooter.downed) return;

  const weapon = WEAPONS[weaponId] || WEAPONS.m4a1;
  const now = Date.now();
  if (shooter.lastShotAt > now) shooter.lastShotAt = 0;
  if (now - shooter.lastShotAt < weapon.fireRateMs * 0.7) return;
  shooter.lastShotAt = now;
  // Opening fire immediately drops spawn protection
  shooter.spawnProtectedUntil = 0;

  const eyeH = shooter.crouching ? PLAYER_CROUCH_EYE_HEIGHT : PLAYER_EYE_HEIGHT;
  const expectedEye: Vec3 = { x: shooter.x, y: shooter.y + eyeH, z: shooter.z };
  const dxO = origin.x - expectedEye.x;
  const dyO = origin.y - expectedEye.y;
  const dzO = origin.z - expectedEye.z;
  const safeOrigin = dxO * dxO + dyO * dyO + dzO * dzO > 2.25 ? expectedEye : origin;

  const mapData = generateVoxelMap(room.settings.mapId);
  const dirs = directions
    .slice(0, weapon.pellets)
    .filter((d) => d && Number.isFinite(d.x) && Number.isFinite(d.y) && Number.isFinite(d.z));
  if (dirs.length === 0) return;

  const victimHits = new Map<string, { damage: number; headshot: boolean; hitPoint: Vec3 }>();

  for (const rawDir of dirs) {
    const len = Math.hypot(rawDir.x, rawDir.y, rawDir.z) || 1;
    const dir: Vec3 = { x: rawDir.x / len, y: rawDir.y / len, z: rawDir.z / len };

    const wallHit = raycastVoxelMap(mapData.grid, safeOrigin, dir, weapon.range);
    let maxDist = wallHit ? wallHit.distance : weapon.range;
    let hitPoint: Vec3 = wallHit
      ? wallHit.point
      : {
          x: safeOrigin.x + dir.x * weapon.range,
          y: safeOrigin.y + dir.y * weapon.range,
          z: safeOrigin.z + dir.z * weapon.range,
        };

    let bestTarget: ServerPlayer | null = null;
    let bestHeadshot = false;

    for (const target of room.players.values()) {
      if (target.id === shooter.id || !target.alive) continue;
      if (target.spawnProtectedUntil && target.spawnProtectedUntil > now) continue;
      if (
        isTeamMode(room.settings.mode) &&
        !room.settings.friendlyFire &&
        target.team === shooter.team
      ) {
        continue;
      }

      const totalH = target.crouching ? PLAYER_CROUCH_HEIGHT : PLAYER_HEIGHT;
      const headBottom = target.y + totalH - 0.48;
      const headTop = target.y + totalH + 0.04;
      const headRadius = 0.28;
      const bodyRadius = PLAYER_RADIUS + 0.06;

      const headT = rayIntersectAABB(
        safeOrigin,
        dir,
        target.x - headRadius,
        headBottom,
        target.z - headRadius,
        target.x + headRadius,
        headTop,
        target.z + headRadius
      );

      if (headT !== null && headT < maxDist) {
        maxDist = headT;
        bestTarget = target;
        bestHeadshot = true;
        hitPoint = {
          x: safeOrigin.x + dir.x * headT,
          y: safeOrigin.y + dir.y * headT,
          z: safeOrigin.z + dir.z * headT,
        };
        continue;
      }

      const bodyT = rayIntersectAABB(
        safeOrigin,
        dir,
        target.x - bodyRadius,
        target.y,
        target.z - bodyRadius,
        target.x + bodyRadius,
        headBottom,
        target.z + bodyRadius
      );

      if (bodyT !== null && bodyT < maxDist) {
        maxDist = bodyT;
        bestTarget = target;
        bestHeadshot = false;
        hitPoint = {
          x: safeOrigin.x + dir.x * bodyT,
          y: safeOrigin.y + dir.y * bodyT,
          z: safeOrigin.z + dir.z * bodyT,
        };
      }
    }

    // Headshot Only modifier enforcement
    if (bestTarget && (!room.settings.headshotOnly || bestHeadshot)) {
      const falloffStart = weapon.range * 0.45;
      const falloff =
        maxDist > falloffStart
          ? Math.max(0.55, 1 - ((maxDist - falloffStart) / (weapon.range - falloffStart)) * 0.45)
          : 1;
      const dmg = Math.round(weapon.damage * (bestHeadshot ? weapon.headshotMult : 1) * falloff);
      const prev = victimHits.get(bestTarget.id);
      if (prev) {
        prev.damage += dmg;
        prev.headshot = prev.headshot || bestHeadshot;
      } else {
        victimHits.set(bestTarget.id, { damage: dmg, headshot: bestHeadshot, hitPoint });
      }
    }

    broadcastRoom(room, {
      type: 'combat:shot',
      shot: {
        eventId: makeId('shot_'),
        shooterId: shooter.id,
        weaponId,
        origin: safeOrigin,
        hitPoint,
        hitPlayerId: bestTarget ? bestTarget.id : null,
        headshot: bestHeadshot,
        damage: bestTarget ? victimHits.get(bestTarget.id)?.damage ?? 0 : 0,
        isPlasma: weaponId === 'plasma',
      },
    });
  }

  for (const [targetId, hit] of victimHits.entries()) {
    const target = room.players.get(targetId);
    if (!target || !target.alive) continue;

    // Shield absorbs first
    let remaining = hit.damage;
    if (target.shield > 0) {
      const absorbed = Math.min(target.shield, remaining);
      target.shield -= absorbed;
      remaining -= absorbed;
    }
    target.hp = Math.max(0, target.hp - remaining);
    shooter.damageDealt += hit.damage;
    const killed = target.hp <= 0;

    if (!shooter.isBot) {
      const shooterClient = clients.get(shooter.id);
      if (shooterClient) {
        sendTo(shooterClient.ws, {
          type: 'combat:hit',
          eventId: makeId('hit_'),
          targetId: target.id,
          damage: hit.damage,
          headshot: hit.headshot,
          killed,
          remainingHp: target.hp,
          roundId: room.roundNumber,
          matchId: room.matchId,
        });
      }
    }

    if (!target.isBot) {
      const targetClient = clients.get(target.id);
      if (targetClient) {
        sendTo(targetClient.ws, {
          type: 'combat:damaged',
          eventId: makeId('dmg_'),
          attackerId: shooter.id,
          attackerX: shooter.x,
          attackerZ: shooter.z,
          damage: hit.damage,
          remainingHp: target.hp,
          headshot: hit.headshot,
          roundId: room.roundNumber,
          matchId: room.matchId,
        });
      }
    }

    if (killed) {
      target.alive = false;
      target.deaths += 1;
      shooter.kills += 1;
      if (hit.headshot) shooter.headshots += 1;

      if (room.settings.mode === 'tdm') {
        if (shooter.team === 'alpha') room.alphaScore += 1;
        else if (shooter.team === 'bravo') room.bravoScore += 1;
      }

      if (room.settings.mode !== 'lms') {
        target.respawnTimer = 3.0;
      }

      const entry: KillFeedEntry = {
        id: makeId('kill_'),
        killerId: shooter.id,
        killerName: shooter.name,
        killerTeam: shooter.team,
        victimId: target.id,
        victimName: target.name,
        victimTeam: target.team,
        weaponId,
        headshot: hit.headshot,
        timestamp: Date.now(),
      };
      broadcastRoom(room, { type: 'combat:kill', entry });
    }
  }

  checkWinCondition(room);
}

function stepSupplies(room: ServerRoom, dt: number): void {
  const now = Date.now();
  room.supplyCooldown -= dt;
  if (room.supplyCooldown <= 0) {
    room.supplyCooldown = room.overdriveActive ? 12 : 20;
    spawnMultiplayerSupplyDrop(room);
  }

  for (let i = room.supplies.length - 1; i >= 0; i--) {
    const drop = room.supplies[i];
    if (now >= drop.expiresAt) {
      room.supplies.splice(i, 1);
      continue;
    }

    let claimedBy: ServerPlayer | null = null;
    for (const p of room.players.values()) {
      if (!p.alive || p.downed) continue;
      if (Math.hypot(p.x - drop.x, p.z - drop.z) <= 1.75 && Math.abs(p.y - drop.y) <= 2.2) {
        claimedBy = p;
        break;
      }
    }
    if (!claimedBy) continue;

    // Atomic removal so nobody else can double-claim
    room.supplies.splice(i, 1);

    let label = '';
    if (drop.type === 'health') {
      claimedBy.hp = Math.min(MAX_HP, claimedBy.hp + 90);
      label = '+90 HP MEDKIT';
    } else if (drop.type === 'shield') {
      claimedBy.shield = Math.min(MAX_SHIELD, claimedBy.shield + 65);
      label = '+65 SHIELD CELL';
    } else if (drop.type === 'ammo') {
      label = 'AMMO REFILLED';
    } else if (drop.type === 'weapon' && drop.weaponId) {
      claimedBy.weaponId = drop.weaponId;
      label = WEAPONS[drop.weaponId].name.toUpperCase();
    }

    broadcastRoom(room, {
      type: 'supply:claimed',
      claim: {
        dropId: drop.id,
        type: drop.type,
        weaponId: drop.weaponId,
        playerId: claimedBy.id,
        playerName: claimedBy.name,
        label,
      },
    });
  }
}

function stepHardpoint(room: ServerRoom, dt: number): void {
  if (room.settings.mode !== 'hardpoint' || !room.hardpoint) return;
  const mapData = generateVoxelMap(room.settings.mapId);
  const zone = room.hardpoint;
  zone.timeLeft -= dt;

  if (zone.timeLeft <= 0) {
    room.hardpointIndex = (room.hardpointIndex + 1) % mapData.hardpoints.length;
    const next = mapData.hardpoints[room.hardpointIndex];
    zone.x = next.x;
    zone.z = next.z;
    zone.radius = next.radius;
    zone.timeLeft = 45;
    zone.owner = 'none';
    zone.contested = false;
  }

  const alphaIn: ServerPlayer[] = [];
  const bravoIn: ServerPlayer[] = [];
  for (const p of room.players.values()) {
    if (!p.alive) continue;
    if (Math.hypot(p.x - zone.x, p.z - zone.z) <= zone.radius) {
      if (p.team === 'alpha') alphaIn.push(p);
      else if (p.team === 'bravo') bravoIn.push(p);
    }
  }

  zone.contested = alphaIn.length > 0 && bravoIn.length > 0;
  if (alphaIn.length > 0 && bravoIn.length === 0) {
    zone.owner = 'alpha';
  } else if (bravoIn.length > 0 && alphaIn.length === 0) {
    zone.owner = 'bravo';
  } else if (alphaIn.length === 0 && bravoIn.length === 0) {
    zone.owner = 'none';
  }

  room.hardpointTick += dt;
  if (room.hardpointTick >= 1.0 && !zone.contested) {
    room.hardpointTick = 0;
    if (zone.owner === 'alpha') {
      room.alphaScore = Math.min(room.scoreLimit, room.alphaScore + 2);
      for (const p of alphaIn) p.captures += 1;
    } else if (zone.owner === 'bravo') {
      room.bravoScore = Math.min(room.scoreLimit, room.bravoScore + 2);
      for (const p of bravoIn) p.captures += 1;
    }
    checkWinCondition(room);
  }
}

function stepSafeZone(room: ServerRoom, dt: number): void {
  if (room.settings.mode !== 'lms' || !room.safeZone) return;
  const mapData = generateVoxelMap(room.settings.mapId);
  const sz = room.safeZone;
  const startR = mapData.isLarge ? 42 : 26;
  const elapsedFrac = 1 - Math.max(0, room.roundTimeLeft / Math.max(1, room.settings.roundTimeSec));
  sz.radius = Math.max(sz.targetRadius, startR - elapsedFrac * (startR - sz.targetRadius));

  room.safeZoneDamageTick += dt;
  if (room.safeZoneDamageTick >= 1.0) {
    room.safeZoneDamageTick = 0;
    for (const p of room.players.values()) {
      if (!p.alive) continue;
      if (Math.hypot(p.x - sz.centerX, p.z - sz.centerZ) > sz.radius) {
        p.hp = Math.max(0, p.hp - sz.damagePerSec);
        if (!p.isBot) {
          const c = clients.get(p.id);
          if (c) {
            sendTo(c.ws, {
              type: 'combat:damaged',
              attackerId: 'zone',
              attackerX: sz.centerX,
              attackerZ: sz.centerZ,
              damage: sz.damagePerSec,
              remainingHp: p.hp,
              headshot: false,
            });
          }
        }
        if (p.hp <= 0) {
          p.alive = false;
          p.deaths += 1;
        }
      }
    }
    checkWinCondition(room);
  }
}

function stepRespawns(room: ServerRoom, dt: number): void {
  if (room.settings.mode === 'coop' || room.settings.mode === 'lms') return;
  let idx = Math.floor(Math.random() * 12);
  for (const p of room.players.values()) {
    if (p.alive || !p.respawnTimer || p.respawnTimer <= 0) continue;
    p.respawnTimer -= dt;
    if (p.respawnTimer <= 0) {
      spawnSinglePlayer(room, p, idx++);
    }
  }
}

function stepBots(room: ServerRoom, dt: number): void {
  const mapData = generateVoxelMap(room.settings.mapId);
  const now = Date.now();
  const players = Array.from(room.players.values());

  for (const bot of players) {
    if (!bot.isBot || !bot.alive || bot.downed) continue;

    if (room.settings.mode === 'coop') {
      stepCoopAllyBot(room, bot, dt, mapData, now, coopCallbacks);
      continue;
    }

    let nearestEnemy: ServerPlayer | null = null;
    let nearestDist = Infinity;
    let hasLos = false;

    for (const other of players) {
      if (other.id === bot.id || !other.alive) continue;
      if (isTeamMode(room.settings.mode) && other.team === bot.team) continue;

      const dx = other.x - bot.x;
      const dy = other.y - bot.y;
      const dz = other.z - bot.z;
      const d = Math.hypot(dx, dy, dz);

      const eyeOrigin: Vec3 = { x: bot.x, y: bot.y + PLAYER_EYE_HEIGHT, z: bot.z };
      const targetEye: Vec3 = {
        x: other.x,
        y: other.y + (other.crouching ? PLAYER_CROUCH_EYE_HEIGHT : PLAYER_EYE_HEIGHT) - 0.15,
        z: other.z,
      };
      const dir: Vec3 = {
        x: (targetEye.x - eyeOrigin.x) / (d || 1),
        y: (targetEye.y - eyeOrigin.y) / (d || 1),
        z: (targetEye.z - eyeOrigin.z) / (d || 1),
      };
      const wall = raycastVoxelMap(mapData.grid, eyeOrigin, dir, d);
      const clear = !wall || wall.distance >= d - 0.35;

      if (clear && (!hasLos || d < nearestDist)) {
        nearestEnemy = other;
        nearestDist = d;
        hasLos = true;
      } else if (!hasLos && d < nearestDist) {
        nearestEnemy = other;
        nearestDist = d;
      }
    }

    if (now > (bot.botNextDecisionAt ?? 0)) {
      bot.botNextDecisionAt = now + 700 + Math.random() * 900;
      bot.botStrafeDir = Math.random() > 0.5 ? 1 : -1;
      if (!hasLos) {
        bot.botTargetYaw = (bot.botTargetYaw ?? bot.yaw) + (Math.random() - 0.5) * 1.4;
      }
    }

    let moveX = 0;
    let moveZ = 0;
    const speed = room.overdriveActive ? 5.2 : 4.3;

    // Hardpoint bots prioritize the active zone when no enemy is in sight
    if (room.settings.mode === 'hardpoint' && room.hardpoint && !hasLos) {
      const dx = room.hardpoint.x - bot.x;
      const dz = room.hardpoint.z - bot.z;
      if (Math.hypot(dx, dz) > 2.2) {
        bot.yaw = Math.atan2(-dx, -dz);
        moveX = -Math.sin(bot.yaw) * speed;
        moveZ = -Math.cos(bot.yaw) * speed;
      }
    } else if (nearestEnemy && hasLos) {
      const dx = nearestEnemy.x - bot.x;
      const dz = nearestEnemy.z - bot.z;
      const dy = nearestEnemy.y + 1.35 - (bot.y + PLAYER_EYE_HEIGHT);
      const horiz = Math.hypot(dx, dz) || 1;
      const desiredYaw = Math.atan2(-dx, -dz);
      const desiredPitch = Math.atan2(dy, horiz);

      let diff = desiredYaw - bot.yaw;
      while (diff > Math.PI) diff -= Math.PI * 2;
      while (diff < -Math.PI) diff += Math.PI * 2;
      bot.yaw += diff * Math.min(1, dt * 8);
      bot.pitch += (desiredPitch - bot.pitch) * Math.min(1, dt * 8);

      const strafe = bot.botStrafeDir ?? 1;
      const forwardPush = nearestDist > 12 ? 0.65 : nearestDist < 5 ? -0.55 : 0.05;
      moveX = (-Math.sin(bot.yaw) * forwardPush + Math.cos(bot.yaw) * strafe * 0.75) * speed;
      moveZ = (-Math.cos(bot.yaw) * forwardPush - Math.sin(bot.yaw) * strafe * 0.75) * speed;

      const weapon = WEAPONS[bot.weaponId];
      if (Math.abs(diff) < 0.22 && now - bot.lastShotAt >= weapon.fireRateMs * 2.1) {
        const origin: Vec3 = { x: bot.x, y: bot.y + PLAYER_EYE_HEIGHT, z: bot.z };
        const aimDir: Vec3 = {
          x: -Math.sin(bot.yaw) * Math.cos(bot.pitch) + (Math.random() - 0.5) * 0.075,
          y: Math.sin(bot.pitch) + (Math.random() - 0.5) * 0.055,
          z: -Math.cos(bot.yaw) * Math.cos(bot.pitch) + (Math.random() - 0.5) * 0.075,
        };
        processShot(room, bot, origin, [aimDir], bot.weaponId);
      }
    } else if (nearestEnemy) {
      const dx = nearestEnemy.x - bot.x;
      const dz = nearestEnemy.z - bot.z;
      bot.yaw = Math.atan2(-dx, -dz);
      bot.pitch = 0;
      moveX = -Math.sin(bot.yaw) * speed;
      moveZ = -Math.cos(bot.yaw) * speed;
    }

    const nextX = bot.x + moveX * dt;
    if (!collidesWithMap(mapData.grid, nextX, bot.y, bot.z, PLAYER_RADIUS, PLAYER_HEIGHT)) {
      bot.x = nextX;
    } else if (!collidesWithMap(mapData.grid, nextX, bot.y + 1.05, bot.z, PLAYER_RADIUS, PLAYER_HEIGHT)) {
      bot.x = nextX;
      bot.y += 1.0;
    } else {
      bot.botStrafeDir = -(bot.botStrafeDir ?? 1);
    }

    const nextZ = bot.z + moveZ * dt;
    if (!collidesWithMap(mapData.grid, bot.x, bot.y, nextZ, PLAYER_RADIUS, PLAYER_HEIGHT)) {
      bot.z = nextZ;
    } else if (!collidesWithMap(mapData.grid, bot.x, bot.y + 1.05, nextZ, PLAYER_RADIUS, PLAYER_HEIGHT)) {
      bot.z = nextZ;
      bot.y += 1.0;
    } else {
      bot.botStrafeDir = -(bot.botStrafeDir ?? 1);
    }

    if (bot.y > 0.02 && !collidesWithMap(mapData.grid, bot.x, bot.y - 0.12, bot.z, PLAYER_RADIUS, PLAYER_HEIGHT)) {
      bot.y = Math.max(0.02, bot.y - (room.settings.lowGravity ? 4.8 : 9.8) * dt);
    }
  }
}

function removeClientFromRoom(client: ClientConn, isIntentionalLeave = true): void {
  if (!client.roomCode) return;
  const roomCode = client.roomCode;
  const room = rooms.get(roomCode);
  client.roomCode = null;
  if (!room) return;

  // Keep player slot briefly on unexpected socket drop so rejoin restores exact state
  if (!isIntentionalLeave && client.sessionToken && room.status !== 'lobby') {
    const droppingPlayer = room.players.get(client.id);
    if (droppingPlayer) {
      droppingPlayer.connected = false;
    }
    // Fail over host immediately to the next connected human so lobby/rematch never stalls
    if (room.hostId === client.id) {
      const nextConnectedHost = Array.from(room.players.values()).find(
        (p) => !p.isBot && p.id !== client.id && p.connected !== false
      );
      if (nextConnectedHost) {
        room.hostId = nextConnectedHost.id;
        console.warn(`[MP] host failover in ${roomCode}: ${client.id} -> ${nextConnectedHost.id}`);
      }
    }

    const token = client.sessionToken;
    const prev = pendingReconnects.get(token);
    if (prev) clearTimeout(prev.timer);
    const timer = setTimeout(() => {
      pendingReconnects.delete(token);
      const r = rooms.get(roomCode);
      if (!r) return;
      if (clients.has(client.id)) return;
      r.players.delete(client.id);
      r.mapVotes.delete(client.id);
      const rem = Array.from(r.players.values()).filter((p) => !p.isBot);
      if (rem.length === 0) {
        rooms.delete(r.code);
        return;
      }
      if (r.hostId === client.id) {
        const aliveHost = rem.find((p) => p.connected !== false) ?? rem[0];
        r.hostId = aliveHost.id;
      }
      checkWinCondition(r);
      broadcastRoom(r, { type: 'room:state', room: serializeRoom(r) });
    }, RECONNECT_GRACE_MS);
    pendingReconnects.set(token, {
      roomCode,
      playerId: client.id,
      disconnectedAt: Date.now(),
      timer,
    });
    console.warn(`[MP] client ${client.id} dropped in ${roomCode}; waiting ${RECONNECT_GRACE_MS / 1000}s for rejoin`);
    broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
    return;
  }

  if (client.sessionToken) {
    const pend = pendingReconnects.get(client.sessionToken);
    if (pend) {
      clearTimeout(pend.timer);
      pendingReconnects.delete(client.sessionToken);
    }
  }

  room.players.delete(client.id);
  room.mapVotes.delete(client.id);
  const remainingHumans = Array.from(room.players.values()).filter((p) => !p.isBot);

  if (remainingHumans.length === 0) {
    rooms.delete(room.code);
    return;
  }

  if (room.hostId === client.id) {
    room.hostId = remainingHumans[0].id;
  }

  checkWinCondition(room);
  broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
}

// Authoritative 20Hz simulation loop (isolated per room so errors never halt loop)
setInterval(() => {
  const now = Date.now();
  for (const room of rooms.values()) {
    try {
      const dt = Math.min(0.05, Math.max(0.001, (now - room.lastTickAt) / 1000));
      room.lastTickAt = now;

      if (room.status === 'countdown') {
        room.countdownSec -= dt;
        if (room.countdownSec <= 0) {
          room.status = 'playing';
          room.countdownSec = 0;
        }
        broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
      } else if (room.status === 'playing') {
        if (room.settings.mode === 'coop') {
          stepCoopRoom(room, dt, coopCallbacks);
          stepBots(room, dt);
        } else {
          room.roundTimeLeft -= dt;

          // Final 30s Overdrive / Double-XP event
          if (room.roundTimeLeft <= 30 && !room.overdriveTriggered) {
            room.overdriveTriggered = true;
            room.overdriveActive = true;
            spawnMultiplayerSupplyDrop(room, 'weapon');
          }

          stepSupplies(room, dt);
          stepHardpoint(room, dt);
          stepSafeZone(room, dt);
          stepRespawns(room, dt);
          stepBots(room, dt);

          if (room.roundTimeLeft <= 0 && room.status === 'playing') {
            room.roundTimeLeft = 0;
            const players = Array.from(room.players.values());
            if (room.settings.mode === 'lms') {
              const alive = players.filter((p) => p.alive).sort((a, b) => b.hp - a.hp || b.kills - a.kills);
              if (alive.length > 0) {
                alive[0].wins += 1;
                finalizeRound(room, `Time Up — ${alive[0].name} Wins (${alive[0].hp} HP)!`, alive[0].id, null);
              } else {
                finalizeRound(room, 'Time Up — Draw!', null, null);
              }
            } else if (room.settings.mode === 'ffa') {
              const sorted = [...players].sort((a, b) => b.kills - a.kills || b.damageDealt - a.damageDealt);
              if (sorted.length > 0) {
                sorted[0].wins += 1;
                finalizeRound(room, `Time Up — ${sorted[0].name} Wins (${sorted[0].kills} Kills)!`, sorted[0].id, null);
              } else {
                finalizeRound(room, 'Time Up — Draw!', null, null);
              }
            } else {
              if (room.alphaScore > room.bravoScore) {
                for (const p of players) if (p.team === 'alpha') p.wins += 1;
                finalizeRound(room, `Time Up — Alpha Wins (${room.alphaScore}–${room.bravoScore})!`, null, 'alpha');
              } else if (room.bravoScore > room.alphaScore) {
                for (const p of players) if (p.team === 'bravo') p.wins += 1;
                finalizeRound(room, `Time Up — Bravo Wins (${room.bravoScore}–${room.alphaScore})!`, null, 'bravo');
              } else {
                finalizeRound(room, `Time Up — Draw (${room.alphaScore}–${room.bravoScore})!`, null, null);
              }
            }
            continue;
          }
        }
        if (now - room.lastBroadcastAt >= 66) {
          room.lastBroadcastAt = now;
          broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
        }
      }
    } catch (err) {
      console.warn(`[sim] room ${room.code} tick error:`, (err as Error)?.message ?? err);
    }
  }
}, 50);

function getLanAddresses(port: number): { ip: string; iface: string; url: string; wsUrl: string }[] {
  const results: { ip: string; iface: string; url: string; wsUrl: string }[] = [];
  const nets = os.networkInterfaces();
  for (const [iface, addrs] of Object.entries(nets)) {
    if (!addrs) continue;
    for (const addr of addrs) {
      if (addr.family !== 'IPv4' || addr.internal) continue;
      if (addr.address.startsWith('169.254.')) continue;
      results.push({
        ip: addr.address,
        iface,
        url: `http://${addr.address}:${port}`,
        wsUrl: `ws://${addr.address}:${port}/ws`,
      });
    }
  }
  // Prefer typical hotspot/private Wi-Fi ranges first (192.168.x.x -> 172.x -> 10.x)
  results.sort((a, b) => {
    const score = (ip: string) =>
      ip.startsWith('192.168.43.') || ip.startsWith('192.168.137.')
        ? 0
        : ip.startsWith('192.168.')
          ? 1
          : ip.startsWith('10.')
            ? 2
            : 3;
    return score(a.ip) - score(b.ip);
  });
  return results;
}

async function bootstrap() {
  const app = express();
  app.use(express.json());

  // Allow cross-origin LAN / Android APK WebView requests to query local host health & rooms
  app.use('/api', (req, res, next) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET,OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    if (req.method === 'OPTIONS') {
      res.status(204).end();
      return;
    }
    next();
  });

  app.get('/api/health', (_req, res) => {
    res.json({ ok: true, rooms: rooms.size, mode: 'blockops-host' });
  });

  app.get('/api/lan-info', (_req, res) => {
    const addresses = getLanAddresses(PORT);
    res.json({
      ok: true,
      port: PORT,
      addresses,
      primaryUrl: addresses[0]?.url ?? null,
      primaryHost: addresses[0] ? `${addresses[0].ip}:${PORT}` : null,
      rooms: rooms.size,
    });
  });

  app.get('/api/rooms', (_req, res) => {
    res.json({ rooms: getRoomSummaries() });
  });

  const server = http.createServer(app);
  const wss = new WebSocketServer({ server, path: '/ws' });

  // Server-side WebSocket heartbeat keepalive every 15s (prevents silent proxy timeouts)
  const heartbeatInterval = setInterval(() => {
    for (const c of clients.values()) {
      if (!c.isAlive) {
        console.warn(`[ws] terminating unresponsive socket ${c.id}`);
        try {
          c.ws.terminate();
        } catch {
          // ignore
        }
        continue;
      }
      c.isAlive = false;
      try {
        c.ws.ping();
      } catch {
        // ignore
      }
    }
  }, 10_000);
  wss.on('close', () => clearInterval(heartbeatInterval));

  wss.on('connection', (ws) => {
    let clientId = makeId('p_');
    const client: ClientConn = { id: clientId, ws, roomCode: null, sessionToken: null, isAlive: true };
    clients.set(clientId, client);

    ws.on('pong', () => {
      client.isAlive = true;
    });

    ws.on('error', (err) => {
      console.warn(`[ws] socket error (${client.id}):`, err?.message ?? err);
    });

    sendTo(ws, { type: 'welcome', clientId });
    sendTo(ws, { type: 'room:list', rooms: getRoomSummaries() });

    ws.on('message', (raw) => {
      client.isAlive = true;
      let msg: ClientMessage;
      try {
        msg = JSON.parse(raw.toString()) as ClientMessage;
      } catch {
        console.warn('[ws] malformed JSON packet ignored');
        return;
      }

      try {
        if (msg.type === 'ping') {
          sendTo(ws, { type: 'pong', t: Number(msg.t) || Date.now() });
          return;
        }

        if (msg.type === 'room:rejoin') {
          const code = (msg.code || '').trim().toUpperCase();
          const token = (msg.sessionToken || '').trim();
          const pend = token ? pendingReconnects.get(token) : undefined;
          const room = pend && pend.roomCode === code ? rooms.get(code) : undefined;
          if (!pend || !room || !room.players.has(pend.playerId)) {
            sendTo(ws, { type: 'room:error', message: 'Reconnect session expired. Please rejoin the room.' });
            return;
          }
          clearTimeout(pend.timer);
          pendingReconnects.delete(token);
          clients.delete(client.id);
          client.id = pend.playerId;
          clientId = pend.playerId;
          client.roomCode = code;
          client.sessionToken = token;
          clients.set(client.id, client);
          const restored = room.players.get(pend.playerId)!;
          restored.lastShotAt = 0;
          restored.connected = true;
          sendTo(ws, { type: 'room:joined', room: serializeRoom(room), youId: client.id });
          broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
          console.warn(`[MP] client ${client.id} rejoined room ${code}`);
          return;
        }

        if (msg.type === 'room:list') {
          sendTo(ws, { type: 'room:list', rooms: getRoomSummaries() });
          return;
        }

        if (msg.type === 'room:create') {
          removeClientFromRoom(client, true);
          if (msg.sessionToken) client.sessionToken = String(msg.sessionToken).slice(0, 64);
          const code = makeRoomCode();
          const format = normalizeFormat(msg.settings.format, msg.settings.mode);
          const mode = modeFromFormat(format);
          const defaultMax = format === 'duo' || format === 'coop' ? 4 : 8;
          const initialMap = normalizeMapId(msg.settings.mapId);
          const settings: RoomSettings = {
            mode,
            format,
            mapId: initialMap,
            maxPlayers: Math.max(2, Math.min(12, msg.settings.maxPlayers ?? defaultMax)),
            botCount: Math.max(0, Math.min(6, msg.settings.botCount ?? 0)),
            friendlyFire: Boolean(msg.settings.friendlyFire),
            isPrivate: Boolean(msg.settings.isPrivate),
            roundTimeSec: Math.max(60, Math.min(600, msg.settings.roundTimeSec ?? 180)),
            lowGravity: Boolean(msg.settings.lowGravity),
            headshotOnly: Boolean(msg.settings.headshotOnly),
          };
        const safeName = (msg.playerName || 'Soldier').trim().slice(0, 18) || 'Soldier';
        const safeRoomName =
          (msg.roomName || `${safeName}'s Room`).trim().slice(0, 28) || `${safeName}'s Room`;

        const room: ServerRoom = {
          code,
          matchId: makeId('m_'),
          name: safeRoomName,
          hostId: clientId,
          status: 'lobby',
          countdownSec: 0,
          roundTimeLeft: settings.roundTimeSec,
          roundNumber: 0,
          settings,
          players: new Map(),
          alphaScore: 0,
          bravoScore: 0,
          scoreLimit: mode === 'hardpoint' ? 100 : 15,
          overdriveActive: false,
          overdriveTriggered: false,
          voteCandidates: pickVoteCandidates(initialMap),
          mapVotes: new Map([[clientId, initialMap]]),
          supplies: [],
          supplyCooldown: 8,
          hardpointIndex: 0,
          hardpointTick: 0,
          safeZoneDamageTick: 0,
          winnerText: null,
          winnerId: null,
          winnerTeam: null,
          lastTickAt: Date.now(),
          lastBroadcastAt: 0,
          roundEndAt: 0,
        };

        const player = makeEmptyPlayer(
          clientId,
          safeName,
          false,
          isTeamMode(mode) || mode === 'coop' ? 'alpha' : 'none',
          msg.weaponId && WEAPONS[msg.weaponId] ? msg.weaponId : 'm4a1',
          msg.skinVariant ?? 0,
          true
        );

        room.players.set(clientId, player);
        syncBotsInRoom(room);
        rooms.set(code, room);
        client.roomCode = code;

        sendTo(ws, { type: 'room:joined', room: serializeRoom(room), youId: clientId });
        return;
      }

      if (msg.type === 'room:join') {
        const code = (msg.code || '').trim().toUpperCase();
        const room = rooms.get(code);
        if (!room) {
          sendTo(ws, { type: 'room:error', message: `Room "${code}" not found.` });
          return;
        }
        const humans = Array.from(room.players.values()).filter((p) => !p.isBot);
        if (humans.length >= room.settings.maxPlayers) {
          sendTo(ws, { type: 'room:error', message: 'Room is full.' });
          return;
        }

        removeClientFromRoom(client, true);
        if (msg.sessionToken) client.sessionToken = String(msg.sessionToken).slice(0, 64);
        const safeName = (msg.playerName || 'Soldier').trim().slice(0, 18) || 'Soldier';
        const isInProgress = room.status === 'playing' || room.status === 'countdown';

        const player = makeEmptyPlayer(
          clientId,
          safeName,
          false,
          assignTeamForPlayer(room),
          msg.weaponId && WEAPONS[msg.weaponId] ? msg.weaponId : 'm4a1',
          msg.skinVariant ?? 1,
          !isInProgress
        );

        room.players.set(clientId, player);
        if ((isTeamMode(room.settings.mode) || room.settings.mode === 'coop') && room.status === 'lobby') {
          autoBalanceTeams(room);
        }
        client.roomCode = code;

        sendTo(ws, { type: 'room:joined', room: serializeRoom(room), youId: clientId });
        broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
        return;
      }

      if (msg.type === 'room:leave') {
        removeClientFromRoom(client, true);
        sendTo(ws, { type: 'room:list', rooms: getRoomSummaries() });
        return;
      }

      const room = client.roomCode ? rooms.get(client.roomCode) : undefined;
      if (!room) return;
      const player = room.players.get(clientId);
      if (!player) return;

      if (msg.type === 'room:vote_map') {
        if (room.status !== 'lobby') return;
        const mapId = normalizeMapId(msg.mapId);
        if (!room.voteCandidates.includes(mapId)) return;
        room.mapVotes.set(clientId, mapId);
        room.settings.mapId = resolveVotedMap(room);
        broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
        return;
      }

      if (msg.type === 'room:reroll_votes') {
        if (room.hostId !== clientId || room.status !== 'lobby') return;
        room.voteCandidates = pickVoteCandidates();
        room.mapVotes.clear();
        room.settings.mapId = room.voteCandidates[0];
        broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
        return;
      }

      if (msg.type === 'room:update_settings') {
        if (room.hostId !== clientId || room.status === 'playing') return;
        const nextFormat = msg.settings.format
          ? normalizeFormat(msg.settings.format)
          : msg.settings.mode
            ? normalizeFormat(undefined, msg.settings.mode)
            : room.settings.format;
        const nextMode = modeFromFormat(nextFormat);
        const nextMap: MapId = msg.settings.mapId
          ? normalizeMapId(msg.settings.mapId)
          : room.settings.mapId;
        room.settings = {
          ...room.settings,
          ...msg.settings,
          format: nextFormat,
          mode: nextMode,
          mapId: nextMap,
          maxPlayers: Math.max(2, Math.min(12, msg.settings.maxPlayers ?? room.settings.maxPlayers)),
          botCount: Math.max(0, Math.min(6, msg.settings.botCount ?? room.settings.botCount)),
          roundTimeSec: Math.max(60, Math.min(600, msg.settings.roundTimeSec ?? room.settings.roundTimeSec)),
          lowGravity: Boolean(msg.settings.lowGravity ?? room.settings.lowGravity),
          headshotOnly: Boolean(msg.settings.headshotOnly ?? room.settings.headshotOnly),
        };
        if (msg.settings.mapId && !room.voteCandidates.includes(nextMap)) {
          room.voteCandidates[0] = nextMap;
        }
        syncBotsInRoom(room);
        autoBalanceTeams(room);
        broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
        return;
      }

      if (msg.type === 'room:set_team') {
        if (!isTeamMode(room.settings.mode) || room.status === 'playing') return;
        if (msg.team === 'alpha' || msg.team === 'bravo') {
          player.team = msg.team;
          broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
        }
        return;
      }

      if (msg.type === 'room:set_weapon') {
        if (WEAPONS[msg.weaponId]) {
          player.weaponId = msg.weaponId;
          broadcastRoom(room, { type: 'room:state', room: serializeRoom(room) });
        }
        return;
      }

      if (msg.type === 'room:start' || msg.type === 'room:rematch') {
        if (room.hostId !== clientId) return;
        if (room.settings.mode !== 'coop' && room.players.size < 2) {
          sendTo(ws, {
            type: 'room:error',
            message: 'Need at least 2 players (invite friends or add Practice Bots) to start.',
          });
          return;
        }
        startRound(room);
        return;
      }

      if (msg.type === 'player:state') {
        if (typeof msg.matchId === 'string' && msg.matchId !== room.matchId) return;
        if (typeof msg.roundId === 'number' && msg.roundId !== room.roundNumber) return;
        if (!player.alive && !player.downed) return;
        if (room.status === 'playing' || room.status === 'countdown') {
          if (room.status === 'playing') {
            const mapData = generateVoxelMap(room.settings.mapId);
            const maxH = Math.max(12, mapData.sizeY - 3);
            const bound = mapData.arenaHalf;
            if (Number.isFinite(msg.x)) player.x = Math.max(-bound, Math.min(bound, Number(msg.x)));
            if (Number.isFinite(msg.y)) player.y = Math.max(0, Math.min(maxH, Number(msg.y)));
            if (Number.isFinite(msg.z)) player.z = Math.max(-bound, Math.min(bound, Number(msg.z)));
          }
          if (Number.isFinite(msg.yaw)) player.yaw = Number(msg.yaw);
          if (Number.isFinite(msg.pitch)) player.pitch = Math.max(-1.55, Math.min(1.55, Number(msg.pitch)));
          player.crouching = Boolean(msg.crouching) || player.downed;
          player.sprinting = player.downed ? false : Boolean(msg.sprinting);
          player.reviving = player.downed ? false : Boolean(msg.reviving);
          if (WEAPONS[msg.weaponId] && player.weaponId !== 'plasma') {
            player.weaponId = msg.weaponId;
          }
        }
        return;
      }

      if (msg.type === 'player:shoot') {
        processShot(room, player, msg.origin, msg.directions, msg.weaponId, msg.roundId, msg.matchId);
        return;
      }

      if (msg.type === 'chat:send') {
        const text = (msg.text || '').trim().slice(0, 140);
        if (!text) return;
        broadcastRoom(room, {
          type: 'chat:message',
          id: makeId('msg_'),
          sender: player.name,
          team: player.team,
          text,
          timestamp: Date.now(),
        });
      }
      } catch (err) {
        console.warn('[ws] message handler error:', (err as Error)?.message ?? err);
      }
    });

    ws.on('close', () => {
      if (clients.get(client.id) === client) {
        removeClientFromRoom(client, false);
        clients.delete(client.id);
      }
    });
  });

  if (process.env.NODE_ENV !== 'production') {
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.resolve(__dirname, 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`BlockOps multiplayer server listening on http://0.0.0.0:${PORT}`);
  });
}

bootstrap().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
