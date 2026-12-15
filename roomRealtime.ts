/* =========================================================================
   Svara Realtime Room Transport & Cloud Audio Storage Abstraction
   - Primary transport: WebSocketRoomTransport (/ws/rooms on server.ts)
   - Automatic fallback: LocalBroadcastRoomTransport (BroadcastChannel + localStorage)
   - Easily swappable for Supabase Realtime, Firebase, PartyKit, S3/R2, etc.
   ========================================================================= */

function normalizeMediaBaseUrl(raw: unknown): string {
  if (typeof raw !== 'string') return '';
  const trimmed = raw.trim();
  if (!trimmed) return '';
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') return '';
    return parsed.toString().replace(/\/+$/, '');
  } catch {
    return '';
  }
}

const envMediaBase =
  typeof import.meta !== 'undefined' &&
  (import.meta as unknown as { env?: Record<string, string | undefined> }).env
    ? (import.meta as unknown as { env?: Record<string, string | undefined> }).env?.VITE_MEDIA_BASE_URL
    : '';

export const MEDIA_BASE_URL: string = normalizeMediaBaseUrl(envMediaBase);

let cachedRuntimeMediaBaseUrl: string | null = null;

export async function fetchRuntimeMediaBaseUrl(): Promise<string> {
  if (cachedRuntimeMediaBaseUrl !== null) {
    return cachedRuntimeMediaBaseUrl;
  }
  try {
    const res = await fetch('/api/config', { cache: 'no-store' });
    if (res.ok) {
      const data = (await res.json().catch(() => null)) as { mediaBaseUrl?: unknown } | null;
      const fromServer = normalizeMediaBaseUrl(data?.mediaBaseUrl);
      if (fromServer) {
        cachedRuntimeMediaBaseUrl = fromServer;
        return fromServer;
      }
    }
  } catch {
    // Offline or static host without /api/config — fall back to build-time env or local audio
  }
  cachedRuntimeMediaBaseUrl = MEDIA_BASE_URL;
  return MEDIA_BASE_URL;
}

export interface RoomTrackDescriptor {
  id: string;
  source: 'curated' | 'room-audio';
  title: string;
  artist: string;
  paletteId?: string;
  audioUrl?: string;
  duration: number;
  fileSize?: number;
  sharedBy?: string;
  sharedAt?: number;
  localBlob?: Blob;
}

export interface RoomPlaybackState {
  track: RoomTrackDescriptor;
  isPlaying: boolean;
  startedAtServerTime: number;
  trackPositionAtStart: number;
  revision: number;
}

export interface RoomListener {
  id: string;
  name: string;
  color: string;
  joinedAt: number;
  isHost: boolean;
}

export interface RoomNote {
  id: string;
  text: string;
  author: string;
  tone: string;
  moodTag: string;
  authorClientId?: string;
  createdAt: number;
}

export interface RoomSnapshot {
  code: string;
  hostId: string;
  controlMode: 'open' | 'host';
  playback: RoomPlaybackState;
  historyCount: number;
  sharedPool: RoomTrackDescriptor[];
  notes: RoomNote[];
  listeners: RoomListener[];
}

export interface RoomCallbacks {
  onJoined: (payload: { clientId: string; room: RoomSnapshot; transportMode: 'websocket' | 'local' }) => void;
  onLeft: () => void;
  onPlaybackSync: (payload: {
    playback: RoomPlaybackState;
    historyCount: number;
    actorName?: string;
    action?: string;
  }) => void;
  onPresence: (payload: {
    hostId: string;
    listeners: RoomListener[];
    joinedName?: string | null;
    leftName?: string | null;
  }) => void;
  onModeUpdated: (controlMode: 'open' | 'host') => void;
  onPoolUpdated: (payload: { sharedPool: RoomTrackDescriptor[]; addedTrack?: RoomTrackDescriptor }) => void;
  onRipple: (payload: { id: string; vibe: string; senderName: string; color: string }) => void;
  onNoteAdded: (note: RoomNote) => void;
  onNoteRemoved: (id: string) => void;
  onBlobSynced?: (trackIds: string[]) => void;
  onError: (message: string) => void;
}

const POETIC_ADJECTIVES = [
  'Lunar',
  'Velvet',
  'Saffron',
  'Quiet',
  'Silver',
  'Misty',
  'Amber',
  'Drift',
  'Indigo',
  'Still',
  'Cedar',
  'Petal',
];

const POETIC_NOUNS = [
  'Lantern',
  'Rain',
  'Tide',
  'Echo',
  'Cloud',
  'Harbor',
  'Breeze',
  'Raga',
  'Glow',
  'Meadow',
  'Horizon',
  'Shimmer',
];

export function generatePoeticAlias(): string {
  const adj = POETIC_ADJECTIVES[Math.floor(Math.random() * POETIC_ADJECTIVES.length)];
  const noun = POETIC_NOUNS[Math.floor(Math.random() * POETIC_NOUNS.length)];
  return `${adj} ${noun}`;
}

const LOCAL_ROOM_STORAGE_PREFIX = 'svara_local_room_v1:';
const LOCAL_CHANNEL_NAME = 'svara_room_sync_v1';
const LOCAL_MAX_ROOM_TRACKS = 50;
const LOCAL_COLORS = [
  '#A8C7FA',
  '#F5CE7A',
  '#F0AEAA',
  '#8AD6B4',
  '#CBB8FF',
  '#F5BD6B',
  '#9CE0CD',
  '#F5A3B5',
];

/**
 * Local/BroadcastChannel fallback transport so room sync, presence, notes,
 * and vibe ripples work immediately across browser tabs even without a server.
 */
class LocalBroadcastRoomTransport {
  private channel: BroadcastChannel | null = null;
  private clientId = `loc-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;
  private roomCode: string | null = null;
  private displayName = 'Listener';
  private callbacks: RoomCallbacks;
  private localBlobs = new Map<string, Blob>();

  constructor(callbacks: RoomCallbacks) {
    this.callbacks = callbacks;
    if (typeof BroadcastChannel !== 'undefined') {
      this.channel = new BroadcastChannel(LOCAL_CHANNEL_NAME);
      this.channel.onmessage = (ev) => this.handleBroadcast(ev.data);
    }
  }

  getClientId() {
    return this.clientId;
  }

  getLocalBlob(trackId: string): Blob | undefined {
    return this.localBlobs.get(trackId);
  }

  private readRoom(code: string): (RoomSnapshot & { history?: RoomTrackDescriptor[] }) | null {
    try {
      const raw = localStorage.getItem(LOCAL_ROOM_STORAGE_PREFIX + code);
      return raw ? JSON.parse(raw) : null;
    } catch {
      return null;
    }
  }

  private writeRoom(code: string, data: RoomSnapshot & { history?: RoomTrackDescriptor[] }) {
    try {
      const sanitizedPool = data.sharedPool.map(({ localBlob: _b, ...rest }) => rest);
      localStorage.setItem(
        LOCAL_ROOM_STORAGE_PREFIX + code,
        JSON.stringify({ ...data, sharedPool: sanitizedPool })
      );
    } catch {
      // Ignore storage quota errors in fallback mode
    }
  }

  private post(payload: Record<string, unknown>) {
    if (this.channel && this.roomCode) {
      try {
        this.channel.postMessage({ ...payload, roomCode: this.roomCode, senderId: this.clientId });
      } catch {
        // Ignore cross-tab channel errors
      }
    }
  }

  private broadcastAllLocalBlobs(targetClientId?: string, requestedIds?: Set<string>) {
    if (this.localBlobs.size === 0) return;
    const blobs: Array<{ id: string; blob: Blob }> = [];
    this.localBlobs.forEach((blob, id) => {
      if (requestedIds && requestedIds.size > 0 && !requestedIds.has(id)) return;
      if (blob instanceof Blob) {
        blobs.push({ id, blob });
      }
    });
    if (blobs.length === 0) return;
    this.post({
      type: 'room:blob_sync',
      blobs,
      targetClientId,
    });
  }

  private requestMissingBlobs(trackIds: string[]) {
    const missing = Array.from(
      new Set(trackIds.filter((id) => typeof id === 'string' && id && !this.localBlobs.has(id)))
    );
    if (missing.length === 0) return;
    this.post({
      type: 'room:blob_request',
      trackIds: missing,
      requesterId: this.clientId,
    });
  }

  private handleBroadcast(msg: Record<string, unknown>) {
    if (!msg || !this.roomCode || msg.roomCode !== this.roomCode || msg.senderId === this.clientId) {
      return;
    }
    const type = String(msg.type || '');
    if (type === 'playback:sync' && msg.playback) {
      const playback = msg.playback as RoomPlaybackState;
      if (msg.trackBlob instanceof Blob && playback.track?.id) {
        this.localBlobs.set(playback.track.id, msg.trackBlob);
      } else if (
        playback.track?.source === 'room-audio' &&
        playback.track?.id &&
        !this.localBlobs.has(playback.track.id)
      ) {
        this.requestMissingBlobs([playback.track.id]);
      }
      this.callbacks.onPlaybackSync({
        playback,
        historyCount: Number(msg.historyCount) || 0,
        actorName: typeof msg.actorName === 'string' ? msg.actorName : undefined,
        action: typeof msg.action === 'string' ? msg.action : undefined,
      });
    } else if (type === 'room:presence' && Array.isArray(msg.listeners)) {
      const joinedName = typeof msg.joinedName === 'string' ? msg.joinedName : null;
      if (joinedName && this.localBlobs.size > 0) {
        this.broadcastAllLocalBlobs(
          typeof msg.senderId === 'string' ? msg.senderId : undefined
        );
      }
      this.callbacks.onPresence({
        hostId: String(msg.hostId || ''),
        listeners: msg.listeners as RoomListener[],
        joinedName,
        leftName: typeof msg.leftName === 'string' ? msg.leftName : null,
      });
    } else if (type === 'room:blob_request') {
      const requestedList = Array.isArray(msg.trackIds)
        ? (msg.trackIds as unknown[]).filter((id): id is string => typeof id === 'string' && id.length > 0)
        : [];
      const requestedSet = requestedList.length > 0 ? new Set(requestedList) : undefined;
      this.broadcastAllLocalBlobs(
        typeof msg.requesterId === 'string' ? msg.requesterId : undefined,
        requestedSet
      );
    } else if (type === 'room:blob_sync' && Array.isArray(msg.blobs)) {
      if (typeof msg.targetClientId === 'string' && msg.targetClientId && msg.targetClientId !== this.clientId) {
        return;
      }
      const syncedIds: string[] = [];
      for (const entry of msg.blobs as Array<{ id?: unknown; blob?: unknown }>) {
        if (entry && typeof entry.id === 'string' && entry.id && entry.blob instanceof Blob) {
          const hadBlob = this.localBlobs.has(entry.id);
          this.localBlobs.set(entry.id, entry.blob);
          if (!hadBlob) syncedIds.push(entry.id);
        }
      }
      if (syncedIds.length > 0) {
        this.callbacks.onBlobSynced?.(syncedIds);
      }
    } else if (type === 'room:mode_updated') {
      this.callbacks.onModeUpdated(msg.controlMode === 'host' ? 'host' : 'open');
    } else if (type === 'room:pool_updated' && Array.isArray(msg.sharedPool)) {
      const addedTrack = msg.addedTrack as RoomTrackDescriptor | undefined;
      const syncedIds: string[] = [];
      if (msg.addedTrackBlob instanceof Blob && addedTrack?.id) {
        const hadBlob = this.localBlobs.has(addedTrack.id);
        this.localBlobs.set(addedTrack.id, msg.addedTrackBlob);
        if (!hadBlob) syncedIds.push(addedTrack.id);
      }
      for (const item of msg.sharedPool as RoomTrackDescriptor[]) {
        if (item?.id && item.localBlob instanceof Blob) {
          const hadBlob = this.localBlobs.has(item.id);
          this.localBlobs.set(item.id, item.localBlob);
          if (!hadBlob) syncedIds.push(item.id);
        }
      }
      this.callbacks.onPoolUpdated({
        sharedPool: msg.sharedPool as RoomTrackDescriptor[],
        addedTrack,
      });
      if (syncedIds.length > 0) {
        this.callbacks.onBlobSynced?.(syncedIds);
      }
    } else if (type === 'ripple:pulse') {
      this.callbacks.onRipple({
        id: String(msg.id || Date.now()),
        vibe: String(msg.vibe || 'glow'),
        senderName: String(msg.senderName || 'Listener'),
        color: String(msg.color || '#A8C7FA'),
      });
    } else if (type === 'note:added' && msg.note) {
      this.callbacks.onNoteAdded(msg.note as RoomNote);
    } else if (type === 'note:removed' && typeof msg.id === 'string') {
      this.callbacks.onNoteRemoved(msg.id);
    }
  }

  createRoom(opts: {
    name: string;
    controlMode: 'open' | 'host';
    initialTrack: RoomTrackDescriptor;
    isPlaying: boolean;
    position: number;
  }) {
    const words = ['MOON', 'MIST', 'SAGE', 'DUSK', 'SILK', 'RAIN', 'NOOR', 'CALM'];
    const code = `${words[Math.floor(Math.random() * words.length)]}-${Math.floor(10 + Math.random() * 90)}`;
    const now = Date.now();
    this.roomCode = code;
    this.displayName = opts.name || generatePoeticAlias();

    const listener: RoomListener = {
      id: this.clientId,
      name: this.displayName,
      color: LOCAL_COLORS[0],
      joinedAt: now,
      isHost: true,
    };

    const snapshot: RoomSnapshot & { history: RoomTrackDescriptor[] } = {
      code,
      hostId: this.clientId,
      controlMode: opts.controlMode,
      playback: {
        track: opts.initialTrack,
        isPlaying: opts.isPlaying,
        startedAtServerTime: now,
        trackPositionAtStart: opts.position || 0,
        revision: 1,
      },
      historyCount: 0,
      history: [],
      sharedPool: [],
      notes: [],
      listeners: [listener],
    };

    this.writeRoom(code, snapshot);
    this.callbacks.onJoined({ clientId: this.clientId, room: snapshot, transportMode: 'local' });
  }

  joinRoom(codeRaw: string, name: string) {
    const code = codeRaw.trim().toUpperCase().replace(/[^A-Z0-9-]/g, '');
    const room = this.readRoom(code);
    if (!room) {
      this.callbacks.onError(`No local room found for "${code}"`);
      return;
    }
    this.roomCode = code;
    this.displayName = name || generatePoeticAlias();
    const existingIdx = room.listeners.findIndex((l) => l.id === this.clientId);
    const listener: RoomListener = {
      id: this.clientId,
      name: this.displayName,
      color: LOCAL_COLORS[room.listeners.length % LOCAL_COLORS.length],
      joinedAt: Date.now(),
      isHost: room.listeners.length === 0 || room.hostId === this.clientId,
    };
    if (existingIdx >= 0) room.listeners[existingIdx] = listener;
    else room.listeners.push(listener);

    this.writeRoom(code, room);
    this.callbacks.onJoined({ clientId: this.clientId, room, transportMode: 'local' });
    this.post({
      type: 'room:presence',
      hostId: room.hostId,
      listeners: room.listeners,
      joinedName: listener.name,
    });
    const neededBlobIds: string[] = [];
    if (room.playback?.track?.source === 'room-audio' && room.playback.track.id) {
      neededBlobIds.push(room.playback.track.id);
    }
    if (Array.isArray(room.sharedPool)) {
      for (const item of room.sharedPool) {
        if (item?.source === 'room-audio' && item.id) {
          neededBlobIds.push(item.id);
        }
      }
    }
    if (neededBlobIds.length > 0) {
      this.requestMissingBlobs(neededBlobIds);
    }
  }

  leaveRoom() {
    if (!this.roomCode) return;
    const room = this.readRoom(this.roomCode);
    if (room) {
      const leaving = room.listeners.find((l) => l.id === this.clientId);
      room.listeners = room.listeners.filter((l) => l.id !== this.clientId);
      if (room.hostId === this.clientId && room.listeners.length > 0) {
        room.hostId = room.listeners[0].id;
        room.listeners[0].isHost = true;
      }
      this.writeRoom(this.roomCode, room);
      this.post({
        type: 'room:presence',
        hostId: room.hostId,
        listeners: room.listeners,
        leftName: leaving?.name || null,
      });
    }
    this.roomCode = null;
    this.callbacks.onLeft();
  }

  send(msg: Record<string, unknown>) {
    if (!this.roomCode) return;
    const room = this.readRoom(this.roomCode);
    if (!room) return;
    const now = Date.now();
    const type = String(msg.type || '');
    const canControl = room.controlMode === 'open' || room.hostId === this.clientId;

    if (type === 'room:mode') {
      if (room.hostId !== this.clientId) return;
      room.controlMode = msg.controlMode === 'host' ? 'host' : 'open';
      this.writeRoom(this.roomCode, room);
      this.callbacks.onModeUpdated(room.controlMode);
      this.post({ type: 'room:mode_updated', controlMode: room.controlMode });
      return;
    }

    if (type === 'playback:set' && msg.track) {
      if (!canControl) {
        this.callbacks.onError('Host-Led mode is active');
        return;
      }
      const nextTrack = msg.track as RoomTrackDescriptor;
      room.history = Array.isArray(room.history) ? room.history : [];
      if (msg.pushHistory !== false && room.playback.track && room.playback.track.id !== nextTrack.id) {
        room.history.push(room.playback.track);
        if (room.history.length > 30) room.history.shift();
      }
      room.historyCount = room.history.length;
      room.playback = {
        track: nextTrack,
        isPlaying: msg.isPlaying !== false,
        startedAtServerTime: now,
        trackPositionAtStart: Number(msg.position) || 0,
        revision: room.playback.revision + 1,
      };
      this.writeRoom(this.roomCode, room);
      const syncPayload = {
        playback: room.playback,
        historyCount: room.historyCount,
        actorName: this.displayName,
        action: String(msg.action || 'track'),
      };
      this.callbacks.onPlaybackSync(syncPayload);
      this.post({
        type: 'playback:sync',
        ...syncPayload,
        trackBlob: this.localBlobs.get(nextTrack.id),
      });
      return;
    }

    if (type === 'playback:prev') {
      if (!canControl) return;
      room.history = Array.isArray(room.history) ? room.history : [];
      const prev = room.history.pop();
      if (!prev) return;
      room.historyCount = room.history.length;
      room.playback = {
        track: prev,
        isPlaying: true,
        startedAtServerTime: now,
        trackPositionAtStart: 0,
        revision: room.playback.revision + 1,
      };
      this.writeRoom(this.roomCode, room);
      const syncPayload = {
        playback: room.playback,
        historyCount: room.historyCount,
        actorName: this.displayName,
        action: 'prev',
      };
      this.callbacks.onPlaybackSync(syncPayload);
      this.post({
        type: 'playback:sync',
        ...syncPayload,
        trackBlob: this.localBlobs.get(prev.id),
      });
      return;
    }

    if (type === 'playback:toggle') {
      if (!canControl) return;
      const nextPlaying =
        typeof msg.isPlaying === 'boolean' ? msg.isPlaying : !room.playback.isPlaying;
      const pos = Number.isFinite(Number(msg.position))
        ? Number(msg.position)
        : room.playback.trackPositionAtStart;
      room.playback = {
        ...room.playback,
        isPlaying: nextPlaying,
        startedAtServerTime: now,
        trackPositionAtStart: pos,
        revision: room.playback.revision + 1,
      };
      this.writeRoom(this.roomCode, room);
      const syncPayload = {
        playback: room.playback,
        historyCount: room.historyCount,
        actorName: this.displayName,
        action: nextPlaying ? 'play' : 'pause',
      };
      this.callbacks.onPlaybackSync(syncPayload);
      this.post({ type: 'playback:sync', ...syncPayload });
      return;
    }

    if (type === 'playback:seek') {
      if (!canControl) return;
      const pos = Number(msg.position);
      if (!Number.isFinite(pos) || pos < 0) return;
      room.playback = {
        ...room.playback,
        startedAtServerTime: now,
        trackPositionAtStart: pos,
        revision: room.playback.revision + 1,
      };
      this.writeRoom(this.roomCode, room);
      const syncPayload = {
        playback: room.playback,
        historyCount: room.historyCount,
        actorName: this.displayName,
        action: 'seek',
      };
      this.callbacks.onPlaybackSync(syncPayload);
      this.post({ type: 'playback:sync', ...syncPayload });
      return;
    }

    if (type === 'ripple:send') {
      const me = room.listeners.find((l) => l.id === this.clientId);
      const ripple = {
        id: `rip-${now}`,
        vibe: String(msg.vibe || 'glow'),
        senderName: this.displayName,
        color: me?.color || '#A8C7FA',
      };
      this.callbacks.onRipple(ripple);
      this.post({ type: 'ripple:pulse', ...ripple });
      return;
    }

    if (type === 'note:add') {
      const note: RoomNote = {
        id: String(msg.id || `rnote-${now}`),
        text: String(msg.text || '').slice(0, 140),
        author: String(msg.author || this.displayName).slice(0, 28),
        tone: String(msg.tone || 'moon'),
        moodTag: String(msg.moodTag || ''),
        authorClientId: this.clientId,
        createdAt: now,
      };
      if (!note.text || room.notes.some((n) => n.id === note.id)) return;
      room.notes.unshift(note);
      this.writeRoom(this.roomCode, room);
      this.callbacks.onNoteAdded(note);
      this.post({ type: 'note:added', note });
      return;
    }

    if (type === 'note:remove' && typeof msg.id === 'string') {
      room.notes = room.notes.filter((n) => n.id !== msg.id);
      this.writeRoom(this.roomCode, room);
      this.callbacks.onNoteRemoved(msg.id);
      this.post({ type: 'note:removed', id: msg.id });
    }
  }

  shareTrackLocally(track: {
    id: string;
    title: string;
    paletteId?: string;
    duration: number;
    fileSize?: number;
    blob: Blob;
  }): RoomTrackDescriptor | null {
    if (!this.roomCode) return null;
    const room = this.readRoom(this.roomCode);
    if (!room) return null;
    this.localBlobs.set(track.id, track.blob);
    const existing = room.sharedPool.find((t) => t.id === track.id);
    if (existing) {
      this.post({
        type: 'room:pool_updated',
        sharedPool: room.sharedPool,
        addedTrack: existing,
        addedTrackBlob: track.blob,
      });
      return existing;
    }
    if (room.sharedPool.length >= LOCAL_MAX_ROOM_TRACKS) {
      this.callbacks.onError(`Room audio pool is full (${LOCAL_MAX_ROOM_TRACKS}/${LOCAL_MAX_ROOM_TRACKS})`);
      return null;
    }

    const descriptor: RoomTrackDescriptor = {
      id: track.id,
      source: 'room-audio',
      title: track.title,
      artist: `Shared by ${this.displayName}`,
      paletteId: track.paletteId || 'midnight-cobalt',
      duration: track.duration || 180,
      fileSize: track.fileSize || track.blob.size,
      sharedBy: this.displayName,
      sharedAt: Date.now(),
    };
    room.sharedPool.unshift(descriptor);
    this.writeRoom(this.roomCode, room);
    this.callbacks.onPoolUpdated({ sharedPool: room.sharedPool, addedTrack: descriptor });
    this.post({
      type: 'room:pool_updated',
      sharedPool: room.sharedPool,
      addedTrack: descriptor,
      addedTrackBlob: track.blob,
    });
    return descriptor;
  }

  destroy() {
    this.leaveRoom();
    if (this.channel) {
      this.channel.close();
      this.channel = null;
    }
  }
}

/**
 * Primary Room Client: attempts real WebSocket server sync first (/ws/rooms),
 * computes accurate server clock offset, auto-reconnects on transient drops,
 * and falls back cleanly to LocalBroadcastRoomTransport if offline/static.
 */
export function createRoomClient(callbacks: RoomCallbacks) {
  let ws: WebSocket | null = null;
  let localFallback: LocalBroadcastRoomTransport | null = null;
  let activeMode: 'websocket' | 'local' = 'websocket';
  let serverClockOffsetMs = 0;
  let clientId: string | null = null;
  let activeRoomCode: string | null = null;
  let activeDisplayName = '';
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let pingTimer: ReturnType<typeof setInterval> | null = null;
  let reconnectAttempt = 0;
  let manualLeave = false;

  const getWsUrl = () => {
    const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    return `${proto}//${window.location.host}/ws/rooms`;
  };

  const ensureLocalFallback = () => {
    if (!localFallback) {
      localFallback = new LocalBroadcastRoomTransport(callbacks);
    }
    return localFallback;
  };

  const updateClockFromServer = (serverTime: unknown, clientSentAt?: number) => {
    const srv = Number(serverTime);
    if (!Number.isFinite(srv) || srv <= 0) return;
    const now = Date.now();
    if (typeof clientSentAt === 'number' && clientSentAt > 0) {
      const rtt = Math.max(0, now - clientSentAt);
      const estimatedServerNow = srv + rtt / 2;
      serverClockOffsetMs = estimatedServerNow - now;
    } else if (serverClockOffsetMs === 0) {
      serverClockOffsetMs = srv - now;
    }
  };

  const clearReconnectTimer = () => {
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
  };

  const clearPingTimer = () => {
    if (pingTimer) {
      clearInterval(pingTimer);
      pingTimer = null;
    }
  };

  const startPingTimer = (socket: WebSocket) => {
    clearPingTimer();
    pingTimer = setInterval(() => {
      if (ws !== socket || socket.readyState !== WebSocket.OPEN) {
        clearPingTimer();
        return;
      }
      try {
        socket.send(JSON.stringify({ type: 'ping', clientSentAt: Date.now() }));
      } catch {
        clearPingTimer();
      }
    }, 25000);
  };

  const scheduleReconnect = () => {
    if (manualLeave || !activeRoomCode || activeMode !== 'websocket') return;
    clearReconnectTimer();
    const delay = Math.min(8000, 900 * Math.pow(1.6, reconnectAttempt++));
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      if (manualLeave || !activeRoomCode || activeMode !== 'websocket') return;
      const rejoinCode = activeRoomCode;
      connectWebSocket(
        () => {
          ws?.send(
            JSON.stringify({
              type: 'room:join',
              code: rejoinCode,
              name: activeDisplayName,
            })
          );
        },
        () => {
          // Stay in websocket mode and keep retrying with backoff if temporarily offline
          scheduleReconnect();
        }
      );
    }, delay);
  };

  const connectWebSocket = (onOpenAction: () => void, onFallback: () => void) => {
    clearReconnectTimer();
    if (ws && ws.readyState === WebSocket.OPEN) {
      onOpenAction();
      return;
    }
    clearPingTimer();
    if (ws) {
      const oldSocket = ws;
      ws = null;
      try {
        oldSocket.close();
      } catch {
        // ignore
      }
    }

    let opened = false;
    let settled = false;
    let connectTimeout: ReturnType<typeof setTimeout> | null = null;

    const triggerFallback = () => {
      if (settled) return;
      settled = true;
      if (connectTimeout) {
        clearTimeout(connectTimeout);
        connectTimeout = null;
      }
      onFallback();
    };

    try {
      const socket = new WebSocket(getWsUrl());
      ws = socket;

      connectTimeout = setTimeout(() => {
        if (!opened) {
          if (ws === socket) ws = null;
          try {
            socket.close();
          } catch {
            // ignore
          }
          triggerFallback();
        }
      }, 2800);

      socket.onopen = () => {
        opened = true;
        settled = true;
        reconnectAttempt = 0;
        activeMode = 'websocket';
        if (connectTimeout) clearTimeout(connectTimeout);
        socket.send(JSON.stringify({ type: 'ping', clientSentAt: Date.now() }));
        startPingTimer(socket);
        onOpenAction();
      };

      socket.onmessage = (event) => {
        let msg: Record<string, unknown>;
        try {
          msg = JSON.parse(String(event.data));
        } catch {
          return;
        }
        const type = String(msg.type || '');
        if (type === 'pong') {
          updateClockFromServer(msg.serverTime, Number(msg.clientSentAt));
          return;
        }
        updateClockFromServer(msg.serverTime);

        if (type === 'room:joined' && msg.room) {
          clientId = String(msg.clientId || '');
          const room = msg.room as RoomSnapshot;
          activeRoomCode = room.code;
          callbacks.onJoined({ clientId, room, transportMode: 'websocket' });
        } else if (type === 'room:left') {
          activeRoomCode = null;
          clearPingTimer();
          callbacks.onLeft();
        } else if (type === 'playback:sync' && msg.playback) {
          callbacks.onPlaybackSync({
            playback: msg.playback as RoomPlaybackState,
            historyCount: Number(msg.historyCount) || 0,
            actorName: typeof msg.actorName === 'string' ? msg.actorName : undefined,
            action: typeof msg.action === 'string' ? msg.action : undefined,
          });
        } else if (type === 'room:presence' && Array.isArray(msg.listeners)) {
          callbacks.onPresence({
            hostId: String(msg.hostId || ''),
            listeners: msg.listeners as RoomListener[],
            joinedName: typeof msg.joinedName === 'string' ? msg.joinedName : null,
            leftName: typeof msg.leftName === 'string' ? msg.leftName : null,
          });
        } else if (type === 'room:mode_updated') {
          callbacks.onModeUpdated(msg.controlMode === 'host' ? 'host' : 'open');
        } else if (type === 'room:pool_updated' && Array.isArray(msg.sharedPool)) {
          callbacks.onPoolUpdated({
            sharedPool: msg.sharedPool as RoomTrackDescriptor[],
            addedTrack: msg.addedTrack as RoomTrackDescriptor | undefined,
          });
        } else if (type === 'ripple:pulse') {
          callbacks.onRipple({
            id: String(msg.id || Date.now()),
            vibe: String(msg.vibe || 'glow'),
            senderName: String(msg.senderName || 'Listener'),
            color: String(msg.color || '#A8C7FA'),
          });
        } else if (type === 'note:added' && msg.note) {
          callbacks.onNoteAdded(msg.note as RoomNote);
        } else if (type === 'note:removed' && typeof msg.id === 'string') {
          callbacks.onNoteRemoved(msg.id);
        } else if (type === 'room:error' && typeof msg.message === 'string') {
          callbacks.onError(msg.message);
          if (msg.message.startsWith('No active room found')) {
            if (reconnectTimer) {
              clearTimeout(reconnectTimer);
              reconnectTimer = null;
            }
            const hadActiveRoom = Boolean(activeRoomCode);
            activeRoomCode = null;
            if (hadActiveRoom) {
              callbacks.onLeft();
            }
          }
        }
      };

      socket.onerror = () => {
        if (!opened) triggerFallback();
      };

      socket.onclose = () => {
        if (ws && ws !== socket) return;
        clearPingTimer();
        if (ws === socket) ws = null;
        if (!opened) {
          triggerFallback();
          return;
        }
        if (!manualLeave && activeRoomCode && activeMode === 'websocket') {
          scheduleReconnect();
        }
      };
    } catch {
      triggerFallback();
    }
  };

  return {
    getMode: () => activeMode,
    getServerNow: () => Date.now() + serverClockOffsetMs,
    getClientId: () =>
      activeMode === 'local' ? localFallback?.getClientId() || null : clientId,

    createRoom(opts: {
      name: string;
      controlMode: 'open' | 'host';
      initialTrack: RoomTrackDescriptor;
      isPlaying: boolean;
      position: number;
    }) {
      manualLeave = false;
      clearReconnectTimer();
      activeDisplayName = opts.name || generatePoeticAlias();
      connectWebSocket(
        () => {
          ws?.send(
            JSON.stringify({
              type: 'room:create',
              name: activeDisplayName,
              controlMode: opts.controlMode,
              initialTrack: opts.initialTrack,
              isPlaying: opts.isPlaying,
              position: opts.position,
            })
          );
        },
        () => {
          activeMode = 'local';
          ensureLocalFallback().createRoom({ ...opts, name: activeDisplayName });
        }
      );
    },

    joinRoom(code: string, name: string) {
      manualLeave = false;
      clearReconnectTimer();
      activeDisplayName = name || generatePoeticAlias();
      connectWebSocket(
        () => {
          ws?.send(
            JSON.stringify({
              type: 'room:join',
              code,
              name: activeDisplayName,
            })
          );
        },
        () => {
          activeMode = 'local';
          ensureLocalFallback().joinRoom(code, activeDisplayName);
        }
      );
    },

    leaveRoom() {
      manualLeave = true;
      clearReconnectTimer();
      clearPingTimer();
      activeRoomCode = null;
      if (activeMode === 'local' && localFallback) {
        localFallback.leaveRoom();
        return;
      }
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: 'room:leave' }));
      } else {
        if (ws && ws.readyState === WebSocket.CONNECTING) {
          try {
            ws.close();
          } catch {
            // ignore
          }
          ws = null;
        }
        callbacks.onLeft();
      }
    },

    send(msg: Record<string, unknown>) {
      if (activeMode === 'local' && localFallback) {
        localFallback.send(msg);
        return;
      }
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(msg));
      }
    },

    /**
     * Cloud Audio Storage Adapter:
     * Uploads a saved MP3 blob to the room's HTTP audio endpoint (replaceable
     * with S3/R2/Supabase/Firebase signed upload URLs), or stores locally in fallback mode.
     */
    async shareSavedTrack(
      roomCode: string,
      savedTrack: {
        id: string;
        title: string;
        fileName?: string;
        mimeType?: string;
        paletteId?: string;
        duration: number;
        fileSize?: number;
        blob: Blob;
      }
    ): Promise<RoomTrackDescriptor | null> {
      if (activeMode === 'local' && localFallback) {
        return localFallback.shareTrackLocally(savedTrack);
      }
      if (!clientId) {
        throw new Error('Not connected to room');
      }
      const res = await fetch(`/api/rooms/${encodeURIComponent(roomCode)}/audio`, {
        method: 'POST',
        headers: {
          'Content-Type': savedTrack.mimeType || 'audio/mpeg',
          'X-Client-Id': clientId,
          'X-Track-Id': savedTrack.id,
          'X-Track-Title': encodeURIComponent(savedTrack.title || 'Shared Audio'),
          'X-Track-Filename': encodeURIComponent(savedTrack.fileName || 'track.mp3'),
          'X-Track-Palette': savedTrack.paletteId || 'midnight-cobalt',
          'X-Track-Duration': String(savedTrack.duration || 180),
        },
        body: savedTrack.blob,
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        throw new Error(data.error || 'Could not share track to room');
      }
      return (data.track as RoomTrackDescriptor) || null;
    },

    resolveLocalFallbackBlob(trackId: string): Blob | undefined {
      return localFallback?.getLocalBlob(trackId);
    },

    destroy() {
      manualLeave = true;
      clearReconnectTimer();
      clearPingTimer();
      if (ws) {
        try {
          ws.close();
        } catch {
          // ignore
        }
        ws = null;
      }
      if (localFallback) {
        localFallback.destroy();
        localFallback = null;
      }
    },
  };
}

declare global {
  interface Window {
    SvaraRealtime?: {
      createRoomClient: typeof createRoomClient;
      generatePoeticAlias: typeof generatePoeticAlias;
      MEDIA_BASE_URL: string;
      fetchRuntimeMediaBaseUrl: typeof fetchRuntimeMediaBaseUrl;
    };
  }
}

window.SvaraRealtime = {
  createRoomClient,
  generatePoeticAlias,
  MEDIA_BASE_URL,
  fetchRuntimeMediaBaseUrl,
};
