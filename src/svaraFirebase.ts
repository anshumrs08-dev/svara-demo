import { initializeApp, getApps, getApp } from 'firebase/app';
import {
  getAuth,
  GoogleAuthProvider,
  onAuthStateChanged,
  signInWithPopup,
  signOut,
  type User,
} from 'firebase/auth';
import {
  collection,
  deleteDoc,
  doc,
  getDoc,
  getDocFromServer,
  getDocs,
  getFirestore,
  limit,
  query,
  serverTimestamp,
  setDoc,
  updateDoc,
  where,
  type Timestamp,
} from 'firebase/firestore';
import firebaseConfig from '../firebase-applet-config.json';

/* =========================================================================
   Firebase App, Auth & Enterprise Firestore Initialization
   ========================================================================= */
const app = getApps().length ? getApp() : initializeApp(firebaseConfig);

// CRITICAL: Always pass firebaseConfig.firestoreDatabaseId explicitly
export const db = getFirestore(app, firebaseConfig.firestoreDatabaseId);
export const auth = getAuth(app);
export const googleProvider = new GoogleAuthProvider();
googleProvider.setCustomParameters({ prompt: 'select_account' });

/* =========================================================================
   Startup Connection Validation
   ========================================================================= */
async function testConnection(): Promise<void> {
  try {
    await getDocFromServer(doc(db, 'test', 'connection'));
  } catch (error) {
    if (error instanceof Error && error.message.includes('the client is offline')) {
      console.error('Please check your Firebase configuration.');
    }
  }
}

if (typeof window !== 'undefined') {
  void testConnection();
}

/* =========================================================================
   Structured Firestore Error Handling
   ========================================================================= */
export enum OperationType {
  CREATE = 'create',
  UPDATE = 'update',
  DELETE = 'delete',
  LIST = 'list',
  GET = 'get',
  WRITE = 'write',
}

export interface FirestoreErrorInfo {
  error: string;
  operationType: OperationType;
  path: string | null;
  authInfo: {
    userId?: string | null;
    email?: string | null;
    emailVerified?: boolean | null;
    isAnonymous?: boolean | null;
    tenantId?: string | null;
    providerInfo?: {
      providerId?: string | null;
      email?: string | null;
    }[];
  };
}

export function handleFirestoreError(
  error: unknown,
  operationType: OperationType,
  path: string | null
): never {
  const errInfo: FirestoreErrorInfo = {
    error: error instanceof Error ? error.message : String(error),
    authInfo: {
      userId: auth.currentUser?.uid,
      email: auth.currentUser?.email,
      emailVerified: auth.currentUser?.emailVerified,
      isAnonymous: auth.currentUser?.isAnonymous,
      tenantId: auth.currentUser?.tenantId,
      providerInfo:
        auth.currentUser?.providerData?.map((provider) => ({
          providerId: provider.providerId,
          email: provider.email,
        })) || [],
    },
    operationType,
    path,
  };
  console.error('Firestore Error: ', JSON.stringify(errInfo));
  throw new Error(JSON.stringify(errInfo));
}

/* =========================================================================
   Schema Validation Synchronicity Helpers (Verbatim with firebase-blueprint.json)
   ========================================================================= */
const VALID_ID_REGEX = /^[a-zA-Z0-9_-]+$/;
const VISUALIZER_STYLES = new Set([
  'orbs',
  'spectrum',
  'constellation',
  'waveform',
  'kaleidoscope',
  'strobe',
]);
const NOTE_TONES = new Set(['moon', 'sand', 'blush', 'sage', 'lavender']);

export function sanitizeDocId(raw: string, fallbackPrefix = 'item'): string {
  const cleaned = String(raw || '')
    .trim()
    .replace(/[^a-zA-Z0-9_-]/g, '-')
    .replace(/-+/g, '-')
    .slice(0, 128);
  if (cleaned.length >= 1 && VALID_ID_REGEX.test(cleaned)) {
    return cleaned;
  }
  return `${fallbackPrefix}-${Date.now().toString(36)}`;
}

function clampNumber(value: unknown, min: number, max: number, fallback: number): number {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, n));
}

function clampString(value: unknown, maxLen: number, fallback = ''): string {
  const s = typeof value === 'string' ? value.trim() : fallback;
  return s.slice(0, maxLen);
}

/* =========================================================================
   Typed Domain Interfaces
   ========================================================================= */
export interface CloudPreferencesPayload {
  masterVolume: number;
  normalizeLoudness: boolean;
  eqBass: number;
  eqMids: number;
  eqAir: number;
  layerRain: boolean;
  layerDrone: boolean;
  layerVinyl: boolean;
  rainMix: number;
  droneMix: number;
  vinylMix: number;
  visualizerStyle: string;
  activeMoodPresetId: string;
  matchSkyEnabled: boolean;
}

export interface CloudAnchoredTrack {
  trackId: string;
  title: string;
  vibeTag: string;
}

export interface CloudListenerNote {
  id: string;
  text: string;
  author: string;
  tone: string;
  moodTag: string;
  createdAtMs: number;
}

export interface CloudUserBundle {
  preferences: CloudPreferencesPayload | null;
  favorites: CloudAnchoredTrack[];
  notes: CloudListenerNote[];
}

/* =========================================================================
   Auth Lifecycle Helpers
   ========================================================================= */
export function subscribeToAuth(
  onChange: (state: { authReady: boolean; user: User | null }) => void
): () => void {
  return onAuthStateChanged(auth, (user) => {
    onChange({ authReady: true, user });
  });
}

export async function signInWithGoogle(): Promise<User> {
  const cred = await signInWithPopup(auth, googleProvider);
  return cred.user;
}

export async function signOutListener(): Promise<void> {
  profileEnsuredForUid = null;
  ensureProfilePromiseByUid.clear();
  prefsDocExistsForUid.clear();
  lastSyncedPrefsHash.clear();
  prefsWriteChainByUid.clear();
  await signOut(auth);
}

/* =========================================================================
   Internal Cache for Quota Efficiency (Avoids Redundant Writes/Reads)
   ========================================================================= */
let profileEnsuredForUid: string | null = null;
const ensureProfilePromiseByUid = new Map<string, Promise<void>>();
const prefsDocExistsForUid = new Map<string, boolean>();
const lastSyncedPrefsHash = new Map<string, string>();
const prefsWriteChainByUid = new Map<string, Promise<void>>();

function sanitizePreferences(input: Partial<CloudPreferencesPayload>): CloudPreferencesPayload {
  const rawStyle = typeof input.visualizerStyle === 'string' ? input.visualizerStyle : 'orbs';
  return {
    masterVolume: clampNumber(input.masterVolume, 0, 1, 0.78),
    normalizeLoudness: Boolean(input.normalizeLoudness),
    eqBass: clampNumber(input.eqBass, -6, 6, 0),
    eqMids: clampNumber(input.eqMids, -6, 6, 0),
    eqAir: clampNumber(input.eqAir, -6, 6, 0),
    layerRain: Boolean(input.layerRain),
    layerDrone: Boolean(input.layerDrone),
    layerVinyl: Boolean(input.layerVinyl),
    rainMix: clampNumber(input.rainMix, 0.05, 1, 0.55),
    droneMix: clampNumber(input.droneMix, 0.05, 1, 0.48),
    vinylMix: clampNumber(input.vinylMix, 0.05, 1, 0.42),
    visualizerStyle: VISUALIZER_STYLES.has(rawStyle) ? rawStyle : 'orbs',
    activeMoodPresetId: clampString(input.activeMoodPresetId, 64, ''),
    matchSkyEnabled: Boolean(input.matchSkyEnabled),
  };
}

function timestampToMs(ts: unknown): number {
  if (ts && typeof ts === 'object' && 'toMillis' in ts && typeof (ts as Timestamp).toMillis === 'function') {
    return (ts as Timestamp).toMillis();
  }
  return Date.now();
}

/* =========================================================================
   Master Gate: Ensure /users/{uid} Profile Exists Before Subcollection Ops
   ========================================================================= */
export async function ensureUserProfile(user: User): Promise<void> {
  const uid = user.uid;
  if (!uid || !VALID_ID_REGEX.test(uid)) return;
  if (profileEnsuredForUid === uid) return;

  const inflight = ensureProfilePromiseByUid.get(uid);
  if (inflight) {
    return inflight;
  }

  const task = (async () => {
    const profilePath = `users/${uid}`;
    const profileRef = doc(db, 'users', uid);

    const displayName =
      clampString(user.displayName || user.email?.split('@')[0] || 'Svara Listener', 80, 'Svara Listener') ||
      'Svara Listener';
    const email = clampString(user.email || '', 160, '');
    const photoURL = clampString(user.photoURL || '', 500, '');

    let snap;
    try {
      snap = await getDoc(profileRef);
    } catch (error) {
      handleFirestoreError(error, OperationType.GET, profilePath);
    }

    if (!snap.exists()) {
      try {
        await setDoc(profileRef, {
          uid,
          displayName,
          email,
          photoURL,
          createdAt: serverTimestamp(),
          updatedAt: serverTimestamp(),
        });
        profileEnsuredForUid = uid;
      } catch (error) {
        handleFirestoreError(error, OperationType.CREATE, profilePath);
      }
      return;
    }

    const existingData = snap.data() as Record<string, unknown>;
    const changed =
      existingData.displayName !== displayName ||
      existingData.email !== email ||
      existingData.photoURL !== photoURL;

    if (changed) {
      try {
        await updateDoc(profileRef, {
          displayName,
          email,
          photoURL,
          updatedAt: serverTimestamp(),
        });
      } catch (error) {
        handleFirestoreError(error, OperationType.UPDATE, profilePath);
      }
    }
    profileEnsuredForUid = uid;
  })();

  ensureProfilePromiseByUid.set(uid, task);
  try {
    await task;
  } finally {
    ensureProfilePromiseByUid.delete(uid);
  }
}

/* =========================================================================
   One-Time Bounded Cloud Hydration on Sign-In
   ========================================================================= */
export async function loadCloudUserData(user: User): Promise<CloudUserBundle> {
  const uid = user.uid;
  await ensureUserProfile(user);

  // 1. Preferences (/users/{uid}/preferences/settings)
  const prefPath = `users/${uid}/preferences/settings`;
  let preferences: CloudPreferencesPayload | null = null;
  try {
    const prefSnap = await getDoc(doc(db, 'users', uid, 'preferences', 'settings'));
    if (prefSnap.exists()) {
      prefsDocExistsForUid.set(uid, true);
      const clean = sanitizePreferences(prefSnap.data() as Partial<CloudPreferencesPayload>);
      preferences = clean;
      lastSyncedPrefsHash.set(uid, JSON.stringify(clean));
    } else {
      prefsDocExistsForUid.set(uid, false);
    }
  } catch (error) {
    handleFirestoreError(error, OperationType.GET, prefPath);
  }

  // 2. Anchored Favorites (/users/{uid}/favorites)
  const favsPath = `users/${uid}/favorites`;
  const favorites: CloudAnchoredTrack[] = [];
  try {
    const favQuery = query(
      collection(db, 'users', uid, 'favorites'),
      where('ownerId', '==', uid),
      limit(100)
    );
    const favSnap = await getDocs(favQuery);
    favSnap.forEach((docSnap) => {
      const data = docSnap.data() as Record<string, unknown>;
      const trackId = typeof data.trackId === 'string' ? data.trackId : docSnap.id;
      if (trackId) {
        favorites.push({
          trackId,
          title: clampString(data.title, 140, trackId),
          vibeTag: clampString(data.vibeTag, 64, ''),
        });
      }
    });
  } catch (error) {
    handleFirestoreError(error, OperationType.LIST, favsPath);
  }

  // 3. Personal Listener Notes (/users/{uid}/notes)
  const notesPath = `users/${uid}/notes`;
  const notes: CloudListenerNote[] = [];
  try {
    const notesQuery = query(
      collection(db, 'users', uid, 'notes'),
      where('ownerId', '==', uid),
      limit(60)
    );
    const notesSnap = await getDocs(notesQuery);
    notesSnap.forEach((docSnap) => {
      const data = docSnap.data() as Record<string, unknown>;
      const text = clampString(data.text, 140, '');
      if (!text) return;
      const rawTone = typeof data.tone === 'string' ? data.tone : 'moon';
      notes.push({
        id: docSnap.id,
        text,
        author: clampString(data.author, 28, 'Listener') || 'Listener',
        tone: NOTE_TONES.has(rawTone) ? rawTone : 'moon',
        moodTag: clampString(data.moodTag, 64, ''),
        createdAtMs: timestampToMs(data.createdAt),
      });
    });
    notes.sort((a, b) => b.createdAtMs - a.createdAtMs);
  } catch (error) {
    handleFirestoreError(error, OperationType.LIST, notesPath);
  }

  return { preferences, favorites, notes };
}

/* =========================================================================
   Cloud Mutations (Preferences, Anchored Favorites, Listener Notes)
   ========================================================================= */
export async function saveCloudPreferences(
  user: User,
  input: Partial<CloudPreferencesPayload>
): Promise<void> {
  const uid = user.uid;
  if (!uid) return;

  const prev = prefsWriteChainByUid.get(uid) || Promise.resolve();
  const next = prev
    .catch(() => {})
    .then(async () => {
      await ensureUserProfile(user);

      const clean = sanitizePreferences(input);
      const hash = JSON.stringify(clean);
      if (lastSyncedPrefsHash.get(uid) === hash) {
        return; // Skip no-op write for quota efficiency
      }

      const prefPath = `users/${uid}/preferences/settings`;
      const prefRef = doc(db, 'users', uid, 'preferences', 'settings');
      let exists = prefsDocExistsForUid.get(uid);

      if (typeof exists !== 'boolean') {
        try {
          const snap = await getDoc(prefRef);
          exists = snap.exists();
          prefsDocExistsForUid.set(uid, exists);
        } catch (error) {
          handleFirestoreError(error, OperationType.GET, prefPath);
        }
      }

      if (!exists) {
        try {
          await setDoc(prefRef, {
            ownerId: uid,
            ...clean,
            createdAt: serverTimestamp(),
            updatedAt: serverTimestamp(),
          });
          prefsDocExistsForUid.set(uid, true);
          lastSyncedPrefsHash.set(uid, hash);
        } catch (error) {
          handleFirestoreError(error, OperationType.CREATE, prefPath);
        }
        return;
      }

      try {
        await updateDoc(prefRef, {
          ...clean,
          updatedAt: serverTimestamp(),
        });
        lastSyncedPrefsHash.set(uid, hash);
      } catch (error) {
        handleFirestoreError(error, OperationType.UPDATE, prefPath);
      }
    });

  prefsWriteChainByUid.set(uid, next);
  return next;
}

export async function anchorTrackInCloud(
  user: User,
  track: { id: string; title: string; vibeTag?: string }
): Promise<void> {
  const uid = user.uid;
  if (!uid || !track.id) return;
  await ensureUserProfile(user);

  const trackId = sanitizeDocId(track.id, 'track');
  const title = clampString(track.title, 140, trackId) || trackId;
  const vibeTag = clampString(track.vibeTag || '', 64, '');
  const favPath = `users/${uid}/favorites/${trackId}`;
  const favRef = doc(db, 'users', uid, 'favorites', trackId);

  let snap;
  try {
    snap = await getDoc(favRef);
  } catch (error) {
    handleFirestoreError(error, OperationType.GET, favPath);
  }

  if (!snap.exists()) {
    try {
      await setDoc(favRef, {
        ownerId: uid,
        trackId,
        title,
        vibeTag,
        createdAt: serverTimestamp(),
      });
    } catch (error) {
      handleFirestoreError(error, OperationType.CREATE, favPath);
    }
    return;
  }

  try {
    await updateDoc(favRef, { title, vibeTag });
  } catch (error) {
    handleFirestoreError(error, OperationType.UPDATE, favPath);
  }
}

export async function unanchorTrackInCloud(user: User, rawTrackId: string): Promise<void> {
  const uid = user.uid;
  if (!uid || !rawTrackId) return;
  await ensureUserProfile(user);

  const trackId = sanitizeDocId(rawTrackId, 'track');
  const favPath = `users/${uid}/favorites/${trackId}`;
  try {
    await deleteDoc(doc(db, 'users', uid, 'favorites', trackId));
  } catch (error) {
    handleFirestoreError(error, OperationType.DELETE, favPath);
  }
}

export async function saveNoteInCloud(
  user: User,
  note: { id: string; text: string; author: string; tone: string; moodTag?: string }
): Promise<string> {
  const uid = user.uid;
  await ensureUserProfile(user);

  const noteId = sanitizeDocId(note.id, 'note');
  const text = clampString(note.text, 140, '');
  if (!text) return noteId;
  const author = clampString(note.author || user.displayName || 'Listener', 28, 'Listener') || 'Listener';
  const tone = NOTE_TONES.has(note.tone) ? note.tone : 'moon';
  const moodTag = clampString(note.moodTag || '', 64, '');

  const notePath = `users/${uid}/notes/${noteId}`;
  const noteRef = doc(db, 'users', uid, 'notes', noteId);

  let snap;
  try {
    snap = await getDoc(noteRef);
  } catch (error) {
    handleFirestoreError(error, OperationType.GET, notePath);
  }

  if (!snap.exists()) {
    try {
      await setDoc(noteRef, {
        ownerId: uid,
        text,
        author,
        tone,
        moodTag,
        createdAt: serverTimestamp(),
        updatedAt: serverTimestamp(),
      });
    } catch (error) {
      handleFirestoreError(error, OperationType.CREATE, notePath);
    }
    return noteId;
  }

  try {
    await updateDoc(noteRef, {
      text,
      author,
      tone,
      moodTag,
      updatedAt: serverTimestamp(),
    });
  } catch (error) {
    handleFirestoreError(error, OperationType.UPDATE, notePath);
  }
  return noteId;
}

export async function deleteNoteInCloud(user: User, rawNoteId: string): Promise<void> {
  const uid = user.uid;
  if (!uid || !rawNoteId) return;
  await ensureUserProfile(user);

  const noteId = sanitizeDocId(rawNoteId, 'note');
  const notePath = `users/${uid}/notes/${noteId}`;
  try {
    await deleteDoc(doc(db, 'users', uid, 'notes', noteId));
  } catch (error) {
    handleFirestoreError(error, OperationType.DELETE, notePath);
  }
}
