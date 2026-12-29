// Node 18 compatibility guard (prevents "File is not defined" on nodejs-mobile v18.20.4)
if (typeof globalThis.File === 'undefined') {
  try {
    const { File } = require('buffer');
    if (File) globalThis.File = File;
  } catch {}
}

const express = require('express');
const cors = require('cors');
const { Readable } = require('stream');
const ytSearch = require('yt-search');

const app = express();
app.set('trust proxy', 1);

const HOST = process.env.HOST || '127.0.0.1';
const PORT = Number(process.env.PORT || 8080);

// Optional: apna khud ka authorized backend URL (hifi.odskyler.com hata diya gaya hai)
// Example: PREPARE_UPSTREAM_URL=https://your-own-backend.example.com/prepare
const PREPARE_UPSTREAM_URL = String(process.env.PREPARE_UPSTREAM_URL || '').trim();
const PREPARE_UPSTREAM_TOKEN = String(process.env.PREPARE_UPSTREAM_TOKEN || '').trim();

// Safe HTTPS audio CDN allowlist (open-proxy abuse rokne ke liye)
const DEFAULT_ALLOWED_SUFFIXES = [
  'tidal.com',
  'audio.tidal.com',
  'lgf.audio.tidal.com',
  'sp-ad-cf.audio.tidal.com'
];
const EXTRA_ALLOWED = String(process.env.ALLOWED_CDN_HOSTS || '')
  .split(',')
  .map((s) => s.trim().toLowerCase())
  .filter(Boolean);
const ALLOWED_SUFFIXES = [...new Set([...DEFAULT_ALLOWED_SUFFIXES, ...EXTRA_ALLOWED])];

app.use(cors());
app.use(express.json({ limit: '1mb' }));

// ---------------- BITCHORD MANIFEST ----------------

const BITCHORD_MANIFEST = {
  id: 'dev.akira.bitchord-hires',
  name: 'ArchiveTune & Tidal Hi-Res',
  version: '2.1.0',
  resources: ['search', 'stream'],
  checkValidLossless: 0,
  allowDownloads: 1,
  settings: [
    {
      key: 'quality',
      type: 'select',
      default: 'lossless',
      options: [
        { label: 'Lossless (FLAC, up to 24/192)', value: 'lossless' },
        { label: 'High (FLAC, up to 24/96)', value: 'high' },
        { label: 'Low (data saver)', value: 'low' }
      ]
    },
    {
      key: 'atmos',
      type: 'select',
      default: 'stereo',
      options: [
        { label: 'Stereo only', value: 'stereo' },
        { label: 'Dolby Atmos when available', value: 'auto' }
      ]
    }
  ]
};

// ---------------- RATE LIMITER & HELPERS ----------------

const rateLimitMap = new Map();
const RATE_LIMIT_WINDOW_MS = 60 * 1000;
const RATE_LIMIT_MAX_REQ = 120;

function rateLimiter(req, res, next) {
  const ip = String(req.headers['x-forwarded-for'] || req.socket?.remoteAddress || 'unknown')
    .split(',')[0]
    .trim();
  const now = Date.now();
  let entry = rateLimitMap.get(ip);
  if (!entry || now > entry.resetAt) {
    entry = { count: 1, resetAt: now + RATE_LIMIT_WINDOW_MS };
    rateLimitMap.set(ip, entry);
    return next();
  }
  entry.count += 1;
  if (entry.count > RATE_LIMIT_MAX_REQ) {
    return res.status(429).json({ error: 'Too many requests. Please slow down.' });
  }
  return next();
}

app.use(['/search', '/stream', '/play', '/cdn', '/prepare'], rateLimiter);

setInterval(() => {
  const now = Date.now();
  for (const [ip, entry] of rateLimitMap.entries()) {
    if (now > entry.resetAt) rateLimitMap.delete(ip);
  }
}, 60 * 1000).unref();

const eventRing = [];
function evt(msg) {
  eventRing.push(`${new Date().toISOString().slice(11, 19)}Z ${msg}`);
  if (eventRing.length > 200) eventRing.shift();
  console.log(msg);
}

function isAllowedCdnUrl(rawUrl) {
  try {
    const parsed = new URL(rawUrl);
    if (parsed.protocol !== 'https:') return false;
    const host = parsed.hostname.toLowerCase();
    return ALLOWED_SUFFIXES.some((suffix) => host === suffix || host.endsWith('.' + suffix));
  } catch {
    return false;
  }
}

function sanitizeFilename(name, fallback = 'track.flac') {
  const cleaned = String(name || '')
    .replace(/[<>:"/\\|?*\x00-\x1F]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, 180);
  if (!cleaned) return fallback;
  return /\.[a-z0-9]{2,5}$/i.test(cleaned) ? cleaned : `${cleaned}.flac`;
}

async function fetchWithTimeout(url, options = {}, timeoutMs = 10000, externalSignal = null) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(new Error(`Timeout after ${timeoutMs}ms`)), timeoutMs);
  const onExternalAbort = () => controller.abort(externalSignal.reason);
  if (externalSignal) {
    if (externalSignal.aborted) controller.abort(externalSignal.reason);
    else externalSignal.addEventListener('abort', onExternalAbort, { once: true });
  }
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timer);
    if (externalSignal) externalSignal.removeEventListener('abort', onExternalAbort);
  }
}

function getBaseUrl(req) {
  const host = req.get('host') || `localhost:${PORT}`;
  const isLoopback = /^(127\.0\.0\.1|localhost|\[::1\])(:\d+)?$/i.test(host);
  const forwardedProto = String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim();
  const protocol = isLoopback ? 'http' : (forwardedProto || req.protocol || 'https');
  return `${protocol}://${host}`;
}

// ---------------- IN-MEMORY CACHES (NO /tmp CRASH ON ANDROID) ----------------

const searchCache = new Map();
const SEARCH_TTL_MS = 10 * 60 * 1000;

const metaCache = new Map();
const tidalIdCache = new Map();
const TIDAL_ID_TTL_MS = 24 * 60 * 60 * 1000;

const failedIdCache = new Map();
const FAILED_ID_TTL_MS = 2 * 60 * 1000;

const preparedCache = new Map();
const PREPARED_TTL_MS = 4 * 60 * 1000;

function getCache(map, key) {
  const entry = map.get(key);
  if (!entry) return null;
  if (Date.now() > entry.expiresAt) {
    map.delete(key);
    return null;
  }
  return entry.value;
}

function setCache(map, key, value, ttlMs, maxSize = 1000) {
  if (map.size >= maxSize) map.delete(map.keys().next().value);
  map.set(key, { value, expiresAt: Date.now() + ttlMs });
}

setInterval(() => {
  const now = Date.now();
  for (const m of [searchCache, tidalIdCache, failedIdCache, preparedCache]) {
    for (const [k, v] of m.entries()) {
      if (now > v.expiresAt) m.delete(k);
    }
  }
  if (metaCache.size > 3000) {
    for (const k of metaCache.keys()) {
      if (metaCache.size <= 2000) break;
      metaCache.delete(k);
    }
  }
}, 2 * 60 * 1000).unref();

// ---------------- SEARCH (iTunes + YouTube fallback) ----------------

const STRICT_BLOCK_REGEX = /\b(cover|covers|tribute|karaoke|made famous by|in the style of|originally performed by|soundalike|lookalike|remix|rework|mashup|mash-up|slowed|reverb|lofi|lo-fi|8d|nightcore|sped up|chipmunk|instrumental|acoustic|unplugged|live at|live version|piano version|guitar version|flute version|ringtone|lullaby|8-bit|parody|reprise|dj mix|bootleg|flip)\b/i;
const LABEL_CHANNELS = /(t-series|sony music|zee music|yrf|yash raj|tips|saregama|speed records|universal music|warner music|vevo|topic|lyrics|music india|official|karaoke|tribute)/i;

function cleanTitle(rawTitle) {
  return String(rawTitle || '')
    .replace(/\s*[\(\[]\s*(official\s*(music\s*)?(video|audio)|lyric(s|al)?(\s*video)?|full\s*(song|audio|video)|4k|hd|hq|from\s*"[^"]*")\s*[\)\]]\s*/gi, ' ')
    .replace(/\s*\|.*$/, '')
    .replace(/\s+/g, ' ')
    .trim();
}

function splitArtists(rawArtistString) {
  if (!rawArtistString) return ['Unknown Artist'];
  const parts = String(rawArtistString)
    .replace(/\s*-\s*Topic$/i, '')
    .replace(/VEVO$/i, '')
    .split(/\s*(?:,|&|\band\b|\bfeat\.?\b|\bft\.?\b|\bx\b)\s*/i)
    .map((a) => a.trim())
    .filter((a) => a && !LABEL_CHANNELS.test(a));
  return parts.length > 0 ? [...new Set(parts)] : ['Unknown Artist'];
}

function normalizeArtists(artist, artists) {
  if (Array.isArray(artists) && artists.length > 0) {
    return artists.map((a) => String(a).trim()).filter(Boolean);
  }
  return splitArtists(artist);
}

function extractArtistAndTitle(rawTitle, channelName) {
  const cleanedTitle = cleanTitle(rawTitle);
  if (cleanedTitle.includes(' - ')) {
    const parts = cleanedTitle.split(' - ').map((p) => p.trim()).filter(Boolean);
    if (parts.length >= 2) {
      return {
        title: parts[0],
        artists: splitArtists(parts.slice(1).join(', '))
      };
    }
  }
  return {
    title: cleanedTitle || rawTitle,
    artists: splitArtists(channelName)
  };
}

function isBlockedRelease(title, artist, album = '', userQuery = '') {
  const qLower = String(userQuery || '').toLowerCase();
  const combined = `${title || ''} ${artist || ''} ${album || ''}`;
  const match = combined.match(STRICT_BLOCK_REGEX);
  if (!match) return false;
  return !qLower.includes(match[0].toLowerCase());
}

async function searchMetadata(query, limit = 25) {
  const cacheKey = query.toLowerCase().trim();
  const cached = getCache(searchCache, cacheKey);
  if (cached) return cached;

  // 1) Primary: iTunes Search API
  try {
    const itunesUrl = `https://itunes.apple.com/search?term=${encodeURIComponent(query)}&entity=song&limit=35`;
    const iRes = await fetchWithTimeout(itunesUrl, { headers: { 'User-Agent': 'Mozilla/5.0' } }, 5000);
    if (iRes.ok) {
      const iData = await iRes.json();
      const tracks = (iData?.results || []).filter((t) => {
        if (!t?.trackName || !t?.artistName) return false;
        const durSec = Number(t.trackTimeMillis || 0) / 1000;
        if (durSec < 45 || durSec > 720) return false;
        return !isBlockedRelease(t.trackName, t.artistName, t.collectionName || '', query);
      });

      if (tracks.length > 0) {
        const list = tracks.slice(0, limit).map((t) => {
          const title = cleanTitle(t.trackName) || t.trackName;
          const artists = splitArtists(t.artistName);
          const durationSec = Math.round(Number(t.trackTimeMillis || 0) / 1000);
          const artworkUrl = (t.artworkUrl100 || '').replace('100x100', '600x600') || undefined;
          const meta = {
            id: `it_${t.trackId}`,
            itunesId: t.trackId,
            title,
            artist: artists.join(', '),
            artists,
            album: t.collectionName || undefined,
            duration: durationSec,
            durationMs: Number(t.trackTimeMillis || 0),
            durationSec,
            artworkURL: artworkUrl,
            albumArtworkURL: artworkUrl,
            artworkUrl,
            audioQuality: 'LOSSLESS',
            format: 'FLAC',
            mimeType: 'audio/flac',
            bitrateKbps: 1411,
            source: 'itunes-metadata'
          };
          metaCache.set(meta.id, meta);
          return meta;
        });
        setCache(searchCache, cacheKey, list, SEARCH_TTL_MS, 500);
        return list;
      }
    }
  } catch (err) {
    console.warn('[ITUNES-SEARCH] Fallback to YouTube:', err?.message || err);
  }

  // 2) Fallback: YouTube metadata via yt-search
  try {
    const result = await ytSearch(`${query} official audio`);
    const videos = (result?.videos || []).filter((v) => {
      if (v.seconds < 60 || v.seconds > 600) return false;
      return !isBlockedRelease(v.title, v.author?.name || '', '', query);
    });

    const list = videos.slice(0, limit).map((v) => {
      const { title, artists } = extractArtistAndTitle(v.title, v.author?.name);
      const finalArtists = (artists.length === 1 && artists[0] === 'Unknown Artist')
        ? splitArtists(query)
        : artists;
      const durationSec = v.seconds || 0;
      const artworkUrl = v.thumbnail || v.image || undefined;
      const meta = {
        id: `yt_${v.videoId}`,
        ytId: v.videoId,
        title,
        artist: finalArtists.join(', '),
        artists: finalArtists,
        album: undefined,
        duration: durationSec,
        durationMs: Math.round(durationSec * 1000),
        durationSec,
        artworkURL: artworkUrl,
        albumArtworkURL: artworkUrl,
        artworkUrl,
        audioQuality: 'LOSSLESS',
        format: 'FLAC',
        mimeType: 'audio/flac',
        bitrateKbps: 1411,
        source: 'youtube-metadata'
      };
      metaCache.set(meta.id, meta);
      metaCache.set(v.videoId, meta);
      return meta;
    });
    if (list.length > 0) setCache(searchCache, cacheKey, list, SEARCH_TTL_MS, 500);
    return list;
  } catch (err) {
    console.error('[YT-SEARCH] Error:', err?.message || err);
    return [];
  }
}

// ---------------- PARALLEL TIDAL ID RESOLVER ----------------

const BROWSER_HEADERS = {
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
  'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8'
};

class Gate {
  constructor(max) {
    this.max = max;
    this.active = 0;
    this.queue = [];
  }
  acquire() {
    if (this.active < this.max) {
      this.active++;
      return Promise.resolve();
    }
    return new Promise((resolve) => this.queue.push(resolve));
  }
  release() {
    const next = this.queue.shift();
    if (next) next();
    else this.active--;
  }
}

const songLinkGate = new Gate(2);
const songLinkInflight = new Map();
let songLinkBlockedUntil = 0;

const mbGate = new Gate(1);
let mbLastAt = 0;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function extractTidalIdFromHtml(html) {
  if (!html) return null;
  const urlMatch = html.match(/tidal\.com\/(?:browse\/)?track\/(\d+)/i);
  if (urlMatch) return urlMatch[1];
  const entityMatch = html.match(/TIDAL_SONG::(\d+)/i);
  if (entityMatch) return entityMatch[1];
  return null;
}

function resolveErr(msg, definitive = false) {
  const e = new Error(msg);
  e.definitive = Boolean(definitive);
  return e;
}

function songLinkLookup(kind, id) {
  const key = `${kind}/${id}`;
  if (songLinkInflight.has(key)) return songLinkInflight.get(key);
  const p = (async () => {
    if (Date.now() < songLinkBlockedUntil) throw resolveErr('song.link rate-limited');
    await songLinkGate.acquire();
    try {
      const res = await fetchWithTimeout(`https://song.link/${kind}/${encodeURIComponent(id)}`, { headers: BROWSER_HEADERS }, 5000);
      if (res.status === 429) {
        songLinkBlockedUntil = Date.now() + 20 * 1000;
        throw resolveErr('song.link HTTP 429');
      }
      if (!res.ok) throw resolveErr(`song.link HTTP ${res.status}`, res.status === 404);
      const tidalId = extractTidalIdFromHtml(await res.text());
      if (!tidalId) throw resolveErr('song.link has no Tidal link', true);
      return tidalId;
    } finally {
      songLinkGate.release();
    }
  })();
  songLinkInflight.set(key, p);
  const clear = () => songLinkInflight.delete(key);
  p.then(clear, clear);
  return p;
}

async function resolveViaMusicBrainz(title, artist, targetDurationSec, signal) {
  if (!title) throw resolveErr('MusicBrainz: no title', true);
  const mbHeaders = {
    'User-Agent': 'FlacProxyServer/2.1 (local-android)',
    'Accept': 'application/json'
  };
  await mbGate.acquire();
  try {
    if (signal?.aborted) throw resolveErr('aborted');
    const cleanT = cleanTitle(title);
    const queryParts = [`recording:"${cleanT}"`];
    if (artist && artist.toLowerCase() !== 'unknown artist') queryParts.push(`artist:"${artist}"`);
    const searchUrl = `https://musicbrainz.org/ws/2/recording/?query=${encodeURIComponent(queryParts.join(' AND '))}&fmt=json&limit=5`;

    const wait1 = mbLastAt + 1100 - Date.now();
    if (wait1 > 0) await sleep(wait1);
    mbLastAt = Date.now();
    const res = await fetchWithTimeout(searchUrl, { headers: mbHeaders }, 3500, signal);
    if (!res.ok) throw resolveErr(`MusicBrainz HTTP ${res.status}`);
    const data = await res.json();
    const recordings = data?.recordings || [];
    if (recordings.length === 0) throw resolveErr('MusicBrainz: no recording', true);

    let best = recordings[0];
    if (targetDurationSec > 0) {
      best = recordings.find((r) => r.length && Math.abs((r.length / 1000) - targetDurationSec) <= 6) || recordings[0];
    }
    if (!best?.id) throw resolveErr('MusicBrainz: no recording id', true);

    const wait2 = mbLastAt + 1100 - Date.now();
    if (wait2 > 0) await sleep(wait2);
    mbLastAt = Date.now();
    const detailUrl = `https://musicbrainz.org/ws/2/recording/${encodeURIComponent(best.id)}?inc=url-rels&fmt=json`;
    const relRes = await fetchWithTimeout(detailUrl, { headers: mbHeaders }, 3500, signal);
    if (!relRes.ok) throw resolveErr(`MusicBrainz detail HTTP ${relRes.status}`);
    const relData = await relRes.json();
    for (const rel of (relData?.relations || [])) {
      const tidalId = extractTidalIdFromHtml(rel?.url?.resource || '');
      if (tidalId) return tidalId;
    }
    throw resolveErr('MusicBrainz: no Tidal relation', true);
  } finally {
    mbGate.release();
  }
}

async function resolveTidalTrackId(title, artist, targetDurationSec, rawId = '') {
  const cleanId = String(rawId || '').trim();
  if (/^\d+$/.test(cleanId)) return cleanId;

  const cached = getCache(tidalIdCache, cleanId);
  if (cached) return cached;
  if (getCache(failedIdCache, cleanId)) return null;

  const groupController = new AbortController();
  const signal = groupController.signal;
  const tasks = [];

  const isItunesId = cleanId.startsWith('it_');
  const itunesTrackId = isItunesId ? cleanId.replace(/^it_/, '').trim() : '';
  const cleanYtId = cleanId.replace(/^yt_/, '').trim();

  if (isItunesId && itunesTrackId) tasks.push(songLinkLookup('i', itunesTrackId));
  if (!isItunesId && cleanYtId && cleanYtId.length >= 6) tasks.push(songLinkLookup('y', cleanYtId));

  const cleanQ = `${artist || ''} ${cleanTitle(title) || ''}`.trim();
  if (cleanQ) {
    tasks.push((async () => {
      const iRes = await fetchWithTimeout(`https://itunes.apple.com/search?term=${encodeURIComponent(cleanQ)}&entity=song&limit=6`, { headers: { 'User-Agent': 'Mozilla/5.0' } }, 3500, signal);
      if (!iRes.ok) throw resolveErr(`iTunes HTTP ${iRes.status}`);
      const iData = await iRes.json();
      const tracks = (iData?.results || []).filter((t) => t?.trackId && !isBlockedRelease(t.trackName, t.artistName, t.collectionName || '', cleanQ));
      if (tracks.length === 0) throw resolveErr('iTunes: no original tracks', true);
      let best = tracks[0];
      if (targetDurationSec > 0) {
        best = tracks.find((t) => Math.abs((t.trackTimeMillis || 0) / 1000 - targetDurationSec) <= 5) || tracks[0];
      }
      const ids = [...new Set([String(best.trackId), String(tracks[0].trackId)])].slice(0, 2);
      let lastErr = null;
      for (const aid of ids) {
        if (signal.aborted) throw resolveErr('aborted');
        try { return await songLinkLookup('i', aid); } catch (e) { lastErr = e; }
      }
      throw lastErr || resolveErr('iTunes->song.link missed', true);
    })());
  }

  if (title) tasks.push(resolveViaMusicBrainz(title, artist, targetDurationSec, signal));
  if (tasks.length === 0) return null;

  try {
    const winningId = await Promise.any(tasks);
    groupController.abort();
    if (cleanId && winningId) setCache(tidalIdCache, cleanId, winningId, TIDAL_ID_TTL_MS, 2000);
    evt(`[RESOLVE] ${cleanId} -> tidal:${winningId}`);
    return winningId;
  } catch (e) {
    groupController.abort();
    const errs = Array.isArray(e?.errors) ? e.errors : [e];
    const allDefinitive = errs.length > 0 && errs.every((x) => x && x.definitive);
    setCache(failedIdCache, cleanId, true, allDefinitive ? FAILED_ID_TTL_MS : 10 * 1000, 1000);
    evt(`[RESOLVE] ${cleanId} failed: ${errs.map((x) => x?.message || String(x)).join(' | ')}`);
    return null;
  }
}

// ---------------- PREPARE RESPONSE BUILDER ----------------

function buildPrepareResponse(body = {}, streamUrl = '') {
  const title = String(body.title || '').trim();
  const artist = String(body.artist || '').trim();
  const artists = normalizeArtists(artist, body.artists);
  const album = String(body.album || '').trim();
  const version = String(body.version || '').trim();
  const fmt = String(body.fmt || body.quality || 'LOSSLESS').trim().toUpperCase();
  const tagfmt = String(body.tagfmt || 'flac').trim().toLowerCase();
  const rawName = body.n || (artist && title
    ? `${artist} - ${title}${version ? ` (${version})` : ''}.${tagfmt}`
    : `track_${body.source_id || body.id || 'audio'}.${tagfmt}`);

  return {
    fmt,
    m: {
      album,
      album_artist: String(body.album_artist || artist || '').trim(),
      artist,
      artists,
      barcode: String(body.barcode || '').trim(),
      composer: String(body.composer || '').trim(),
      copyright: String(body.copyright || '').trim(),
      cover: String(body.cover || '').trim(),
      date: String(body.date || '').trim(),
      disk: String(body.disk || '1').trim(),
      disk_total: String(body.disk_total || '1').trim(),
      duration: String(body.duration || '').trim(),
      explicit: Boolean(body.explicit),
      genre: String(body.genre || '').trim(),
      isrc: String(body.isrc || '').trim(),
      label: String(body.label || '').trim(),
      producer: String(body.producer || '').trim(),
      source: String(body.source || 'TIDAL').trim(),
      source_id: String(body.source_id || body.id || '').trim(),
      title,
      track: String(body.track || '').trim(),
      track_total: String(body.track_total || '').trim(),
      version,
      work: String(body.work || '').trim(),
      year: String(body.year || (body.date ? String(body.date).slice(0, 4) : '')).trim()
    },
    n: sanitizeFilename(rawName, `track.${tagfmt}`),
    q: String(body.q || (fmt.includes('HI_RES') ? 'FLAC 24/96' : 'FLAC 16/44.1')).trim(),
    raw: body.raw !== undefined ? Boolean(body.raw) : true,
    tagfmt,
    u: streamUrl
  };
}

async function callUpstreamPrepare(payload) {
  if (!PREPARE_UPSTREAM_URL) {
    return { ok: false, status: 503, error: 'PREPARE_UPSTREAM_URL is not configured' };
  }
  const headers = {
    'Content-Type': 'application/json',
    'Accept': 'application/json'
  };
  if (PREPARE_UPSTREAM_TOKEN) {
    headers.Authorization = `Bearer ${PREPARE_UPSTREAM_TOKEN}`;
  }
  try {
    const upstreamRes = await fetchWithTimeout(
      PREPARE_UPSTREAM_URL,
      { method: 'POST', headers, body: JSON.stringify(payload) },
      15000
    );
    const rawText = await upstreamRes.text();
    let data = null;
    try { data = JSON.parse(rawText); } catch {}
    if (!upstreamRes.ok) {
      evt(`[PREPARE] upstream HTTP ${upstreamRes.status}`);
      return {
        ok: false,
        status: upstreamRes.status,
        error: `Upstream /prepare returned HTTP ${upstreamRes.status}`,
        details: data || rawText.slice(0, 300)
      };
    }
    if (!data || typeof data !== 'object') {
      return { ok: false, status: 502, error: 'Upstream /prepare did not return JSON' };
    }
    return { ok: true, data };
  } catch (err) {
    evt(`[PREPARE] upstream error: ${err?.message || err}`);
    return { ok: false, status: 502, error: 'Failed to reach PREPARE_UPSTREAM_URL', details: String(err?.message || err) };
  }
}

// ---------------- BITCHORD & STATUS ENDPOINTS ----------------

app.get(['/', '/manifest.json'], (req, res) => {
  if (req.query.status === '1') return res.json(statusPayload());
  return res.json(BITCHORD_MANIFEST);
});

function statusPayload() {
  return {
    status: 'ok',
    service: 'bitchord-flac-proxy-v2',
    node: process.version,
    uptimeSec: Math.round(process.uptime()),
    hifiOdskylerRemoved: true,
    prepareUpstreamConfigured: Boolean(PREPARE_UPSTREAM_URL),
    searchCachedQueries: searchCache.size,
    tidalIdCachedCount: tidalIdCache.size,
    preparedCachedCount: preparedCache.size,
    failedIdCachedCount: failedIdCache.size,
    recentEvents: eventRing.slice(-20)
  };
}

app.get('/status', (req, res) => res.json(statusPayload()));
app.get('/health', (req, res) => res.json({
  pid: process.pid,
  uptime: Math.round(process.uptime()),
  rss: process.memoryUsage().rss,
  heap: process.memoryUsage().heapUsed,
  node: process.version
}));
app.get('/ping', (req, res) => res.send('ok'));

// BitChord search endpoint
app.get('/search', async (req, res) => {
  const q = String(req.query.q || '').trim();
  const debug = req.query.debug === '1';
  const wantsArray = req.query.format === 'array';

  if (!q) {
    if (debug) return res.json({ error: 'Query missing' });
    return res.json(wantsArray ? [] : { tracks: [] });
  }

  try {
    const t0 = Date.now();
    const list = await searchMetadata(q, 25);
    evt(`[SEARCH] "${q.slice(0, 40)}" ${Date.now() - t0}ms n=${list.length}`);
    if (debug) return res.json({ source: list[0]?.source || 'none', count: list.length, sample: list[0] });
    return res.json(wantsArray ? list : { tracks: list });
  } catch (err) {
    console.error('[SEARCH] Exception:', err?.message || err);
    if (debug) return res.json({ query: q, error: 'Search failed' });
    return res.json(wantsArray ? [] : { tracks: [] });
  }
});

// ---------------- CORE 3 ENDPOINTS: /api/maintenance, /prepare, /cdn ----------------

// 1. Maintenance Check
app.get('/api/maintenance', (req, res) => {
  res.json({
    maintenance: false,
    timestamp: Date.now()
  });
});

// 2. Prepare Endpoint (metadata + signed audio URL `u`)
app.post('/prepare', async (req, res) => {
  const body = req.body && typeof req.body === 'object' ? req.body : {};

  // A) Demo schema check: POST /prepare?demo=1
  if (req.query.demo === '1') {
    return res.json(buildPrepareResponse({
      id: body.id || '3910950',
      title: body.title || 'Sample Track',
      artist: body.artist || 'Sample Artist',
      album: body.album || 'Sample Album',
      duration: body.duration || '203',
      year: body.year || '2026',
      date: body.date || '2026-01-01',
      track: '1',
      track_total: '1',
      fmt: 'LOSSLESS',
      q: 'FLAC 16/44.1'
    }, body.url || 'https://example.invalid/replace-with-fresh-signed-url.flac'));
  }

  // B) Direct signed CDN URL provided by caller
  const directUrl = String(body.url || body.u || '').trim();
  if (directUrl) {
    if (!isAllowedCdnUrl(directUrl)) {
      return res.status(400).json({
        error: 'URL not allowed',
        detail: 'Only HTTPS URLs from allowed CDN hosts are accepted (set ALLOWED_CDN_HOSTS to add yours).'
      });
    }
    const prepared = buildPrepareResponse(body, directUrl);
    const cacheKey = String(body.id || body.source_id || '').trim();
    if (cacheKey) setCache(preparedCache, cacheKey, prepared, PREPARED_TTL_MS, 500);
    return res.json(prepared);
  }

  // C) Forward to user's own authorized backend (if configured)
  if (PREPARE_UPSTREAM_URL) {
    const result = await callUpstreamPrepare(body);
    if (!result.ok) {
      return res.status(result.status).json({
        error: result.error,
        details: result.details
      });
    }
    const cacheKey = String(body.id || body.source_id || result.data?.m?.source_id || '').trim();
    if (cacheKey && result.data?.u) setCache(preparedCache, cacheKey, result.data, PREPARED_TTL_MS, 500);
    return res.json(result.data);
  }

  // D) Clear message when neither direct url nor backend URL is configured
  return res.status(503).json({
    error: 'No stream source configured for /prepare',
    message: 'Body mein fresh signed `url` bhejein, ya apne authorized backend ke liye PREPARE_UPSTREAM_URL env var set karein. Format test ke liye POST /prepare?demo=1 use karein.'
  });
});

// Shared CDN streaming helper for /cdn and /play/:id
async function streamFromCdn(req, res, targetUrl, filename = 'track.flac', inline = false) {
  if (!targetUrl) {
    return res.status(400).json({ error: 'Missing url query parameter' });
  }
  if (!isAllowedCdnUrl(targetUrl)) {
    return res.status(403).json({
      error: 'Host not allowed',
      detail: 'Only HTTPS URLs from allowed CDN hosts can be proxied.'
    });
  }

  const safeName = sanitizeFilename(filename, 'track.flac');
  const abortController = new AbortController();
  req.on('close', () => {
    if (!res.writableEnded) abortController.abort();
  });

  try {
    const reqHeaders = {
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
    };
    if (req.headers.range) reqHeaders.Range = req.headers.range;

    const upstreamRes = await fetchWithTimeout(
      targetUrl,
      { method: 'GET', headers: reqHeaders },
      25000,
      abortController.signal
    );

    if (!upstreamRes.ok) {
      const hint = (upstreamRes.status === 401 || upstreamRes.status === 403)
        ? 'CDN token expire ho gaya ho sakta hai — fresh signed URL use karein.'
        : `Upstream CDN returned HTTP ${upstreamRes.status}`;
      evt(`[CDN] HTTP ${upstreamRes.status} for ${targetUrl.slice(0, 75)}`);
      return res.status(upstreamRes.status).json({
        error: 'Failed to fetch audio stream from CDN',
        status: upstreamRes.status,
        hint
      });
    }

    res.status(upstreamRes.status);
    res.setHeader(
      'Content-Type',
      inline ? (upstreamRes.headers.get('content-type') || 'audio/flac') : 'application/octet-stream'
    );
    for (const h of ['content-length', 'content-range', 'accept-ranges']) {
      const val = upstreamRes.headers.get(h);
      if (val) res.setHeader(h, val);
    }
    res.setHeader(
      'Content-Disposition',
      `${inline ? 'inline' : 'attachment'}; filename="${safeName.replace(/"/g, '')}"`
    );

    if (!upstreamRes.body) {
      return res.status(502).json({ error: 'Upstream CDN returned empty body' });
    }

    const nodeStream = Readable.fromWeb(upstreamRes.body);
    nodeStream.on('error', (err) => {
      evt(`[CDN] stream error: ${err?.message || err}`);
      if (!res.headersSent) res.status(502).end();
      else res.destroy(err);
    });
    nodeStream.pipe(res);
  } catch (err) {
    if (abortController.signal.aborted) return;
    evt(`[CDN] proxy error: ${err?.message || err}`);
    if (!res.headersSent) {
      return res.status(502).json({
        error: 'Failed to fetch audio stream from CDN',
        details: String(err?.message || err)
      });
    }
    res.destroy(err);
  }
}

// 3. CDN Proxy Streaming Endpoint
app.get('/cdn', (req, res) => {
  const targetUrl = String(req.query.url || '').trim();
  const filename = String(req.query.filename || 'track.flac').trim();
  const inline = req.query.inline === '1';
  return streamFromCdn(req, res, targetUrl, filename, inline);
});

// ---------------- BITCHORD /stream & /play ENDPOINTS ----------------

app.get(['/stream/:id', '/stream'], async (req, res) => {
  const rawId = String(req.params.id || req.query.id || '').trim();
  const forceProxy = req.query.mode === 'proxy';
  const requestedQuality = String(req.query.quality || 'lossless').trim();
  const titleQuery = String(req.query.title || '').trim();
  const artistQuery = String(req.query.artist || '').trim();
  const durationQuery = Number(req.query.duration || req.query.durationSec || 0);

  if (!rawId) return res.status(400).json({ error: 'Missing track id' });

  const cachedMeta = metaCache.get(rawId) || {};
  const title = titleQuery || cachedMeta.title || '';
  const artist = artistQuery || cachedMeta.artists?.[0] || cachedMeta.artist || '';
  const duration = durationQuery || cachedMeta.durationSec || 0;

  // Step 1: Check preparedCache (from POST /prepare or previous /stream call)
  let prepared = getCache(preparedCache, rawId);

  // Step 2: Parallel Tidal ID resolve (song.link + iTunes->song.link + MusicBrainz)
  let tidalId = /^\d+$/.test(rawId) ? rawId : getCache(tidalIdCache, rawId);
  if (!prepared && !tidalId) {
    tidalId = await resolveTidalTrackId(title, artist, duration, rawId);
  }
  if (!prepared && tidalId) {
    prepared = getCache(preparedCache, tidalId);
  }

  // Step 3: If PREPARE_UPSTREAM_URL is set, fetch fresh signed URL from user's own backend
  if (!prepared && PREPARE_UPSTREAM_URL && (tidalId || rawId)) {
    const result = await callUpstreamPrepare({
      id: tidalId || rawId,
      source_id: tidalId || rawId,
      source: 'TIDAL',
      title,
      artist,
      duration,
      quality: requestedQuality
    });
    if (result.ok && result.data?.u) {
      prepared = result.data;
      setCache(preparedCache, rawId, prepared, PREPARED_TTL_MS, 500);
      if (tidalId) setCache(preparedCache, tidalId, prepared, PREPARED_TTL_MS, 500);
    } else if (!result.ok) {
      return res.status(result.status || 502).json({
        error: result.error,
        id: rawId,
        tidalId: tidalId || null,
        details: result.details
      });
    }
  }

  // Step 4: Return BitChord stream payload if we have a signed CDN URL
  if (prepared?.u && isAllowedCdnUrl(prepared.u)) {
    const baseUrl = getBaseUrl(req);
    const proxiedUrl = `${baseUrl}/cdn?url=${encodeURIComponent(prepared.u)}&filename=${encodeURIComponent(prepared.n || 'track.flac')}&inline=1`;
    const streamUrl = forceProxy ? proxiedUrl : prepared.u;
    const isFlac = /flac/i.test(String(prepared.tagfmt || prepared.fmt || prepared.q || ''));

    return res.json({
      url: streamUrl,
      streamUrl,
      proxyUrl: proxiedUrl,
      id: rawId,
      tidalId: tidalId || prepared.m?.source_id || undefined,
      quality: prepared.fmt || requestedQuality,
      audioQuality: prepared.fmt || requestedQuality,
      format: isFlac ? 'flac' : 'mp4',
      container: isFlac ? 'flac' : 'mp4',
      codec: isFlac ? 'flac' : 'aac',
      manifest: 'none',
      streamType: 'progressive',
      mimeType: isFlac ? 'audio/flac' : 'audio/mp4',
      duration: Number(prepared.m?.duration || duration || 0) || undefined,
      encrypted: false,
      expiresInSeconds: 240
    });
  }

  // No prepared URL and no PREPARE_UPSTREAM_URL configured — return clear honest message
  if (!tidalId) {
    return res.status(404).json({ error: 'Track not found on Tidal', id: rawId });
  }
  return res.status(503).json({
    error: 'No stream source configured for /prepare',
    id: rawId,
    tidalId,
    message: 'Tidal ID mil gayi hai, lekin signed FLAC URL lane ke liye PREPARE_UPSTREAM_URL env var set karein ya pehle POST /prepare mein fresh `url` bhejein.'
  });
});

// Alias /play/:id -> proxies cached prepared URL cleanly through /cdn
app.get('/play/:id', (req, res) => {
  const rawId = String(req.params.id || '').trim();
  const tidalId = getCache(tidalIdCache, rawId);
  const prepared = getCache(preparedCache, rawId) || (tidalId ? getCache(preparedCache, tidalId) : null);
  if (!prepared?.u) {
    return res.status(404).json({
      error: 'No prepared stream URL cached for this track',
      id: rawId
    });
  }
  return streamFromCdn(req, res, prepared.u, prepared.n || 'track.flac', true);
});

app.listen(PORT, HOST, () => {
  console.log(`Server running on http://${HOST}:${PORT} (Node ${process.version})`);
  console.log(`BitChord manifest: http://localhost:${PORT}/manifest.json`);
  console.log(`Prepare upstream: ${PREPARE_UPSTREAM_URL ? 'configured' : 'not set (direct /prepare url or ?demo=1 mode)'}`);
});
