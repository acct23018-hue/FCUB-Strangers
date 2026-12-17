/**
 * FCUB Strangers — Anonymous 1-on-1 University Student Text Chat Server
 *
 * Purely in-memory architecture using Node.js, Express, and Socket.io.
 * Nothing is stored permanently to any database or disk.
 */

import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import path from 'path';
import { fileURLToPath } from 'url';
import crypto from 'crypto';

// Resolve __dirname in ES Module scope
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT) || 3000;
const HOST = '0.0.0.0';

const app = express();
const httpServer = createServer(app);
const io = new Server(httpServer, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST'],
  },
  pingTimeout: 20000,
  pingInterval: 10000,
});

// Serve static frontend files from ./public
app.use(express.static(path.join(__dirname, 'public')));

// Lightweight health check endpoint
app.get('/health', (_req, res) => {
  res.json({
    ok: true,
    online: connectedSockets.size,
    waiting: waitingQueue.length,
    activeRooms: activeRooms.size,
  });
});

// Serve public/index.html for all other routes
app.get('*', (_req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// ---------------------------------------------------------------------------
// In-Memory State (No database, no permanent persistence)
// ---------------------------------------------------------------------------

const ALLOWED_TAGS = new Set([
  'Any',
  'Engineering',
  'Life Science',
  'Science',
  'Business',
  'General',
]);

// Track active socket IDs for accurate live online user count
const connectedSockets = new Set();

// Waiting queue entries: { socketId, clientId, tag, joinedAt }
const waitingQueue = [];

// Active 1-on-1 rooms: roomId -> { id, users: [idA, idB], tags: {}, clientIds: {}, matchedTag, messages: [], startedAt }
const activeRooms = new Map();

// Fast lookup: socketId -> roomId
const socketToRoom = new Map();

// Ephemeral client identity lookup: socketId -> clientId (generated on client per tab/session)
const socketToClientId = new Map();

// In-memory session blocklists: clientId -> Set<blockedClientId>
const sessionBlocklists = new Map();

// Track last partner to avoid immediately re-pairing two people who just skipped
const lastPartnerMap = new Map();

// Simple per-socket message rate limiting: socketId -> number[] (timestamps)
const messageRateMap = new Map();

// Temporary in-memory report buffer for moderation review (auto-capped, never persisted)
const temporaryReports = [];
const MAX_TEMP_REPORTS = 50;
const REPORT_MESSAGE_LIMIT = 20;

// ---------------------------------------------------------------------------
// Server-Side Privacy & Profanity Filter
// ---------------------------------------------------------------------------

// Common English & Banglish abusive words (matched on whole word boundaries)
const LATIN_ABUSIVE_WORDS = [
  'fuck', 'fucking', 'fucked', 'fucker', 'shit', 'bitch', 'asshole', 'bastard',
  'dick', 'pussy', 'whore', 'slut', 'cunt', 'motherfucker', 'mf', 'bullshit',
  'retard', 'idiot', 'dumbass', 'moron',
  // Common Banglish abusive terms
  'magi', 'khanki', 'chudi', 'chuda', 'chud', 'bainchod', 'bc', 'mc', 'madarchod',
  'bokachoda', 'bcoda', 'shawya', 'shala', 'shalar', 'kuttar', 'kutta', 'harami',
  'haramjada', 'vodai', 'bhodai', 'heda', 'chudir', 'khankir', 'bal', 'abala',
  'noti', 'randi', 'gandu', 'chutiya', 'lauda', 'lund',
];

// Common Bangla script abusive words (matched with Bengali Unicode boundaries)
const BANGLA_ABUSIVE_WORDS = [
  'মাগি', 'মাগী', 'খানকি', 'খানকী', 'চুদ', 'চুদি', 'চুদির', 'বাইনচোদ',
  'মাদারচোদ', 'বাল', 'বোকাচোদা', 'ভোদা', 'ভোদাই', 'হারামি', 'হারামজাদা',
  'কুত্তার', 'শুয়োরের', 'শুয়োরের', 'শালা', 'শালার', 'রান্ডি', 'নটি', 'নটী',
  'হেদা', 'চুদা', 'চোদা',
];

const LATIN_ABUSIVE_REGEX = new RegExp(
  `\\b(?:${LATIN_ABUSIVE_WORDS.join('|')})\\b`,
  'gi'
);

const BANGLA_ABUSIVE_REGEX = new RegExp(
  `(?<![\\u0980-\\u09FF])(?:${BANGLA_ABUSIVE_WORDS.join('|')})(?![\\u0980-\\u09FF])`,
  'g'
);

// Email addresses (standard and lightly obfuscated)
const EMAIL_REGEX =
  /[a-zA-Z0-9._%+-]+\s*(?:\[at\]|\(at\)|@)\s*[a-zA-Z0-9.-]+\s*(?:\[dot\]|\(dot\)|\.)\s*[a-zA-Z]{2,}/gi;

// URLs (http/https, www., and common domain links)
const URL_WITH_PROTOCOL_REGEX = /https?:\/\/[^\s<>"']+/gi;
const URL_WWW_REGEX = /\bwww\.[^\s<>"']+/gi;
const URL_DOMAIN_REGEX =
  /\b(?:(?:youtu\.be|forms\.gle)\/[^\s<>"']+|(?:[a-zA-Z0-9-]+\.)+(?:com|net|org|edu|gov|ac\.bd|com\.bd|edu\.bd|org\.bd|gov\.bd|net\.bd|bd|io|me|ly|gg|co|info|xyz|app|dev|tv|cc|uk|us)\b(?:\/[^\s<>"']*)?)/gi;

// BD phone numbers in English (0-9) and Bangla (০-৯) digits, with optional +88/88 prefix and separators
const BD_PHONE_WITH_CC_REGEX =
  /(?:\+?88|\+?৮৮)[\s\-._]*[0০]?[1১][3-9৩-৯](?:[\s\-._]*[0-9০-৯]){8}(?![0-9০-৯])/g;
const BD_PHONE_LOCAL_REGEX =
  /(?<![0-9০-৯])[0০][1১][3-9৩-৯](?:[\s\-._]*[0-9০-৯]){8}(?![0-9০-৯])/g;

// Generic international phone numbers (e.g. +1 415 555 0199)
const INTL_PHONE_REGEX =
  /(?:\+|00)[1-9০-৯][0-9০-৯]{0,2}[\s\-._]?\(?[0-9০-৯]{2,4}\)?(?:[\s\-._]*[0-9০-৯]){6,10}(?![0-9০-৯])/g;

/**
 * Masks sensitive personal data (BD/Bangla & international phone numbers, emails, URLs)
 * and common abusive words with '***'.
 */
function sanitizeAndMaskMessage(rawText) {
  let masked = rawText;

  // 1. Mask emails before URLs so the entire email becomes '***'
  masked = masked.replace(EMAIL_REGEX, '***');

  // 2. Mask URLs
  masked = masked.replace(URL_WITH_PROTOCOL_REGEX, '***');
  masked = masked.replace(URL_WWW_REGEX, '***');
  masked = masked.replace(URL_DOMAIN_REGEX, '***');

  // 3. Mask phone numbers (BD English/Bangla digits + international)
  masked = masked.replace(BD_PHONE_WITH_CC_REGEX, '***');
  masked = masked.replace(BD_PHONE_LOCAL_REGEX, '***');
  masked = masked.replace(INTL_PHONE_REGEX, '***');

  // 4. Mask abusive words (Latin/Banglish & Bangla script)
  masked = masked.replace(LATIN_ABUSIVE_REGEX, '***');
  masked = masked.replace(BANGLA_ABUSIVE_REGEX, '***');

  return {
    text: masked,
    wasMasked: masked !== rawText,
  };
}

// ---------------------------------------------------------------------------
// Matching & Room Helpers
// ---------------------------------------------------------------------------

function normalizeTag(tag) {
  if (typeof tag === 'string' && ALLOWED_TAGS.has(tag)) {
    return tag;
  }
  return 'Any';
}

function isBlocked(clientA, clientB) {
  if (!clientA || !clientB) return false;
  const setA = sessionBlocklists.get(clientA);
  const setB = sessionBlocklists.get(clientB);
  return Boolean((setA && setA.has(clientB)) || (setB && setB.has(clientA)));
}

function blockPair(clientA, clientB) {
  if (!clientA || !clientB) return;
  if (!sessionBlocklists.has(clientA)) sessionBlocklists.set(clientA, new Set());
  if (!sessionBlocklists.has(clientB)) sessionBlocklists.set(clientB, new Set());
  sessionBlocklists.get(clientA).add(clientB);
  sessionBlocklists.get(clientB).add(clientA);
}

function areTagsCompatible(tagA, tagB) {
  return tagA === 'Any' || tagB === 'Any' || tagA === tagB;
}

function resolveMatchedTag(tagA, tagB) {
  if (tagA === tagB) return tagA;
  if (tagA === 'Any') return tagB;
  if (tagB === 'Any') return tagA;
  return 'Any';
}

function removeFromQueue(socketId) {
  const idx = waitingQueue.findIndex((entry) => entry.socketId === socketId);
  if (idx !== -1) {
    waitingQueue.splice(idx, 1);
    return true;
  }
  return false;
}

function broadcastOnlineCount() {
  io.emit('online:count', { count: connectedSockets.size });
}

function cleanupRoom(roomId, reasonForPartner, initiatorSocketId = null) {
  const room = activeRooms.get(roomId);
  if (!room) return null;

  for (const memberId of room.users) {
    socketToRoom.delete(memberId);
    const memberSocket = io.sockets.sockets.get(memberId);
    if (memberSocket) {
      memberSocket.leave(roomId);
      if (initiatorSocketId && memberId !== initiatorSocketId && reasonForPartner) {
        memberSocket.emit('chat:ended', { reason: reasonForPartner });
      }
    }
  }

  // Wipe messages from active room memory
  room.messages = [];
  activeRooms.delete(roomId);
  return room;
}

function tryMatchSocket(socket, tag) {
  const clientId = socketToClientId.get(socket.id) || socket.id;

  // Prefer candidates who are compatible, not blocked, and not the immediate last partner
  let matchIndex = waitingQueue.findIndex((candidate) => {
    if (candidate.socketId === socket.id) return false;
    if (!areTagsCompatible(tag, candidate.tag)) return false;
    if (isBlocked(clientId, candidate.clientId)) return false;
    if (lastPartnerMap.get(clientId) === candidate.clientId) return false;
    return true;
  });

  // Fallback: if the only compatible non-blocked person in queue was last partner, allow rematch
  if (matchIndex === -1) {
    matchIndex = waitingQueue.findIndex((candidate) => {
      if (candidate.socketId === socket.id) return false;
      if (!areTagsCompatible(tag, candidate.tag)) return false;
      if (isBlocked(clientId, candidate.clientId)) return false;
      return true;
    });
  }

  if (matchIndex === -1) {
    waitingQueue.push({
      socketId: socket.id,
      clientId,
      tag,
      joinedAt: Date.now(),
    });
    socket.emit('queue:waiting', { tag });
    return;
  }

  const [partnerEntry] = waitingQueue.splice(matchIndex, 1);
  const partnerSocket = io.sockets.sockets.get(partnerEntry.socketId);

  // Guard against stale disconnected socket in queue
  if (!partnerSocket || !partnerSocket.connected) {
    tryMatchSocket(socket, tag);
    return;
  }

  const roomId = crypto.randomUUID();
  const matchedTag = resolveMatchedTag(tag, partnerEntry.tag);

  const room = {
    id: roomId,
    users: [socket.id, partnerSocket.id],
    tags: {
      [socket.id]: tag,
      [partnerSocket.id]: partnerEntry.tag,
    },
    clientIds: {
      [socket.id]: clientId,
      [partnerSocket.id]: partnerEntry.clientId,
    },
    matchedTag,
    messages: [], // Bounded to last 20 messages strictly in memory for report review
    startedAt: Date.now(),
  };

  activeRooms.set(roomId, room);
  socketToRoom.set(socket.id, roomId);
  socketToRoom.set(partnerSocket.id, roomId);

  lastPartnerMap.set(clientId, partnerEntry.clientId);
  lastPartnerMap.set(partnerEntry.clientId, clientId);

  socket.join(roomId);
  partnerSocket.join(roomId);

  socket.emit('chat:matched', {
    roomId,
    yourTag: tag,
    partnerTag: partnerEntry.tag,
    matchedTag,
  });

  partnerSocket.emit('chat:matched', {
    roomId,
    yourTag: partnerEntry.tag,
    partnerTag: tag,
    matchedTag,
  });
}

// ---------------------------------------------------------------------------
// Socket.io Connection Lifecycle
// ---------------------------------------------------------------------------

io.on('connection', (socket) => {
  connectedSockets.add(socket.id);

  // Associate optional ephemeral client ID (tab-scoped, not stored in DB)
  const rawClientId = socket.handshake.auth?.clientId;
  const clientId =
    typeof rawClientId === 'string' && rawClientId.length >= 8 && rawClientId.length <= 64
      ? rawClientId
      : socket.id;
  socketToClientId.set(socket.id, clientId);

  // Immediately send and broadcast live online count
  broadcastOnlineCount();

  // Join matching queue with chosen faculty/interest tag
  socket.on('queue:join', (payload = {}) => {
    const tag = normalizeTag(payload.tag);

    // Clean up any existing queue entry or active room
    removeFromQueue(socket.id);
    const existingRoomId = socketToRoom.get(socket.id);
    if (existingRoomId) {
      cleanupRoom(existingRoomId, 'partner_left', socket.id);
    }

    tryMatchSocket(socket, tag);
  });

  // Cancel searching while in queue
  socket.on('queue:leave', () => {
    removeFromQueue(socket.id);
    socket.emit('queue:left');
  });

  // Handle incoming 1-on-1 text message
  socket.on('chat:message', (payload = {}) => {
    const roomId = socketToRoom.get(socket.id);
    if (!roomId) return;

    const room = activeRooms.get(roomId);
    if (!room) return;

    if (typeof payload.text !== 'string') return;
    const trimmed = payload.text.trim();
    if (!trimmed) return;

    // Rate limit: max 15 messages per 10 seconds per socket
    const now = Date.now();
    const recent = (messageRateMap.get(socket.id) || []).filter((ts) => now - ts < 10000);
    if (recent.length >= 15) {
      socket.emit('chat:error', {
        code: 'RATE_LIMIT',
        message: 'You are sending messages too quickly. Please wait a moment.',
      });
      return;
    }
    recent.push(now);
    messageRateMap.set(socket.id, recent);

    // Enforce maximum length and apply server-side privacy & profanity filter
    const boundedText = trimmed.slice(0, 1000);
    const { text: cleanText, wasMasked } = sanitizeAndMaskMessage(boundedText);

    const messageRecord = {
      id: crypto.randomUUID(),
      senderId: socket.id,
      senderRole: room.users[0] === socket.id ? 'UserA' : 'UserB',
      text: cleanText,
      timestamp: now,
    };

    // Keep only the last 20 messages in memory for moderation review on Report
    room.messages.push(messageRecord);
    if (room.messages.length > REPORT_MESSAGE_LIMIT) {
      room.messages.shift();
    }

    // Deliver tailored payload to sender and partner
    const partnerId = room.users.find((id) => id !== socket.id);
    const partnerSocket = partnerId ? io.sockets.sockets.get(partnerId) : null;

    socket.emit('chat:message', {
      id: messageRecord.id,
      text: cleanText,
      isSelf: true,
      wasMasked,
      timestamp: now,
    });

    if (partnerSocket) {
      partnerSocket.emit('chat:message', {
        id: messageRecord.id,
        text: cleanText,
        isSelf: false,
        wasMasked,
        timestamp: now,
      });
    }
  });

  // Relay typing indicator to partner only
  socket.on('chat:typing', (payload = {}) => {
    const roomId = socketToRoom.get(socket.id);
    if (!roomId) return;

    const room = activeRooms.get(roomId);
    if (!room) return;

    const partnerId = room.users.find((id) => id !== socket.id);
    if (!partnerId) return;

    const partnerSocket = io.sockets.sockets.get(partnerId);
    if (partnerSocket) {
      partnerSocket.emit('chat:typing', { isTyping: Boolean(payload.isTyping) });
    }
  });

  // Next / Skip: leave current chat and optionally immediately search for a new match
  socket.on('chat:next', (payload = {}) => {
    const roomId = socketToRoom.get(socket.id);
    if (roomId) {
      cleanupRoom(roomId, 'partner_left', socket.id);
    }
    removeFromQueue(socket.id);

    const tag = normalizeTag(payload.tag);
    socket.emit('chat:ended', { reason: 'self_skipped' });

    if (payload.autoRequeue !== false) {
      tryMatchSocket(socket, tag);
    }
  });

  // Stop chat and return to lobby
  socket.on('chat:stop', () => {
    removeFromQueue(socket.id);
    const roomId = socketToRoom.get(socket.id);
    if (roomId) {
      cleanupRoom(roomId, 'partner_left', socket.id);
      socket.emit('chat:ended', { reason: 'self_left' });
    }
  });

  // Report & Block: disconnects chat, blocks partner in session, and logs last 20 messages temporarily
  socket.on('chat:report', (payload = {}) => {
    const roomId = socketToRoom.get(socket.id);
    if (!roomId) return;

    const room = activeRooms.get(roomId);
    if (!room) return;

    const reason =
      typeof payload.reason === 'string' && payload.reason.trim()
        ? payload.reason.trim().slice(0, 120)
        : 'Inappropriate behavior';

    const partnerId = room.users.find((id) => id !== socket.id);
    const reporterClientId = room.clientIds[socket.id];
    const reportedClientId = partnerId ? room.clientIds[partnerId] : null;

    // Snapshot up to last 20 messages cleanly before room cleanup
    const snapshot = room.messages.slice(-REPORT_MESSAGE_LIMIT).map((msg) => ({
      sender: msg.senderId === socket.id ? 'Reporter' : 'ReportedUser',
      time: new Date(msg.timestamp).toISOString(),
      text: msg.text,
    }));

    const reportEntry = {
      reportId: crypto.randomUUID(),
      createdAt: new Date().toISOString(),
      matchedTag: room.matchedTag,
      reason,
      messageCount: snapshot.length,
      messages: snapshot,
    };

    // Store temporarily in bounded in-memory array (expires on restart, max 50 entries)
    temporaryReports.push(reportEntry);
    if (temporaryReports.length > MAX_TEMP_REPORTS) {
      temporaryReports.shift();
    }

    // Cleanly log report to server console for review
    console.warn('\n================ [FCUB STRANGERS REPORT] ================');
    console.warn(`Report ID : ${reportEntry.reportId}`);
    console.warn(`Timestamp : ${reportEntry.createdAt}`);
    console.warn(`Faculty   : ${reportEntry.matchedTag}`);
    console.warn(`Reason    : ${reportEntry.reason}`);
    console.warn(`Messages  : (Last ${snapshot.length} captured)`);
    if (snapshot.length === 0) {
      console.warn('  (No messages exchanged before report)');
    } else {
      snapshot.forEach((m, index) => {
        console.warn(`  ${String(index + 1).padStart(2, '0')}. [${m.time}] ${m.sender}: ${m.text}`);
      });
    }
    console.warn('===========================================================\n');

    // Block reported partner in memory for this session
    if (reporterClientId && reportedClientId) {
      blockPair(reporterClientId, reportedClientId);
    }

    // Disconnect room (partner sees neutral disconnect message for safety)
    cleanupRoom(roomId, 'partner_left', socket.id);
    socket.emit('chat:ended', {
      reason: 'reported',
      reportId: reportEntry.reportId,
    });
  });

  // Handle full socket disconnect
  socket.on('disconnect', () => {
    connectedSockets.delete(socket.id);
    removeFromQueue(socket.id);
    messageRateMap.delete(socket.id);

    const roomId = socketToRoom.get(socket.id);
    if (roomId) {
      cleanupRoom(roomId, 'partner_disconnected', socket.id);
    }

    socketToClientId.delete(socket.id);
    broadcastOnlineCount();
  });
});

// Start listening on 0.0.0.0:3000
httpServer.listen(PORT, HOST, () => {
  console.log(`FCUB Strangers server listening on http://${HOST}:${PORT}`);
});
