'use strict';
const https = require('https');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const WebSocket = require('ws');
const protobuf = require('protobufjs');

// ── Config ──────────────────────────────────────────────────────────────────
const PORT = process.env.PORT || 3000;
const CASDOOR_URL = process.env.CASDOOR_URL || 'http://localhost:8000';

const CASDOOR = {
    clientId: 'e9a13cac48270417a32e',
    clientSecret: 'c1b15629e5a650af03bd9aae66a59dbd7e64221f',
    redirectUri: `https://localhost:${PORT}/callback`,
};

const AVAILABLE_SYMBOLS = ['btcusdt', 'ethusdt', 'bnbusdt', 'xrpusdt', 'adausdt'];

// ── State ───────────────────────────────────────────────────────────────────
const stateStore = new Map();   // OIDC CSRF state tokens
const sessions = new Map();   // ws → { id, user, subscriptions: Set }
const priceCache = new Map();   // symbol → last PriceUpdate object

// ── Protobuf ─────────────────────────────────────────────────────────────────
let PriceUpdate, ClientMessage, ServerMessage;

async function loadProto() {
    const root = await protobuf.load(path.join(__dirname, 'proto', 'market.proto'));
    PriceUpdate = root.lookupType('market.PriceUpdate');
    ClientMessage = root.lookupType('market.ClientMessage');
    ServerMessage = root.lookupType('market.ServerMessage');
}

function encodeServerMessage(type, priceUpdate, message) {
    const payload = { type, message: message || '' };
    if (priceUpdate) payload.priceUpdate = PriceUpdate.create(priceUpdate);
    return ServerMessage.encode(ServerMessage.create(payload)).finish();
}

// ── Utilities ──────────────────────────────────────────────────────────────
function getCookies(req) {
    const cookies = {};
    (req.headers.cookie || '').split(';').forEach(c => {
        const [k, v] = c.trim().split('=');
        if (k) cookies[k.trim()] = v?.trim();
    });
    return cookies;
}

function casdoorRequest(urlStr, options, postData) {
    return new Promise((resolve, reject) => {
        const req = http.request(urlStr, options, (res) => {
            let data = '';
            res.on('data', chunk => data += chunk);
            res.on('end', () => {
                try { resolve(JSON.parse(data)); } catch { resolve(data); }
            });
        });
        req.on('error', reject);
        if (postData) req.write(postData);
        req.end();
    });
}

async function validateToken(token) {
    try {
        const userUrl = new URL(`${CASDOOR_URL}/api/get-account`);
        const data = await casdoorRequest(`${CASDOOR_URL}/api/get-account`, {
            hostname: userUrl.hostname,
            port: parseInt(userUrl.port) || 8000,
            path: userUrl.pathname,
            method: 'GET',
            headers: { Authorization: `Bearer ${token}` },
        });
        // Casdoor returns { status: "ok", data: {...user...} }
        if (data && data.status !== 'error' && data.data) return data.data;
        return null;
    } catch {
        return null;
    }
}

function normalizeSymbol(input) {
    const low = input.toLowerCase().replace(/[^a-z]/g, '');
    if (AVAILABLE_SYMBOLS.includes(low)) return low;
    // Allow short names like "btc", "eth"
    return AVAILABLE_SYMBOLS.find(s => s.startsWith(low)) || null;
}

// ── Price Broadcasting ─────────────────────────────────────────────────────
function broadcastPriceUpdate(symbol, binanceData) {
    const update = {
        symbol: symbol.toUpperCase(),
        price: binanceData.c || '0',
        changePercent: binanceData.P || '0',
        timestamp: Date.now(),
        volume: binanceData.v || '0',
    };
    priceCache.set(symbol, update);

    const encoded = encodeServerMessage('price_update', update, '');
    for (const [ws, session] of sessions) {
        if (ws.readyState === WebSocket.OPEN && session.subscriptions.has(symbol)) {
            ws.send(encoded);
        }
    }
}

// ── Mock Mode (fallback when Binance is unreachable) ───────────────────────
function startMockMode() {
    console.log('[mock] Binance unavailable — using simulated market data');
    const prices = {
        btcusdt: 43520, ethusdt: 2285, bnbusdt: 312,
        xrpusdt: 0.62, adausdt: 0.445,
    };
    setInterval(() => {
        AVAILABLE_SYMBOLS.forEach(sym => {
            const p = prices[sym];
            const delta = (Math.random() - 0.49) * p * 0.003;
            prices[sym] = Math.max(0.0001, p + delta);
            broadcastPriceUpdate(sym, {
                c: prices[sym].toFixed(prices[sym] > 1 ? 2 : 5),
                P: ((delta / p) * 100).toFixed(2),
                v: (Math.random() * 50000 + 5000).toFixed(2),
            });
        });
    }, 2000);
}

// ── Binance WebSocket Integration ──────────────────────────────────────────
function connectToBinance() {
    const streams = AVAILABLE_SYMBOLS.map(s => `${s}@ticker`).join('/');
    const url = `wss://stream.binance.com:9443/stream?streams=${streams}`;
    console.log('[binance] Connecting to', url);

    let connected = false;
    const ws = new WebSocket(url);

    // Switch to mock mode if connection doesn't establish within 10 s
    const timeout = setTimeout(() => {
        if (!connected) { ws.terminate(); startMockMode(); }
    }, 10000);

    ws.on('open', () => {
        connected = true;
        clearTimeout(timeout);
        console.log('[binance] Connected');
    });

    ws.on('message', (data) => {
        try {
            const msg = JSON.parse(data);
            if (msg.stream && msg.data) {
                broadcastPriceUpdate(msg.stream.split('@')[0], msg.data);
            }
        } catch { /* ignore malformed frames */ }
    });

    ws.on('error', (err) => console.error('[binance] Error:', err.message));

    ws.on('close', () => {
        if (connected) {
            console.log('[binance] Disconnected — reconnecting in 5 s');
            setTimeout(connectToBinance, 5000);
        }
    });
}

// ── HTTP Request Handler ────────────────────────────────────────────────────
async function handleRequest(req, res) {
    const url = new URL(req.url, `https://localhost:${PORT}`);
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

    // ── Static / API ────────────────────────────────────────────────────────

    if (req.method === 'GET' && url.pathname === '/') {
        res.writeHead(200, { 'Content-Type': 'text/html' });
        res.end(fs.readFileSync(path.join(__dirname, 'public', 'index.html')));
        return;
    }

    // Serve .proto file so browser can load it with protobufjs
    if (req.method === 'GET' && url.pathname === '/proto/market.proto') {
        res.writeHead(200, { 'Content-Type': 'text/plain' });
        res.end(fs.readFileSync(path.join(__dirname, 'proto', 'market.proto')));
        return;
    }

    if (req.method === 'GET' && url.pathname === '/symbols') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(AVAILABLE_SYMBOLS.map(s => s.toUpperCase())));
        return;
    }

    // ── OIDC: /login ────────────────────────────────────────────────────────
    if (req.method === 'GET' && url.pathname === '/login') {
        const state = crypto.randomBytes(16).toString('hex');
        stateStore.set(state, true);
        const authUrl = new URL(`${CASDOOR_URL}/login/oauth/authorize`);
        authUrl.searchParams.set('client_id', CASDOOR.clientId);
        authUrl.searchParams.set('response_type', 'code');
        authUrl.searchParams.set('redirect_uri', CASDOOR.redirectUri);
        authUrl.searchParams.set('scope', 'openid profile email');
        authUrl.searchParams.set('state', state);
        res.writeHead(302, { Location: authUrl.toString() });
        res.end();
        return;
    }

    // ── OIDC: /callback ─────────────────────────────────────────────────────
    if (req.method === 'GET' && url.pathname === '/callback') {
        const code = url.searchParams.get('code');
        const state = url.searchParams.get('state');

        if (!stateStore.has(state)) {
            res.writeHead(400); res.end('Invalid CSRF state'); return;
        }
        stateStore.delete(state);

        const params = new URLSearchParams({
            grant_type: 'authorization_code',
            client_id: CASDOOR.clientId,
            client_secret: CASDOOR.clientSecret,
            code,
            redirect_uri: CASDOOR.redirectUri,
        });

        try {
            const tokenUrl = new URL(`${CASDOOR_URL}/api/login/oauth/access_token`);
            const tokenData = await casdoorRequest(
                `${CASDOOR_URL}/api/login/oauth/access_token`,
                {
                    hostname: tokenUrl.hostname,
                    port: parseInt(tokenUrl.port) || 8000,
                    path: tokenUrl.pathname,
                    method: 'POST',
                    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
                },
                params.toString()
            );
            res.writeHead(302, {
                Location: `https://localhost:${PORT}`,
                'Set-Cookie': `token=${tokenData.access_token}; Path=/; HttpOnly; SameSite=Lax`,
            });
            res.end();
        } catch (err) {
            res.writeHead(500); res.end('Token exchange failed: ' + err.message);
        }
        return;
    }

    // ── /user-info ──────────────────────────────────────────────────────────
    if (req.method === 'GET' && url.pathname === '/user-info') {
        const { token } = getCookies(req);
        if (!token) {
            res.writeHead(401, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: 'Unauthorized' }));
            return;
        }
        const user = await validateToken(token);
        if (!user) {
            res.writeHead(401, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: 'Invalid token' }));
            return;
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(user));
        return;
    }

    res.writeHead(404); res.end('Not found');
}

// ── WebSocket Server Setup ─────────────────────────────────────────────────
function setupWebSocket(server) {
    const wss = new WebSocket.Server({ noServer: true });

    // Handle upgrade manually so we can validate the token before accepting
    server.on('upgrade', async (req, socket, head) => {
        const url = new URL(req.url, `https://localhost:${PORT}`);
        if (url.pathname !== '/ws') { socket.destroy(); return; }

        // Accept token from HttpOnly cookie (same-origin browser) or query param
        const cookies = getCookies(req);
        const token = cookies.token || url.searchParams.get('token');

        if (!token) {
            socket.write('HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n');
            socket.destroy();
            return;
        }

        const user = await validateToken(token);
        if (!user) {
            socket.write('HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n');
            socket.destroy();
            return;
        }

        wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req, user));
    });

    wss.on('connection', (ws, _req, user) => {
        const sessionId = crypto.randomBytes(8).toString('hex');
        sessions.set(ws, { id: sessionId, user, subscriptions: new Set() });

        console.log(`[ws] Session opened: ${sessionId}  user: ${user.name || user.email}`);

        // Send welcome (Protobuf)
        ws.send(encodeServerMessage('connected', null,
            `Welcome, ${user.name || user.email}! Session: ${sessionId}`));

        ws.on('message', (data, isBinary) => {
            // Only accept binary (Protobuf-encoded) client messages
            if (!isBinary) return;
            try {
                const msg = ClientMessage.decode(new Uint8Array(data));
                const session = sessions.get(ws);
                if (!session) return;

                if (msg.type === 'subscribe') {
                    const added = [];
                    (msg.symbols || []).forEach(s => {
                        const sym = normalizeSymbol(s);
                        if (!sym) return;
                        session.subscriptions.add(sym);
                        added.push(sym);
                        // Immediately deliver cached price if available
                        if (priceCache.has(sym)) {
                            ws.send(encodeServerMessage('price_update', priceCache.get(sym), ''));
                        }
                    });
                    ws.send(encodeServerMessage('subscribed', null,
                        `Subscribed: ${[...session.subscriptions].join(', ')}`));

                } else if (msg.type === 'unsubscribe') {
                    (msg.symbols || []).forEach(s => {
                        const sym = normalizeSymbol(s);
                        if (sym) session.subscriptions.delete(sym);
                    });
                    ws.send(encodeServerMessage('unsubscribed', null,
                        `Unsubscribed from: ${(msg.symbols || []).join(', ')}`));
                }
            } catch (err) {
                console.error('[ws] Message decode error:', err.message);
            }
        });

        ws.on('close', () => {
            console.log(`[ws] Session closed: ${sessions.get(ws)?.id}`);
            sessions.delete(ws);
        });

        ws.on('error', (err) => {
            console.error('[ws] Socket error:', err.message);
            sessions.delete(ws);
        });
    });
}

// ── Main ───────────────────────────────────────────────────────────────────
async function main() {
    await loadProto();

    const server = https.createServer({
        key: fs.readFileSync(path.join(__dirname, 'key.pem')),
        cert: fs.readFileSync(path.join(__dirname, 'cert.pem')),
    }, handleRequest);

    setupWebSocket(server);
    connectToBinance();

    server.listen(PORT, () => {
        console.log(`Server:    https://localhost:${PORT}`);
        console.log(`WebSocket: wss://localhost:${PORT}/ws`);
    });
}

main().catch(console.error);
