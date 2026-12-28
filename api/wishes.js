// Buku tamu bersama: GET = daftar ucapan, POST = kirim ucapan. Data disimpan di Redis (REDIS_URL).
const { createHash } = require('node:crypto');
const { createClient } = require('redis');

const WISHES_KEY = 'wishes:hesa';
const MAX_STORED = 2000;
const MAX_SHOWN = 300;
const MAX_NAME = 60;
const MAX_MESSAGE = 500;
const STATUSES = ['Hadir', 'Masih Ragu', 'Berhalangan'];
// Longgar karena banyak tamu bisa berbagi satu IP (operator seluler / WiFi rumah)
const RATE_LIMIT = 20;
const RATE_WINDOW_SECONDS = 600;

// Satu koneksi singkat per permintaan: tidak ada koneksi basi saat function dibekukan Vercel
async function withRedis(run) {
  if (!process.env.REDIS_URL) throw new Error('REDIS_URL is missing');
  const client = createClient({
    url: process.env.REDIS_URL,
    socket: { connectTimeout: 5000, reconnectStrategy: false }
  });
  client.on('error', error => console.error('Redis:', error.message));
  try {
    await client.connect();
    return await run(client);
  } finally {
    if (client.isOpen) client.destroy();
  }
}

function readBody(req) {
  // Wajib JSON: situs lain tidak bisa mengirimnya tanpa izin CORS
  if (!String(req.headers['content-type'] || '').startsWith('application/json')) return null;
  try {
    const body = req.body; // Vercel melempar error bila JSON rusak
    return body && typeof body === 'object' ? body : null;
  } catch {
    return null;
  }
}

const clean = value => (typeof value === 'string' ? value.trim() : '');

module.exports = async function handler(req, res) {
  res.setHeader('Cache-Control', 'no-store');

  try {
    if (req.method === 'GET') {
      const items = await withRedis(client => client.lRange(WISHES_KEY, 0, MAX_SHOWN - 1));
      return res.status(200).json({ wishes: items.map(item => JSON.parse(item)) });
    }

    if (req.method !== 'POST') {
      res.setHeader('Allow', 'GET, POST');
      return res.status(405).json({ error: 'Metode tidak didukung.' });
    }

    const body = readBody(req);
    if (!body) return res.status(400).json({ error: 'Data tidak valid.' });

    const wish = { name: clean(body.name), status: body.status, message: clean(body.message) };

    // Kolom jebakan: tidak terlihat oleh tamu, hanya bot yang mengisinya
    if (clean(body.website)) return res.status(201).json({ wish });

    if (!wish.name || !wish.message || !STATUSES.includes(wish.status)
      || wish.name.length > MAX_NAME || wish.message.length > MAX_MESSAGE) {
      return res.status(400).json({ error: 'Mohon periksa kembali nama dan ucapan Anda.' });
    }

    const ip = req.headers['x-real-ip'] || 'unknown';
    const rateKey = `${WISHES_KEY}:rate:${createHash('sha256').update(ip).digest('hex').slice(0, 32)}`;
    const saved = await withRedis(async client => {
      const [, count] = await client.multi()
        .set(rateKey, 0, { EX: RATE_WINDOW_SECONDS, NX: true })
        .incr(rateKey)
        .exec();
      if (count > RATE_LIMIT) return false;

      await client.multi()
        .lPush(WISHES_KEY, JSON.stringify({ ...wish, createdAt: new Date().toISOString() }))
        .lTrim(WISHES_KEY, 0, MAX_STORED - 1)
        .exec();
      return true;
    });
    if (!saved) {
      return res.status(429).json({ error: 'Terlalu banyak ucapan terkirim. Coba lagi beberapa menit lagi.' });
    }
    return res.status(201).json({ wish });
  } catch (error) {
    console.error(error);
    return res.status(500).json({ error: 'Buku tamu sedang bermasalah. Silakan coba lagi.' });
  }
};
