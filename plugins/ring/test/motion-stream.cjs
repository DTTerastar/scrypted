// Run with ts-node/register/transpile-only and FFmpeg on PATH.
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { once } = require('node:events');
const net = require('node:net');
const { setTimeout: wait } = require('node:timers/promises');
const { test } = require('node:test');
const { serveMotionStream } = require('../src/motion-stream.ts');

test('idle snapshots and motion share a decodable H.264 timeline', async () => {
    const fs = require('node:fs');
    const path = require('node:path');
    const directory = fs.mkdtempSync(path.join(require('node:os').tmpdir(), 'ring-archive-'));
    function clip(name, color) {
        const file = path.join(directory, name + '.mp4');
        execFileSync('ffmpeg', ['-v', 'error', '-f', 'lavfi', '-i', 'color=' + color + ':s=160x90:r=10',
            '-t', '1', '-c:v', 'libx264', file]);
        return file;
    }
    const first = clip('out', 'gray'), second = clip('back', 'black');
    const jpeg = execFileSync('ffmpeg', ['-v', 'error', '-f', 'lavfi', '-i', 'color=white:s=320x180',
        '-frames:v', '1', '-f', 'image2pipe', '-c:v', 'mjpeg', 'pipe:1']);
    const laterJpeg = execFileSync('ffmpeg', ['-v', 'error', '-f', 'lavfi', '-i', 'color=0x444444:s=320x180',
        '-frames:v', '1', '-f', 'image2pipe', '-c:v', 'mjpeg', 'pipe:1']);
    let snapshots = 0;
    const start = Date.now();
    let available = false;
    const messages = [];
    const server = net.createServer(socket => serveMotionStream(socket, 'ffmpeg', {
        snapshot: async () => ++snapshots === 1 ? jpeg : laterJpeg,
        recordings: async () => available ? [
            { id: 'a', time: start + 1, url: first },
            { id: 'b', time: start + 2, url: second },
        ] : [],
        snapshotHistory: async () => [],
    }, { log: (...args) => messages.push(args), warn: console.warn }, 100, 2100));
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const client = net.connect(server.address().port, '127.0.0.1');
    const chunks = [];
    client.on('data', chunk => chunks.push(chunk));
    try {
        await wait(1200);
        available = true;
        for (let i = 0; i < 100 && messages.filter(m => m[1] === 'motion').length < 2; i++)
            await wait(100);
        await wait(600);
        assert.deepEqual(messages.filter(m => m[1] === 'motion').map(m => m[2]), [10, 10]);
        const input = Buffer.concat(chunks);
        const pixels = execFileSync('ffmpeg', ['-v', 'error', '-xerror', '-f', 'mpegts', '-i', 'pipe:0',
            '-vf', 'crop=2:2:(iw-2)/2:(ih-2)/2,scale=1:1', '-pix_fmt', 'gray', '-f', 'rawvideo', 'pipe:1'], { input });
        assert.ok(pixels.length >= 30);
        const firstWhite = pixels.findIndex(p => p > 230);
        const gray = pixels.findIndex((p, i) => i > firstWhite && p > 90 && p < 160);
        const secondClip = pixels.findIndex((p, i) => i > gray && p < 10);
        assert.ok(firstWhite >= 0 && gray > firstWhite && secondClip > gray);
        assert.ok(pixels.subarray(secondClip + 1).some(p => p >= 55 && p <= 80));
        const { frames } = JSON.parse(execFileSync('ffprobe', ['-v', 'error', '-f', 'mpegts',
            '-show_entries', 'frame=pts_time', '-of', 'json', 'pipe:0'], { input }));
        for (let i = 1; i < frames.length; i++)
            assert.ok(Math.abs(Number(frames[i].pts_time) - Number(frames[i - 1].pts_time) - 0.1) < 0.001);
    }
    finally {
        client.destroy();
        server.close();
        fs.rmSync(directory, { recursive: true, force: true });
    }
});
