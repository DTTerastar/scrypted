// Run with ts-node/register/transpile-only and FFmpeg on PATH.
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { once } = require('node:events');
const net = require('node:net');
const { setTimeout: wait } = require('node:timers/promises');
const { test } = require('node:test');
const { serveMotionStream } = require('../src/motion-stream.ts');

test('idle snapshots and motion share a decodable H.264 timeline', async () => {
    let moving = false;
    let liveStarts = 0;
    let snapshots = 0;
    const jpeg = execFileSync('ffmpeg', ['-v', 'error', '-f', 'lavfi', '-i', 'color=white:s=320x180',
        '-frames:v', '1', '-f', 'image2pipe', '-c:v', 'mjpeg', 'pipe:1']);
    const server = net.createServer(socket => serveMotionStream(socket, 'ffmpeg', {
        motion: () => moving,
        snapshot: async () => { snapshots++; return jpeg; },
        live: async () => {
            liveStarts++;
            return { inputArguments: ['-re', '-f', 'lavfi', '-i', 'color=gray:s=640x480:r=10'] };
        },
    }, console));
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const client = net.connect(server.address().port, '127.0.0.1');
    const chunks = [];
    client.on('data', chunk => chunks.push(chunk));
    try {
        await wait(2300);
        assert.equal(liveStarts, 0);
        moving = true;
        await wait(2300);
        moving = false;
        await wait(2300);
        assert.equal(liveStarts, 1);
        assert.equal(snapshots, 2);
        const input = Buffer.concat(chunks);
        const pixels = execFileSync('ffmpeg', ['-v', 'error', '-xerror', '-f', 'mpegts', '-i', 'pipe:0',
            '-vf', 'crop=2:2:(iw-2)/2:(ih-2)/2,scale=1:1', '-pix_fmt', 'gray', '-f', 'rawvideo', 'pipe:1'], { input });
        assert.ok(pixels.length >= 50);
        const firstWhite = pixels.findIndex(p => p > 230);
        const gray = pixels.findIndex((p, i) => i > firstWhite && p > 90 && p < 160);
        assert.ok(firstWhite >= 0 && gray > firstWhite && pixels.subarray(gray + 1).some(p => p > 230));
        const { frames } = JSON.parse(execFileSync('ffprobe', ['-v', 'error', '-f', 'mpegts',
            '-show_entries', 'frame=pts_time', '-of', 'json', 'pipe:0'], { input }));
        for (let i = 1; i < frames.length; i++)
            assert.ok(Math.abs(Number(frames[i].pts_time) - Number(frames[i - 1].pts_time) - 0.1) < 0.001);
    }
    finally {
        client.destroy();
        server.close();
    }
});
