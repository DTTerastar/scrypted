import { spawn, ChildProcess } from 'child_process';
import { Socket } from 'net';
import { ResponseMediaStreamOptions } from '@scrypted/sdk';

const width = 1280;
const height = 720;
const fps = 10;
const frameBytes = width * height * 3 / 2;
const scale = 'scale=1280:720:force_original_aspect_ratio=decrease,pad=1280:720:(ow-iw)/2:(oh-ih)/2,setsar=1';
export const motionStreamOptions: ResponseMediaStreamOptions = {
    id: 'motion-snapshots',
    name: 'Motion and Snapshots',
    source: 'synthetic',
    container: 'mpegts',
    video: { codec: 'h264', width, height, fps },
    audio: null,
    allowBatteryPrebuffer: true,
};

interface Recording {
    id: string;
    time: number;
    url: string;
}

interface Sources {
    snapshot(): Promise<Buffer>;
    nextSnapshot?(after: number): Promise<{ time: number; input: Buffer }>;
    recordings(from: number, to: number): Promise<Recording[]>;
    completedBeforeJoin?: Set<string>;
    completed?(key: string, time: number): void;
}

export function serveMotionStream(client: Socket, ffmpeg: string, sources: Sources, logger: Console,
    pollMs = 30_000, snapshotMs = 180_000) {
    const encoder = spawn(ffmpeg, [
        '-hide_banner', '-loglevel', 'error', '-f', 'rawvideo', '-pix_fmt', 'yuv420p',
        '-video_size', width + 'x' + height, '-framerate', String(fps), '-i', 'pipe:0',
        '-an', '-c:v', 'libx264', '-threads', '2', '-preset', 'veryfast', '-tune', 'zerolatency',
        '-g', String(fps * 2), '-keyint_min', String(fps * 2), '-sc_threshold', '0',
        '-bf', '0', '-f', 'mpegts', '-muxdelay', '0', 'pipe:1',
    ], { stdio: ['pipe', 'pipe', 'ignore'] });
    let frame: Buffer = Buffer.alloc(frameBytes, 128);
    frame.fill(16, 0, width * height);
    type Item = { key: string; time: number; input: string | Buffer; stills: boolean };
    const queue = new Map<string, Item>();
    const played = new Map<string, number>();
    const retryAt = new Map<string, number>();
    const joined = Date.now();
    let closed = false;
    let playing = false;
    let child: ChildProcess;
    let polling = false;
    let fetching = false;
    let waitingForSnapshot = false;
    let latestSnapshot = joined;
    let newestStillTime = -Infinity;
    function offerStill(time: number, input: Buffer) {
        if (closed || time <= newestStillTime) return;
        newestStillTime = time;
        queue.set('still', { key: 'still', time, input, stills: true });
    }

    let lastStill = frame;

    async function poll() {
        if (polling || closed) return;
        polling = true;
        const now = Date.now();
        const from = Math.max(joined - 30 * 60_000, now - 60 * 60_000);
        try {
            for (const item of await sources.recordings(from, now)) {
                const key = 'motion-' + item.id;
                if (!closed && item.url && item.time >= from && !played.has(key) && !sources.completedBeforeJoin?.has(key))
                    queue.set(key, { key, time: item.time, input: item.url, stills: false });
            }
            for (const [key, time] of played)
                if (time < now - 60 * 60_000) played.delete(key);
        } catch (error) {
            logger.warn('Ring recording history request failed', error?.response?.statusCode || error?.name);
        } finally {
            polling = false;
        }
    }

    async function snapshot() {
        if (fetching || closed) return;
        fetching = true;
        const time = Date.now();
        try {
            const input = await sources.snapshot();
            offerStill(Number((input as Buffer & { timeMillis?: number }).timeMillis) || time, input);
        } catch {
            logger.warn('Ring snapshot unavailable');
        } finally {
            fetching = false;
        }
    }

    async function nextSnapshot() {
        if (closed || waitingForSnapshot || !sources.nextSnapshot) return;
        waitingForSnapshot = true;
        try {
            const image = await sources.nextSnapshot(latestSnapshot);
            if (!closed && image && image.time > latestSnapshot) {
                latestSnapshot = image.time;
                offerStill(image.time, image.input);
            }
        } catch {
            // A long poll can time out with no new image. The periodic JPEG fetch
            // runs independently, including when Ring has no Snapshot Capture.
        } finally {
            waitingForSnapshot = false;
        }
    }

    async function play(item: Item) {
        playing = true;
        const jpeg = Buffer.isBuffer(item.input);
        let frames = 0;
        try {
            const args = typeof item.input === 'string'
                ? [...(/^https?:/.test(item.input) ? ['-rw_timeout', '15000000'] : []), '-i', item.input]
                : ['-f', 'image2pipe', '-i', 'pipe:0'];
            const filter = item.stills ? scale : 'fps=' + fps + ':eof_action=pass,' + scale;
            child = spawn(ffmpeg, ['-nostdin', '-v', 'error', ...args, '-map', '0:v:0', '-an',
                '-vf', filter, '-vsync', '0', '-threads', '1', '-pix_fmt', 'yuv420p',
                '-f', 'rawvideo', 'pipe:1'], { stdio: ['pipe', 'pipe', 'ignore'] });
            const done = new Promise<boolean>(resolve => {
                child.once('error', () => resolve(false));
                child.once('close', code => resolve(code === 0));
            });
            child.stdin.on('error', () => {});
            child.stdin.end(jpeg ? item.input : undefined);
            // Consume at the encoder's pace, so a downloaded clip cannot rush past Frigate.
            let data = Buffer.allocUnsafe(frameBytes);
            let used = 0;
            for await (const chunk of child.stdout) {
                let offset = 0;
                while (!closed && offset < chunk.length) {
                    const count = Math.min(chunk.length - offset, frameBytes - used);
                    chunk.copy(data, used, offset, offset + count);
                    used += count;
                    offset += count;
                    if (used !== frameBytes) continue;
                    frame = data;
                    if (item.stills) lastStill = data;
                    frames++;
                    for (let tick = 0; !closed && tick < (item.stills ? fps : 1); tick++)
                        await new Promise<void>(resolve => { nextFrame = resolve; });
                    data = Buffer.allocUnsafe(frameBytes);
                    used = 0;
                }
            }
            if (!await done || !frames) throw new Error('decode failed');
            if (!jpeg) {
                played.set(item.key, item.time);
                sources.completed?.(item.key, item.time);
                queue.delete(item.key);
            }
            retryAt.delete(item.key);
            logger.log(jpeg ? 'Injected Ring snapshot' : 'Injected Ring archive', jpeg ? '' : item.key.split('-')[0], frames);
        } catch {
            if (!closed) {
                logger.warn('Ring media decode failed', jpeg ? 'snapshot' : 'archive');
                if (!jpeg) {
                    if (Date.now() - item.time > 60 * 60_000) queue.delete(item.key);
                    else retryAt.set(item.key, Date.now() + pollMs);
                }
            }
        } finally {
            child?.kill('SIGKILL');
            child = undefined;
            frame = lastStill;
            playing = false;
        }
    }

    let nextFrame: (() => void) | undefined;
    const tick = setInterval(() => {
        if (encoder.stdin.destroyed || encoder.stdin.writableNeedDrain) return;
        encoder.stdin.write(frame);
        nextFrame?.();
        nextFrame = undefined;
        if (!playing) {
            const next = [...queue.values()].filter(item => (retryAt.get(item.key) || 0) <= Date.now())
                .sort((a, b) => a.time - b.time)[0];
            if (next) {
                if (next.stills) queue.delete(next.key);
                void play(next);
            }
        }
    }, 1000 / fps);
    const nextTimer = setInterval(nextSnapshot, 10_000);
    const historyTimer = setInterval(poll, pollMs);
    const snapshotTimer = setInterval(snapshot, snapshotMs);
    void snapshot();
    void poll();

    function close() {
        if (closed) return;
        closed = true;
        clearInterval(tick);
        clearInterval(nextTimer);
        clearInterval(historyTimer);
        clearInterval(snapshotTimer);
        nextFrame?.();
        child?.kill('SIGKILL');
        encoder.kill('SIGKILL');
        client.destroy();
    }
    encoder.on('error', close);
    encoder.on('close', close);
    encoder.stdin.on('error', close);
    client.on('error', close);
    client.on('close', close);
    encoder.stdout.pipe(client);
}
