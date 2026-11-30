import { spawn, ChildProcess } from 'child_process';
import { Socket } from 'net';
import { FFmpegInput, ResponseMediaStreamOptions } from '@scrypted/sdk';
import { readLength } from '@scrypted/common/src/read-stream';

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

interface Sources {
    motion(): boolean;
    snapshot(): Promise<Buffer>;
    live(): Promise<FFmpegInput>;
}

// One encoder owns the timestamps, dimensions, parameter sets and GOP structure
// for the entire downstream connection. Only complete decoded frames cross the
// boundary between Ring's WebRTC session and the continuous output.
export function serveMotionStream(client: Socket, ffmpeg: string, sources: Sources, logger: Console) {
    const encoder = spawn(ffmpeg, [
        '-hide_banner', '-loglevel', 'error', '-f', 'rawvideo', '-pix_fmt', 'yuv420p',
        '-video_size', width + 'x' + height, '-framerate', String(fps), '-i', 'pipe:0',
        '-an', '-c:v', 'libx264', '-threads', '2', '-preset', 'veryfast', '-tune', 'zerolatency',
        '-g', String(fps * 2), '-keyint_min', String(fps * 2), '-sc_threshold', '0',
        '-bf', '0', '-f', 'mpegts', '-muxdelay', '0', 'pipe:1',
    ], { stdio: ['pipe', 'pipe', 'ignore'] });
    let frame: Buffer = Buffer.alloc(frameBytes, 128);
    frame.fill(16, 0, width * height);
    let closed = false;
    let live = false;
    let generation = 0;
    let nextAttempt = 0;
    let busy = false;
    let lastFrame = 0;
    let decoder: ChildProcess;

    async function readSource(epoch: number, moving: boolean) {
        let child: ChildProcess;
        try {
            const input = moving ? await sources.live() : await sources.snapshot();
            if (epoch !== generation) return;
            const args = moving ? (input as FFmpegInput).inputArguments : ['-f', 'image2pipe', '-i', 'pipe:0'];
            child = decoder = spawn(ffmpeg, [
                '-nostdin', '-hide_banner', '-loglevel', 'error', '-fflags', '+discardcorrupt',
                '-err_detect', 'explode', '-threads', '2', ...args, '-map', '0:v:0', '-an',
                '-vf', moving ? 'fps=' + fps + ',' + scale : scale, '-threads', '1', '-pix_fmt', 'yuv420p',
                ...(moving ? [] : ['-frames:v', '1']), '-f', 'rawvideo', 'pipe:1',
            ], { stdio: ['pipe', 'pipe', 'ignore'] });
            child.on('error', () => child.stdout.destroy());
            child.stdin.on('error', () => {});
            child.stdin.end(moving ? undefined : input as Buffer);
            do {
                const data = await readLength(child.stdout, frameBytes);
                if (generation !== epoch || data.length !== frameBytes) break;
                frame = data;
                lastFrame = Date.now();
                if (!moving) {
                    nextAttempt = lastFrame + 180_000;
                    logger.log('Idle snapshot updated');
                }
            } while (moving);
        }
        catch {
            if (epoch === generation)
                logger.warn(moving ? 'Motion video interrupted. Retrying while motion is active.' : 'Idle snapshot unavailable. Holding the last frame.');
        }
        finally {
            child?.kill('SIGKILL');
            if (epoch === generation) {
                busy = false;
                decoder = undefined;
            }
        }
    }

    function resetSource() {
        generation++;
        decoder?.kill('SIGKILL');
        decoder = undefined;
        busy = false;
        nextAttempt = 0;
    }

    const tick = setInterval(() => {
        const now = Date.now();
        const motion = sources.motion();
        if (live !== motion) {
            live = motion;
            resetSource();
            logger.log(live ? 'Opening motion video' : 'Returning to idle snapshots');
        }
        // Recover a stalled decoder without restarting the output encoder.
        if (busy && now - lastFrame > 30_000) {
            resetSource();
            nextAttempt = now + 5000;
        }
        if (!busy && now >= nextAttempt) {
            busy = true;
            lastFrame = now;
            nextAttempt = now + (live ? 5000 : 30_000);
            void readSource(generation, live);
        }
        if (!encoder.stdin.destroyed && !encoder.stdin.writableNeedDrain)
            encoder.stdin.write(frame);
    }, 1000 / fps);

    function close() {
        if (closed) return;
        closed = true;
        clearInterval(tick);
        resetSource();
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
