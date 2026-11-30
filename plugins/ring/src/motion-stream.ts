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
export function serveMotionStream(client: Socket, ffmpeg: string, sources: Sources, logger: Console, postMotionMs = 90_000) {
    const encoder = spawn(ffmpeg, [
        '-hide_banner', '-loglevel', 'error', '-f', 'rawvideo', '-pix_fmt', 'yuv420p',
        '-video_size', width + 'x' + height, '-framerate', String(fps), '-i', 'pipe:0',
        '-an', '-c:v', 'libx264', '-threads', '2', '-preset', 'veryfast', '-tune', 'zerolatency',
        '-g', String(fps * 2), '-keyint_min', String(fps * 2), '-sc_threshold', '0',
        '-bf', '0', '-f', 'mpegts', '-muxdelay', '0', 'pipe:1',
    ], { stdio: ['pipe', 'pipe', 'ignore'] });
    let frame: Buffer = Buffer.alloc(frameBytes, 128);
    frame.fill(16, 0, width * height);
    let idleFrame: Buffer;
    let idleFrameAt = 0;
    let liveFrames = 0;
    let decodeErrors = 0;
    let lastDamageRestart = 0;
    let closed = false;
    let live = false;
    let liveUntil = 0;
    let generation = 0;
    let nextAttempt = 0;
    let busy = false;
    let lastFrame = 0;
    let decoder: ChildProcess;

    async function readSource(epoch: number, moving: boolean) {
        let child: ChildProcess;
        let decodedThisAttempt = 0;
        let stage = moving ? 'live acquisition' : 'snapshot acquisition';
        const started = Date.now();
        try {
            const input = moving ? await sources.live() : await sources.snapshot();
            if (epoch !== generation) return;
            stage = moving ? 'live decode' : 'snapshot decode';
            const args = moving ? (input as FFmpegInput).inputArguments : ['-f', 'image2pipe', '-i', 'pipe:0'];
            child = decoder = spawn(ffmpeg, [
                '-nostdin', '-hide_banner', '-loglevel', 'error', '-fflags', '+discardcorrupt',
                '-err_detect', 'explode', '-threads', '2', ...args, '-map', '0:v:0', '-an',
                '-vf', moving ? 'fps=' + fps + ',' + scale : scale, '-threads', '1', '-pix_fmt', 'yuv420p',
                ...(moving ? [] : ['-frames:v', '1']), '-f', 'rawvideo', 'pipe:1',
            ], { stdio: ['pipe', 'pipe', 'pipe'] });
            child.stderr.on('data', (chunk: Buffer) => {
                if (epoch !== generation || !moving) return;
                // FFmpeg can print private stream URLs. Log only classified diagnostics.
                const errors = chunk.toString().match(/corrupt|concealing|missing picture|error while decoding|non-existing PPS|reference picture missing/gi);
                if (errors?.length) {
                    if (!decodeErrors) logger.warn('Motion decoder reported damaged input');
                    decodeErrors += errors.length;
                    // Missing parameter sets while joining is common. Once a decoder
                    // has produced frames, discard its damaged reference chain.
                    if (decodedThisAttempt && Date.now() - lastDamageRestart >= 15_000) {
                        lastDamageRestart = Date.now();
                        logger.warn('Restarting damaged motion decoder');
                        if (idleFrame) frame = idleFrame;
                        resetSource();
                        nextAttempt = Date.now() + 1500;
                    }
                }
            });
            child.on('error', () => child.stdout.destroy());
            child.stdin.on('error', () => {});
            child.stdin.end(moving ? undefined : input as Buffer);
            do {
                const data = await readLength(child.stdout, frameBytes);
                if (generation !== epoch || data.length !== frameBytes) break;
                frame = data;
                lastFrame = Date.now();
                if (moving) {
                    liveFrames++;
                    if (++decodedThisAttempt === 1) logger.log('First decoded motion frame after', lastFrame - started, 'ms');
                }
                else {
                    idleFrame = data;
                    idleFrameAt = lastFrame;
                    nextAttempt = lastFrame + 180_000;
                    logger.log('Idle snapshot updated');
                }
            } while (moving);
        }
        catch (error) {
            if (epoch === generation) {
                const status = error?.response?.statusCode ?? error?.response?.status;
                logger.warn(stage, 'failed', typeof status === 'number' ? status : '',
                    'cached snapshot age (seconds)', idleFrameAt ? Math.round((Date.now() - idleFrameAt) / 1000) : 'unknown');
            }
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
        if (sources.motion()) liveUntil = now + postMotionMs;
        const motion = now < liveUntil;
        if (live !== motion) {
            live = motion;
            resetSource();
            if (live) {
                liveFrames = decodeErrors = lastDamageRestart = 0;
                logger.log('Opening motion video');
            }
            else {
                logger.log('Returning to idle snapshots; decoded motion frames', liveFrames, 'decoder warnings', decodeErrors);
                if (idleFrame) {
                    frame = idleFrame;
                    // Rebroadcast releases its WebRTC reader after ten seconds. A Ring
                    // snapshot requested before then can be blocked by the closing call.
                    nextAttempt = now + 12_000;
                }
            }
        }
        // Recover a stalled decoder without restarting the output encoder.
        if (busy && now - lastFrame > 30_000) {
            if (idleFrame) frame = idleFrame;
            logger.warn(live ? 'Motion source stalled' : 'Snapshot request stalled', 'after 30 seconds');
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
