import { listenZeroSingleClient } from '@scrypted/common/src/listen-cluster';
import sdk, { BinarySensor, Camera, Device, DeviceProvider, FFmpegInput, MediaObject, MotionSensor, OnOff, PictureOptions, RequestMediaStreamOptions, RequestPictureOptions, ResponseMediaStreamOptions, ScryptedDeviceBase, ScryptedDeviceType, ScryptedInterface, VideoClip, VideoClipOptions, VideoClips } from '@scrypted/sdk';
import { CameraData, clientApi, RingBaseApi, RingCamera, VideoSearchResult } from './ring-client-api';
import { motionStreamOptions, serveMotionStream } from './motion-stream';

function completeJpeg(data: Buffer) {
    return data?.length >= 4 && data.readUInt16BE(0) === 0xffd8
        && data.lastIndexOf(Buffer.from([0xff, 0xd9])) >= 2;
}

const { deviceManager, mediaManager } = sdk;

class RingCameraLight extends ScryptedDeviceBase implements OnOff {
    constructor(public device: RingCameraDevice) {
        super(device.nativeId + '-light');
    }

    async turnOff(): Promise<void> {
        await this.device.camera.setLight(false);
    }

    async turnOn(): Promise<void> {
        await this.device.camera.setLight(true);
    }
}

class RingCameraSiren extends ScryptedDeviceBase implements OnOff {
    constructor(public device: RingCameraDevice) {
        super(device.nativeId + '-siren');
    }

    async turnOff(): Promise<void> {
        await this.device.camera.setSiren(false);
    }

    async turnOn(): Promise<void> {
        await this.device.camera.setSiren(true);
    }
}

export class RingCameraDevice extends ScryptedDeviceBase implements DeviceProvider, Camera, MotionSensor, BinarySensor, VideoClips {
    camera: RingCamera;
    buttonTimeout: NodeJS.Timeout;
    videoClips = new Map<string, VideoSearchResult>();

    constructor(public api: RingBaseApi, nativeId: string, camera: RingCamera) {
        super(nativeId);
        this.camera = camera;
        this.motionDetected = false;
        this.binaryState = false;
        if (this.interfaces.includes(ScryptedInterface.Battery))
            this.batteryLevel = this.camera.batteryLevel;

        camera.onDoorbellPressed?.subscribe(async e => {
            this.console.log(camera.name, 'onDoorbellPressed', e);
            this.triggerBinaryState();
        });
        let motionTimeout: NodeJS.Timeout;
        const resetTimeout = () => {
            clearTimeout(motionTimeout);
            motionTimeout = setTimeout(() => this.motionDetected = false, 30000);
        };
        camera.onMotionDetected?.subscribe(async motionDetected => {
            if (motionDetected) {
                this.console.log(camera.name, 'onMotionDetected');
                resetTimeout();
            }
            else {
                clearTimeout(motionTimeout);
            }
            this.motionDetected = motionDetected;
        });
        camera.onBatteryLevel?.subscribe(async () => {
            this.batteryLevel = camera.batteryLevel;
        });
        camera.onData.subscribe(async data => {
            this.updateState(data)
        });

        this.discoverDevices();
    }

    async discoverDevices() {
        if (this.camera.hasSiren || this.camera.hasLight) {
            let devices = [];
            if (this.camera.hasLight) {
                const device: Device = {
                    providerNativeId: this.nativeId,
                    info: {
                        model: `${this.camera.model} (${this.camera.data.kind})`,
                        manufacturer: 'Ring',
                        firmware: this.camera.data.firmware_version,
                        serialNumber: this.camera.data.device_id
                    },
                    nativeId: this.nativeId + '-light',
                    name: this.camera.name + ' Light',
                    type: ScryptedDeviceType.Light,
                    interfaces: [ScryptedInterface.OnOff],
                };
                devices.push(device);
            }
            if (this.camera.hasSiren) {
                const device: Device = {
                    providerNativeId: this.nativeId,
                    info: {
                        model: `${this.camera.model} (${this.camera.data.kind})`,
                        manufacturer: 'Ring',
                        firmware: this.camera.data.firmware_version,
                        serialNumber: this.camera.data.device_id
                    },
                    nativeId: this.nativeId + '-siren',
                    name: this.camera.name + ' Siren',
                    type: ScryptedDeviceType.Siren,
                    interfaces: [ScryptedInterface.OnOff],
                };
                devices.push(device);
            }
            deviceManager.onDevicesChanged({
                providerNativeId: this.nativeId,
                devices: devices,
            });
        }
    }

    async getDevice(nativeId: string) {
        if (nativeId.endsWith('-siren')) {
            return new RingCameraSiren(this);
        }
        return new RingCameraLight(this);
    }

    async releaseDevice(id: string, nativeId: string): Promise<void> { }

    async getVideoStream(options?: RequestMediaStreamOptions): Promise<MediaObject> {
        if (options?.id && options.id !== motionStreamOptions.id)
            throw new Error('Only the snapshot and recorded motion feed is available');
        const ffmpeg = await mediaManager.getFFmpegPath();
        const input = await listenZeroSingleClient('127.0.0.1');
        const readCompleted = (): [string, number][] => JSON.parse(this.storage.getItem('archive-playback') || '[]');
        input.clientPromise.then(client => serveMotionStream(client, ffmpeg, {
            completedBeforeJoin: new Set(readCompleted().map(([key]) => key)),
            completed: (key, time) => {
                const recent = new Map(readCompleted().filter(([, timestamp]) => timestamp > Date.now() - 86400_000));
                recent.set(key, time);
                this.storage.setItem('archive-playback', JSON.stringify([...recent]));
            },
            snapshot: () => this.getRingSnapshot(),
            nextSnapshot: async after => {
                const input = await this.camera.getNextSnapshot({ afterMs: after, maxWaitMs: 8000 });
                if (completeJpeg(input)) return { input, time: Number(input.timeMillis) };
            },
            recordings: async (from, to) => {
                const history = await this.camera.videoSearch({ dateFrom: from, dateTo: to });
                return history.video_search.filter(event => ['motion', 'ding'].includes(String(event.kind)))
                    .map(event => ({ id: event.ding_id, time: Number(new Date(event.created_at)),
                        url: event.hq_url || event.untranscoded_url || event.lq_url }));
            },
            snapshotHistory: async (from, to) => {
                const items = [];
                let start = from;
                while (start < to) {
                    const page = await this.camera.getPeriodicalFootage({ startAtMs: start, endAtMs: to });
                    for (const item of page.data || []) {
                        if (!item.deleted && item.url && item.end_ms <= to)
                            items.push({ id: String(item.start_ms), time: item.start_ms, url: item.url });
                    }
                    const next = Number(page.meta?.pagination_key);
                    if (!(next > start && next < to)) break;
                    start = next;
                }
                return items;
            },
        }, this.console)).catch(() => {});
        return mediaManager.createFFmpegMediaObject({
            url: input.url, container: 'mpegts', mediaStreamOptions: motionStreamOptions,
            inputArguments: ['-f', 'mpegts', '-i', input.url],
        });
    }

    async getVideoStreamOptions(): Promise<ResponseMediaStreamOptions[]> {
        return [motionStreamOptions];
    }

    async takePicture(options?: RequestPictureOptions): Promise<MediaObject> {
        return mediaManager.createMediaObject(await this.getRingSnapshot(), 'image/jpeg');
    }

    private async getRingSnapshot(): Promise<Buffer> {
        let buffer: Buffer;

        // watch for snapshot being blocked due to live stream
        if (!this.camera.snapshotsAreBlocked) {
            try {
                buffer = await this.api.restClient.request({
                    url: `https://app-snaps.ring.com/snapshots/next/${this.camera.id}`,
                    responseType: 'buffer',
                    searchParams: {
                        extras: 'force',
                        'max-wait-ms': 8000,
                    },
                    headers: {
                        accept: 'image/jpeg',
                    },
                    allowNoResponse: true,
                });
            } catch (e) {
                const status = e?.response?.statusCode ?? e?.response?.status;
                this.console.warn('Fresh Ring snapshot failed; trying cached image', typeof status === 'number' ? status : '');
            }
        }
        if (!completeJpeg(buffer)) {
            buffer = await this.api.restClient.request({
                url: clientApi(`snapshots/image/${this.camera.id}`),
                responseType: 'buffer',
                allowNoResponse: true,
            });
        }

        if (!completeJpeg(buffer))
            throw new Error('Ring returned no complete snapshot');
        return buffer;
    }

    async getPictureOptions(): Promise<PictureOptions[]> {
        return;
    }

    triggerBinaryState() {
        this.binaryState = true;
        clearTimeout(this.buttonTimeout);
        this.buttonTimeout = setTimeout(() => this.binaryState = false, 10000);
    }

    async updateState(data: CameraData) {
        if (this.camera.hasLight && data.led_status) {
            const light = await this.getDevice('light');
            light.on = data.led_status === 'on';
        }

        if (this.camera.hasSiren && data.siren_status) {
            const siren = await this.getDevice('-siren');
            siren.on = data.siren_status.seconds_remaining > 0 ? true : false;
        }
    }

    async getVideoClips(options?: VideoClipOptions): Promise<VideoClip[]> {
        const response = await this.camera.videoSearch({
            dateFrom: options.startTime,
            dateTo: options.endTime,
        });

        const ep = await sdk.endpointManager.getLocalEndpoint();

        return response.video_search.map((result) => {
            const videoClip = {
                id: result.ding_id,
                startTime: result.created_at,
                duration: Math.round(result.duration * 1000),
                event: result.kind.toString(),
                description: result.kind.toString(),
                thumbnailId: result.ding_id,
                resources: {
                    thumbnail: {
                        href: new URL(`thumbnail/${this.id}/${result.ding_id}`, ep).pathname,
                    },
                    video: {
                        href: result.hq_url
                    }
                }
            }
            this.videoClips.set(result.ding_id, result)
            return videoClip;
        });
    }

    async getVideoClip(videoId: string): Promise<MediaObject> {
        if (!this.videoClips.has(videoId)) {
            throw new Error('Failed to get video clip.');
        }
        return mediaManager.createMediaObjectFromUrl(this.videoClips.get(videoId).untranscoded_url);
    }

    async getVideoClipThumbnail(thumbnailId: string): Promise<MediaObject> {
        if (!this.videoClips.has(thumbnailId)) {
            throw new Error('Failed to get video clip thumbnail.');
        }
        const ffmpegInput: FFmpegInput = {
            inputArguments: [
                // it may be h264 or h265.
                // '-f', 'h264',
                '-i', this.videoClips.get(thumbnailId).thumbnail_url,
            ]
        };
        const input = await mediaManager.createFFmpegMediaObject(ffmpegInput);
        const jpeg = await mediaManager.convertMediaObjectToBuffer(input, 'image/jpeg');
        return await mediaManager.createMediaObject(jpeg, 'image/jpeg');
    }

    async removeVideoClips(...videoClipIds: string[]): Promise<void> {
        throw new Error('Removing video clips not supported.');
    }
}
