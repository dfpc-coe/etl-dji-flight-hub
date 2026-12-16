import { Type } from '@sinclair/typebox';
import type { Static } from '@sinclair/typebox';
import type { DJIApi, DeviceState, StreamConverter } from './dji-api.js';
import { cameraIndexes, validate } from './dji-api.js';
import type { Tracked } from './features.js';

/**
 * Live video of aircraft
 *
 * Each aircraft has a CloudTAK video lease and a FlightHub stream converter that
 * pushes its camera to the RTMP URL of the lease. The push does not pass through the
 * ETL, so a converter that is delivering video is never modified
 */

/**
 * Progress of each aircraft by serial number, kept between invocations
 */
export const VideoState = Type.Record(Type.String(), Type.Object({
    lease: Type.Optional(Type.Integer()),
    converter: Type.Optional(Type.String()),
    /** When the current attempt started, 0 if another can be made immediately */
    since: Type.Integer(),
    /** Converters created without video having been delivered */
    attempts: Type.Integer()
}));

const Lease = Type.Object({
    id: Type.Integer(),
    path: Type.String(),
    layer: Type.Optional(Type.Union([Type.Null(), Type.Integer()])),
    channel: Type.Optional(Type.Union([Type.Null(), Type.String()])),
    source_id: Type.Optional(Type.Union([Type.Null(), Type.String()])),
    expiration: Type.Union([Type.Null(), Type.String()])
}, { additionalProperties: true });

const LeaseList = Type.Object({
    total: Type.Integer(),
    items: Type.Array(Lease)
}, { additionalProperties: true });

const ProtocolURL = Type.Optional(Type.Object({ url: Type.String() }, { additionalProperties: true }));

const LeaseResponse = Type.Object({
    lease: Lease,
    protocols: Type.Object({ rtmp: ProtocolURL, hls: ProtocolURL }, { additionalProperties: true })
}, { additionalProperties: true });

// The longest lease a Layer may request
export const LeaseDuration = 60 * 60 * 24;
export const LeaseRenewal = 60 * 60 * 2;

// Milliseconds an online aircraft is given to deliver video before its converter is replaced, doubling up to the limit
export const StuckAfter = 2 * 60 * 1000;
export const StuckLimit = 32 * 60 * 1000;

// Milliseconds before another pass if the converters or leases could not be listed, ie the plan does not include them
export const RetryAfter = 60 * 1000;

// Milliseconds since an aircraft last reported that it is considered online
export const OnlineFor = 90 * 1000;

type Protocols = { rtmp: string, hls: string };
type Observed = { tracked: Tracked, cameras: string[], seen: number };

export type VideoStreamsOptions = {
    api: DJIApi;
    /** Authenticated CloudTAK API request */
    fetch: (url: string, opts?: { method: string, body: string, headers: Record<string, string> }) => Promise<object>;
    /** Whether a stream can be played, undefined if it could not be determined */
    playable: (hls: string) => Promise<boolean | undefined>;
    connection: number;
    layer: number;
    state: Static<typeof VideoState>;
    stuckAfter?: number;
};

function host(url?: string): string | undefined {
    return url && URL.canParse(url) ? new URL(url).hostname : undefined;
}

export class VideoStreams {
    readonly opts: VideoStreamsOptions;

    /** Leases of the Layer by aircraft serial number, oldest first */
    leases: Map<string, Static<typeof Lease>[]> = new Map();
    /** Stream converters of the Organization by name */
    converters: Map<string, Static<typeof StreamConverter>> = new Map();

    private readonly observed: Map<string, Observed> = new Map();
    private readonly protocols: Map<number, Protocols> = new Map();
    private readonly playing: Map<string, string> = new Map();
    private readonly errors: Map<string, string> = new Map();
    private retry = 0;

    constructor(opts: VideoStreamsOptions) {
        this.opts = opts;
    }

    name(sn: string): string {
        return `cloudtak-${this.opts.layer}-${sn}`;
    }

    /**
     * Log a failure unless it is the same as the last one
     */
    private report(subject: string, err: unknown): void {
        const message = err instanceof Error ? err.message : String(err);
        if (this.errors.get(subject) === message) return;

        this.errors.set(subject, message);
        console.error(`not ok - ${subject}: ${message}`);
    }

    /**
     * Record that an aircraft is online
     */
    observe(tracked: Tracked, state: Static<typeof DeviceState>): void {
        if (tracked.device_class !== 'drone') return;

        const sn = tracked.device.sn;
        const cameras = cameraIndexes(state);

        this.observed.set(sn, {
            tracked,
            cameras: cameras.length > 0 ? cameras : this.observed.get(sn)?.cameras ?? [],
            seen: Date.now()
        });
    }

    /**
     * HLS URL of an aircraft, undefined unless it is delivering video
     */
    url(sn: string): string | undefined {
        return this.playing.get(sn);
    }

    /**
     * Bring the leases & converters in line with the aircraft that are online
     *
     * `listed` is every serial number in the Organization, if known, and `project` any
     * Project that the Organization Key has access to
     */
    async reconcile(listed: Set<string> | undefined, project: string | undefined): Promise<void> {
        if (Date.now() < this.retry) return;

        try {
            await this.load();
            this.errors.delete('video');
        } catch (err) {
            this.retry = Date.now() + RetryAfter;
            this.report('video', err);
            return;
        }

        if (listed && project) await this.prune(listed, project);
        await this.renew();

        for (const [sn, { tracked, cameras, seen }] of this.observed) {
            if (Date.now() - seen > OnlineFor) {
                this.observed.delete(sn);
                this.playing.delete(sn);
                delete this.opts.state[sn];
                continue;
            }

            if (!tracked.project.uuid) continue;

            let url: string | undefined;
            try {
                url = await this.provision(tracked, cameras);
                this.errors.delete(`video of ${sn}`);
            } catch (err) {
                this.report(`video of ${sn}`, err);
            }

            if (url && !this.playing.has(sn)) console.log(`ok - video of ${sn} is live`);
            if (!url && this.playing.has(sn)) console.log(`ok - video of ${sn} has stopped`);

            if (url) this.playing.set(sn, url);
            else this.playing.delete(sn);
        }
    }

    private async load(): Promise<void> {
        const converters: Map<string, Static<typeof StreamConverter>> = new Map();
        for (const converter of await this.opts.api.streamConverters()) {
            if (converter.converter_name) converters.set(converter.converter_name, converter);
        }

        const leases: Map<string, Static<typeof Lease>[]> = new Map();

        const limit = 100;
        for (let page = 0, total = 1; page * limit < total; page++) {
            const body = await this.opts.fetch(`/api/connection/${this.opts.connection}/video/lease?limit=${limit}&page=${page}`);
            const list = validate(LeaseList, body, 'CloudTAK');
            total = list.total;

            for (const lease of list.items) {
                if (lease.layer !== this.opts.layer || !lease.source_id) continue;
                leases.set(lease.source_id, [...leases.get(lease.source_id) ?? [], lease]);
            }
        }

        for (const items of leases.values()) items.sort((a, b) => a.id - b.id);

        this.leases = leases;
        this.converters = converters;
    }

    /**
     * The lease its converter already pushes to, then the one last used, then the oldest
     */
    private select(sn: string): Static<typeof Lease> | undefined {
        const leases = this.leases.get(sn) ?? [];
        const target = this.converters.get(this.name(sn))?.bypass_option?.url;

        return leases.find((lease) => target?.includes(lease.path))
            ?? leases.find((lease) => lease.id === this.opts.state[sn]?.lease)
            ?? leases.at(0);
    }

    /**
     * Delete the converters of aircraft that are no longer in the Organization. Only
     * those which push to a lease of this Layer are considered, as the same Layer ID
     * can exist in another CloudTAK deployment
     */
    private async prune(listed: Set<string>, project: string): Promise<void> {
        for (const sn of this.leases.keys()) {
            const converter = this.converters.get(this.name(sn));
            const lease = this.select(sn);
            if (listed.has(sn) || !converter || !lease || !converter.bypass_option?.url?.includes(lease.path)) continue;

            try {
                await this.opts.api.deleteStreamConverter(project, converter.converter_id);
                this.converters.delete(this.name(sn));
                console.log(`ok - deleted stream converter of ${sn}`);
            } catch (err) {
                console.error(`not ok - deleting stream converter of ${sn}:`, err instanceof Error ? err.message : err);
            }
        }
    }

    /**
     * Keep the lease of every aircraft with a converter alive, including those that are
     * offline, as FlightHub can start pushing at any time
     */
    private async renew(): Promise<void> {
        for (const sn of this.leases.keys()) {
            const lease = this.select(sn);
            if (!lease || !this.expiring(lease) || !this.converters.has(this.name(sn))) continue;

            try {
                await this.extend(lease);
            } catch (err) {
                console.error(`not ok - renewing video lease of ${sn}:`, err instanceof Error ? err.message : err);
            }
        }
    }

    private expiring(lease: Static<typeof Lease>): boolean {
        if (lease.expiration === null) return false;

        const remaining = new Date(lease.expiration).getTime() - Date.now();
        return Number.isNaN(remaining) || remaining < LeaseRenewal * 1000;
    }

    private async extend(lease: Static<typeof Lease>): Promise<void> {
        // The API clears the channel of a lease when it is omitted
        const res = await this.send('PATCH', `/${lease.id}`, {
            duration: LeaseDuration,
            channel: lease.channel ?? undefined
        });

        lease.expiration = res.lease.expiration;
    }

    private async send(method: string, path: string, body: Record<string, unknown>): Promise<Static<typeof LeaseResponse>> {
        return validate(LeaseResponse, await this.opts.fetch(`/api/connection/${this.opts.connection}/video/lease${path}`, {
            method,
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(body)
        }), 'CloudTAK');
    }

    /**
     * Lease of an aircraft & its URLs, created if it does not have one
     */
    private async lease({ device }: Tracked): Promise<{ lease: Static<typeof Lease>, urls: Protocols }> {
        const existing = this.select(device.sn);

        if (existing) {
            if (this.expiring(existing)) await this.extend(existing);

            const urls = this.protocols.get(existing.id);
            if (urls) return { lease: existing, urls };
        }

        const model = device.device_model?.name;
        const res = existing
            ? validate(LeaseResponse, await this.opts.fetch(`/api/connection/${this.opts.connection}/video/lease/${existing.id}`), 'CloudTAK')
            : await this.send('POST', '', {
                name: device.callsign || `${model || 'DJI'} ${device.sn}`,
                duration: LeaseDuration,
                source_id: device.sn,
                source_type: 'uas-rotor',
                source_model: `DJI ${model || ''}`.trim()
            });

        const rtmp = res.protocols.rtmp?.url;
        const hls = res.protocols.hls?.url;
        if (!rtmp || !hls) throw new Error('Media Server must support RTMP & HLS');
        // CloudTAK only returns placeholders for the credentials of a secure lease
        if (rtmp.includes('{{')) throw new Error('Video lease must not be secure');

        const urls = { rtmp, hls };
        this.protocols.set(res.lease.id, urls);
        return { lease: res.lease, urls };
    }

    /**
     * Take the next step towards an aircraft delivering video, returning its HLS URL if
     * it already is
     */
    private async provision(tracked: Tracked, cameras: string[]): Promise<string | undefined> {
        const { device, project } = tracked;
        const { api, state } = this.opts;
        const sn = device.sn;
        const name = this.name(sn);
        const converter = this.converters.get(name);

        const progress = state[sn] ??= { since: 0, attempts: 0 };
        const wait = Math.min((this.opts.stuckAfter ?? StuckAfter) * 2 ** Math.max(progress.attempts - 1, 0), StuckLimit);
        const due = Date.now() - progress.since >= wait;

        if (!converter) {
            const camera = cameras.at(0);
            if (!camera || !due) return undefined;

            // Recorded before the request so that a refusal is not repeated on every pass
            progress.since = Date.now();
            progress.attempts++;

            const { lease, urls } = await this.lease(tracked);
            progress.lease = lease.id;

            const id = await api.createStreamConverter(project.uuid, { name, sn, camera, url: urls.rtmp });
            console.log(`ok - created stream converter ${name} for camera ${camera}`);

            await api.enableStreamConverter(project.uuid, id);
            progress.converter = id;
            return undefined;
        }

        const target = converter.bypass_option?.url;
        const { lease, urls } = await this.lease(tracked);
        progress.lease = lease.id;

        if (host(target) !== host(urls.rtmp)) {
            throw new Error(`Stream converter ${name} pushes to another Media Server`);
        }

        if (target === urls.rtmp) {
            const playable = await this.opts.playable(urls.hls);

            if (playable ?? converter.state === 'running') {
                state[sn] = { lease: lease.id, converter: converter.converter_id, since: Date.now(), attempts: 0 };
                return urls.hls;
            }
        }

        const outdated = target !== urls.rtmp
            || (converter.camera !== undefined && cameras.length > 0 && !cameras.includes(converter.camera));

        if (!outdated) {
            // FlightHub can store a converter that it failed to start, which enabling may recover
            if (progress.converter !== converter.converter_id || converter.auto_push_stream === false) {
                progress.converter = converter.converter_id;
                progress.since = Date.now();
                await api.enableStreamConverter(project.uuid, converter.converter_id);
                return undefined;
            }

            if (!due) return undefined;
        }

        console.log(`ok - deleting stream converter ${name}: ${outdated ? 'outdated' : `no video while ${converter.state ?? 'unknown'}`}`);
        await api.deleteStreamConverter(project.uuid, converter.converter_id);

        // Replaced by the next pass, as FlightHub fails to create a converter immediately after deleting it
        progress.since = 0;
        progress.converter = undefined;
        return undefined;
    }
}
