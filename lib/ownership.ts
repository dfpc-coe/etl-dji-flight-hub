import crypto from 'node:crypto';
import { Type } from '@sinclair/typebox';
import type { Static } from '@sinclair/typebox';
import { Value } from '@sinclair/typebox/value';
import { VideoState } from './video.js';
import { sleep } from './timers.js';

/**
 * Ownership of a Layer by a single invocation
 *
 * The schedule is far shorter than an invocation, so each one checks a record in the
 * ephemeral store of the Layer & exits if another is already streaming. The store has
 * no conditional write, a claim is therefore read back before it is relied upon
 */
export const Lock = Type.Object({
    /** Empty once released */
    owner: Type.String(),
    heartbeat: Type.Integer(),
    /** The owner is about to finish and may be replaced */
    handoff: Type.Boolean(),
    /** The owner is receiving telemetry */
    connected: Type.Boolean(),
    video: VideoState
});

export type OwnershipOptions = {
    read: () => Promise<unknown>;
    write: (lock: Static<typeof Lock>) => Promise<void>;
    /** Milliseconds before a claim is read back */
    settle: number;
    /** Milliseconds without a heartbeat after which the owner is presumed dead */
    stale: number;
};

export class Ownership {
    readonly opts: OwnershipOptions;
    readonly id = crypto.randomUUID();

    video: Static<typeof VideoState> = {};
    connected = false;
    handoff = false;

    /** Another invocation has claimed the Layer */
    lost = false;
    /** ... and is receiving telemetry */
    replaced = false;

    private confirmed = 0;

    constructor(opts: OwnershipOptions) {
        this.opts = opts;
    }

    /**
     * Whether this invocation may change state shared with its successor
     */
    get active(): boolean {
        return !this.lost && !this.handoff && Date.now() - this.confirmed < this.opts.stale;
    }

    async claim(): Promise<boolean> {
        const current = await this.read();

        if (current && current.owner !== '' && !current.handoff && Date.now() - current.heartbeat < this.opts.stale) {
            return false;
        }

        if (current) this.video = current.video;

        await this.write(this.id);
        await sleep(this.opts.settle);

        const claimed = await this.read();
        if (claimed?.owner !== this.id) return false;

        this.confirmed = Date.now();
        return true;
    }

    async beat(): Promise<void> {
        const current = await this.read();

        if (current && current.owner !== '' && current.owner !== this.id) {
            this.lost = true;
            this.replaced = current.connected;
            return;
        }

        // Once handed off the record is only read, so that a claim is never overwritten
        if (current?.handoff !== true) await this.write(this.id);

        this.confirmed = Date.now();
    }

    async release(): Promise<void> {
        if (this.lost) return;

        const current = await this.read();
        if (current?.owner === this.id) await this.write('');
    }

    private async read(): Promise<Static<typeof Lock> | undefined> {
        const value = await this.opts.read();
        return Value.Check(Lock, value) ? value : undefined;
    }

    private async write(owner: string): Promise<void> {
        await this.opts.write({
            owner,
            heartbeat: Date.now(),
            handoff: this.handoff,
            connected: this.connected,
            video: this.video
        });
    }
}
