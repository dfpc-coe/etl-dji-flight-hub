import { setTimeout as delay } from 'node:timers/promises';

/**
 * Reject if a promise has not settled in time
 */
export async function within<T>(ms: number, label: string, promise: Promise<T>): Promise<T> {
    let timer: NodeJS.Timeout | undefined;

    try {
        return await Promise.race([promise, new Promise<never>((_resolve, reject) => {
            timer = setTimeout(() => { reject(new Error(`${label} timed out`)); }, ms);
        })]);
    } finally {
        clearTimeout(timer);
    }
}

/**
 * Sleep, resolving early if the signal aborts
 */
export async function sleep(ms: number, signal?: AbortSignal): Promise<void> {
    try {
        await delay(ms, undefined, { signal });
    } catch (err) {
        if (signal?.aborted !== true) throw err;
    }
}

/**
 * Repeat a task, waiting for each run to finish before the next is scheduled.
 * Returns a function that stops it & waits for a run in progress
 */
export function every(ms: () => number, label: string, task: () => Promise<void>): () => Promise<void> {
    const controller = new AbortController();

    const loop = async () => {
        while (!controller.signal.aborted) {
            await sleep(ms(), controller.signal);
            if (controller.signal.aborted) return;

            try {
                await task();
            } catch (err) {
                console.error(`not ok - ${label}:`, err instanceof Error ? err.message : err);
            }
        }
    };

    const running = loop();

    return async () => {
        controller.abort();

        try {
            await within(10000, label, running);
        } catch (err) {
            console.error('not ok - stopping', err instanceof Error ? err.message : err);
        }
    };
}
