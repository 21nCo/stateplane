import { createHash } from 'node:crypto';
import { BlobWriteError } from '../../packages/application/dist/index.js';
const sha256Pattern = /^[0-9a-f]{64}$/;
function fixedLength(stream, bytes) {
    const Fixed = globalThis.FixedLengthStream;
    if (!Fixed)
        return stream;
    const fixed = new Fixed(bytes);
    // A source error aborts the writable side, which errors R2's read of it.
    void stream.pipeTo(fixed.writable).catch(() => { });
    return fixed.readable;
}
const hex = (value) => value ? Buffer.from(value).toString('hex') : null;
const head = (object) => ({ bytes: object.size, sha256: hex(object.checksums?.sha256) });
/** The original store as it was before it moved to the storage adapter, kept to prove both read one bucket. */
export class R2BlobStore {
    bucket;
    knownLength;
    constructor(bucket, knownLength = fixedLength) {
        this.bucket = bucket;
        this.knownLength = knownLength;
    }
    async put(key, body, options) {
        const { bytes, sha256, contentType, signal } = options;
        if (!Number.isSafeInteger(bytes) || bytes < 0 || (sha256 !== undefined && !sha256Pattern.test(sha256)))
            throw new RangeError('Invalid blob write');
        if (signal?.aborted) {
            if (!(body instanceof Uint8Array))
                await body.cancel().catch(() => { });
            throw new BlobWriteError('deadline');
        }
        const source = body instanceof Uint8Array ? new Blob([new Uint8Array(body)]).stream() : body;
        const reader = source.getReader();
        const hash = createHash('sha256');
        let seen = 0;
        let digest;
        let failure;
        const fail = (reason, cause) => {
            failure ??= cause instanceof BlobWriteError ? cause : new BlobWriteError(reason, { cause });
            throw failure;
        };
        // Every check runs before the chunk or the end reaches R2, so a refused
        // body errors R2's read and its atomic put stores nothing.
        const checked = new ReadableStream({
            async pull(controller) {
                if (signal?.aborted)
                    fail('deadline');
                let next;
                try {
                    next = await reader.read();
                }
                catch (error) {
                    return fail('interrupted', error);
                }
                if (signal?.aborted)
                    fail('deadline');
                if (next.done) {
                    if (seen !== bytes)
                        fail('length');
                    digest = hash.digest('hex');
                    if (sha256 !== undefined && digest !== sha256)
                        fail('digest');
                    controller.close();
                    return;
                }
                if (!(next.value instanceof Uint8Array))
                    fail('interrupted');
                seen += next.value.byteLength;
                if (seen > bytes)
                    fail('length');
                hash.update(next.value);
                controller.enqueue(next.value);
            },
            cancel(reason) { return reader.cancel(reason); }
        });
        // Once the body has ended, cancelling it cannot stop the store's answer, so
        // the abort also ends the wait for it; the store may still land the write.
        let abandon = () => { };
        const abandoned = new Promise((_, reject) => { abandon = reject; });
        abandoned.catch(() => { });
        const abort = () => {
            void reader.cancel(new BlobWriteError('deadline')).catch(() => { });
            abandon(new BlobWriteError('deadline'));
        };
        signal?.addEventListener('abort', abort, { once: true });
        let written = false;
        try {
            const pending = this.bucket.put(key, this.knownLength(checked, bytes), { ...(sha256 === undefined ? {} : { sha256 }), ...(contentType === undefined ? {} : { httpMetadata: { contentType } }) });
            pending.catch(() => { });
            const stored = await Promise.race([pending, abandoned]);
            if (failure)
                throw failure;
            // The body ended in time, but the store confirmed only after the deadline.
            if (signal?.aborted)
                fail('deadline');
            if (!stored || digest === undefined || stored.size !== bytes)
                throw new Error('Blob store did not confirm the write');
            written = true;
            return { sha256: digest, bytes };
        }
        catch (error) {
            if (failure)
                throw failure;
            if (signal?.aborted)
                throw new BlobWriteError('deadline', { cause: error });
            throw error;
        }
        finally {
            signal?.removeEventListener('abort', abort);
            // A failed write cancels what remains of its input, so the caller's source
            // stops too; the caller's cancel is not awaited, so it cannot hold the failure.
            if (!written)
                void reader.cancel(failure ?? new Error('Blob write failed')).catch(() => { });
            reader.releaseLock?.();
        }
    }
    async head(key) {
        const object = await this.bucket.head(key);
        return object ? head(object) : null;
    }
    async get(key) {
        const object = await this.bucket.get(key);
        return object ? { ...head(object), body: object.body } : null;
    }
    async delete(key) { await this.bucket.delete(key); }
    async list(startAfter, limit) {
        const page = await this.bucket.list({ ...(startAfter ? { startAfter } : {}), limit });
        return { keys: page.objects.map(object => object.key), done: !page.truncated };
    }
}
