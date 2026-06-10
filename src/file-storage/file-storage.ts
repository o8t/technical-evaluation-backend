import { ReadStream } from 'node:fs';
import crypto from 'node:crypto';
import type { ReadableStream } from 'node:stream/web';
import { inject, injectable } from 'tsyringe';

import { StorageBackend } from './storage-backend/storage-backend';
import { StorageBackendToken } from '../ioc-tokens';

export interface FileStorage {
    /**
     * Upload file should handle a web standards ReadableStream and put the file into the storage backend.
     * 
     * Chunk size is a parameter that should be used to determine the size of "chunks" of the file to store in
     * the storagebackend.
     *
     * Note: parallel is a "bonus" feature that should control the number of parallel requests made to the
     * storage backend
     */
    uploadFile(
        fileStream: ReadableStream<Uint8Array> | ReadStream,
        fileName: string,
        chunkSize: number,
        parallel?: number
    ): Promise<void>;

    /**
     * Download file should return the full file that was uploaded by the given `fileName` as a Buffer.
     *
     * Note: parallel is a "bonus" feature that should control the number of parallel requests made to the
     * storage backend
     */
    downloadFile(fileName: string, parallel?: number): Promise<Buffer>;

    /**
     * List uploaded files is primarily used in unit tests and would be a method for debugging. Therefore, it
     * does not need to be highly performant (for example might use `SCAN` or `KEYS` with a redis implementation).
     */
    listUploadedFiles(): Promise<string[]>;
}

@injectable()
export class AppFileStorage implements FileStorage {
    constructor(@inject(StorageBackendToken) private backend: StorageBackend) {}
    //Helper methods to generate keys for the storage backend, resolve parallelism, and convert streams to async generators

    /** Returns the backend storage key for a specific chunk of a file.
     * @param fileName - The file identifier.
     * @param chunkIndex - Zero-based index of the chunk.
     */
    private chunkKey(fileName: string, chunkIndex: number): string {
        return `file:${fileName}:chunk:${chunkIndex}`;
    }

    /** Returns the backend storage key that holds the total number of chunks for a file.
     * @param fileName - The file identifier.
     */
    private chunkCountKey(fileName: string): string {
        return `file:${fileName}:chunkCount`;
    }

    /** Returns the backend storage key that holds the SHA-1 checksum for a file.
     * @param fileName - The file identifier.
     */
    private checksumKey(fileName: string): string {
        return `file:${fileName}:checksum`;
    }

    /** Returns a glob pattern that matches all chunkCount keys, used to enumerate stored files. */
    private chunkCountPattern(): string {
        return 'file:*:chunkCount';
    }

    /** Applies the default of 1 and validates that the parallel value is a positive integer.
     * @param parallel - Requested concurrency level, or undefined to use the default.
     */
    private resolveParallel(parallel?: number): number {
        const resolved = parallel ?? 1;
        if (!Number.isInteger(resolved) || resolved <= 0) {
            throw new Error('parallel must be a positive integer');
        }
        return resolved;
    }

    /** Awaits all promises in the batch concurrently and returns a new empty batch.
     * @param batch - In-flight backend promises to wait for.
     */
    private async flushBatch(batch: Array<Promise<void>>): Promise<Array<Promise<void>>> {
        await Promise.all(batch);
        return [];
    }

    /** Extracts the file name from a chunkCount storage key, or returns null if the key is unrecognised.
     * @param key - A raw storage key, e.g. `file:foo.txt:chunkCount`.
     */
    private parseFileNameFromChunkCountKey(key: string): string | null {
        const prefix = 'file:';
        const suffix = ':chunkCount';

        if (!key.startsWith(prefix) || !key.endsWith(suffix)) {
            return null;
        }

        return key.slice(prefix.length, key.length - suffix.length);
    }

    /** Normalises a web ReadableStream or Node.js ReadStream into a unified async iterable of Uint8Array chunks.
     * @param fileStream - The stream to iterate over.
     */
    private async *toAsyncChunks(
        fileStream: ReadableStream<Uint8Array> | ReadStream): AsyncGenerator<Uint8Array> {
        if (fileStream instanceof ReadStream) {
            for await (const chunk of fileStream) {
                if (Buffer.isBuffer(chunk)) {
                    yield chunk;
                    continue;
                }

                yield Buffer.from(chunk);
            }
            return;
        }

        const reader = fileStream.getReader();

        try {
            while (true) {
                const { done, value } = await reader.read();

                if (done) {
                    return;
                }

                if (!value || value.byteLength === 0) {
                    continue;
                }

                yield value;
            }
        } finally {
            reader.releaseLock();
        }
    }

    /**
     * Reads a file stream, splits it into fixed-size chunks, and stores each chunk in the backend.
     * A SHA-1 checksum of the full file is computed and stored alongside the chunk count for later verification.
     *
     * @param fileStream - The file content as a web ReadableStream or Node.js ReadStream.
     * @param fileName - Unique identifier used to key all chunks and metadata in the backend.
     * @param chunkSize - Size in bytes of each stored chunk. Must be a positive integer.
     * @param parallel - Number of chunk writes to dispatch concurrently. Defaults to 1 (sequential).
     */
    public async uploadFile(
        fileStream: ReadableStream<Uint8Array> | ReadStream,
        fileName: string,
        chunkSize: number,
        parallel?: number
    ): Promise<void> {
        if (!Number.isInteger(chunkSize) || chunkSize <= 0) {
            throw new Error('chunkSize must be a positive integer');
        }

        const resolvedParallel = this.resolveParallel(parallel);

        const sha1 = crypto.createHash('sha1');
        let chunkIndex = 0;
        let accumulator = Buffer.alloc(0);
        let pendingBatch: Array<Promise<void>> = [];

        for await (const chunk of this.toAsyncChunks(fileStream)) {
            const bufferChunk = Buffer.from(chunk);
            sha1.update(bufferChunk);

            accumulator =
                accumulator.length === 0
                    ? bufferChunk
                    : Buffer.concat([accumulator, bufferChunk], accumulator.length + bufferChunk.length);

            while (accumulator.length >= chunkSize) {
                const fullChunk = Buffer.from(accumulator.subarray(0, chunkSize));
                pendingBatch.push(this.backend.set(this.chunkKey(fileName, chunkIndex), fullChunk));
                chunkIndex += 1;
                accumulator = Buffer.from(accumulator.subarray(chunkSize));

                if (pendingBatch.length >= resolvedParallel) {
                    pendingBatch = await this.flushBatch(pendingBatch);
                }
            }
        }

        if (accumulator.length > 0) {
            pendingBatch.push(this.backend.set(this.chunkKey(fileName, chunkIndex), accumulator));
            chunkIndex += 1;
        }

        if (pendingBatch.length > 0) {
            await this.flushBatch(pendingBatch);
        }

        await this.backend.set(this.chunkCountKey(fileName), `${chunkIndex}`);
        await this.backend.set(this.checksumKey(fileName), sha1.digest('hex'));
    }
    /**
     * Fetches all chunks for a file from the backend, reassembles them in order, and verifies
     * the SHA-1 checksum before returning the full file as a Buffer.
     *
     * @param fileName - Identifier of the file to retrieve.
     * @param parallel - Number of chunk reads to dispatch concurrently. Defaults to 1.
     */
    public async downloadFile(fileName: string, parallel?: number): Promise<Buffer> {
        const chunkCountRaw = await this.backend.get(this.chunkCountKey(fileName));
        if (chunkCountRaw === null) {
            throw new Error(`File ${fileName} not found`);
        }

        const checksum = await this.backend.get(this.checksumKey(fileName));
        if (checksum === null) {
            throw new Error(`File ${fileName} not found`);
        }

        const chunkCount = Number.parseInt(chunkCountRaw, 10);
        if (!Number.isInteger(chunkCount) || chunkCount < 0) {
            throw new Error(`File ${fileName} metadata is invalid`);
        }

        const resolvedParallel = this.resolveParallel(parallel);

        const chunks: Buffer[] = new Array(chunkCount);

        for (let i = 0; i < chunkCount; i += resolvedParallel) {
            const batchSize = Math.min(resolvedParallel, chunkCount - i);
            const batchResults = await Promise.all(
                Array.from({ length: batchSize }, (_, k) => this.backend.getBuffer(this.chunkKey(fileName, i + k)))
            );

            for (let b = 0; b < batchResults.length; b += 1) {
                if (batchResults[b] === null) {
                    throw new Error(`File ${fileName} not found`);
                }
                chunks[i + b] = batchResults[b]!;
            }
        }

        const sha1 = crypto.createHash('sha1');
        for (const chunk of chunks) {
            sha1.update(chunk);
        }

        const computedChecksum = sha1.digest('hex');
        if (computedChecksum !== checksum) {
            throw new Error(`Checksum mismatch for file ${fileName}`);
        }

        return Buffer.concat(chunks);
    }

    /**
     * Scans the backend for all chunkCount keys and extracts the file names from them.
     */
    public async listUploadedFiles(): Promise<string[]> {
        const chunkCountKeys = await this.backend.keys(this.chunkCountPattern());
        const fileNames = new Set<string>();

        for (const key of chunkCountKeys) {
            const fileName = this.parseFileNameFromChunkCountKey(key);
            if (!fileName) {
                continue;
            }

            fileNames.add(fileName);
        }

        return [...fileNames];
    }
}
