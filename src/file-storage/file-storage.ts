import { ReadStream } from 'node:fs';
import type { ReadableStream } from 'node:stream/web';
import { inject, injectable } from 'tsyringe';
import { StorageBackend } from './storage-backend/storage-backend';
import { StorageBackendToken } from '../ioc-tokens';
import { computeChecksum } from './helpers';

interface FileMeta {
    chunkCount: number;
    checksum: string;
}

function chunkKey(fileName: string, index: number): string {
    return `${fileName}/chunk/${index}`;
}

function metaKey(fileName: string): string {
    return `${fileName}/meta`;
}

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
        _parallel?: number
    ): Promise<void>;

    /**
     * Download file should return the full file that was uploaded by the given `fileName` as a Buffer.
     *
     * Note: parallel is a "bonus" feature that should control the number of parallel requests made to the
     * storage backend
     */
    downloadFile(fileName: string, _parallel?: number): Promise<Buffer>;

    /**
     * List uploaded files is primarily used in unit tests and would be a method for debugging. Therefore, it
     * does not need to be highly performant (for example might use `SCAN` or `KEYS` with a redis implementation).
     */
    listUploadedFiles(): Promise<string[]>;
}

@injectable()
export class AppFileStorage implements FileStorage {
    constructor(@inject(StorageBackendToken) private backend: StorageBackend) {}

    public async uploadFile(
        _fileStream: ReadableStream<Uint8Array> | ReadStream,
        _fileName: string,
        _chunkSize: number,
        _parallel: number = 1
    ): Promise<void> {
        const fileBuffer = await this.readStreamToBuffer(_fileStream);
        const checksum = computeChecksum(fileBuffer);
        const chunks = this.splitIntoChunks(fileBuffer, _chunkSize);

        // Write all chunks respecting the concurrency limit.
        await this.runWithConcurrency(
            chunks.map((chunk, index) => () => this.backend.set(chunkKey(_fileName, index), chunk)),
            _parallel
        );

        const meta: FileMeta = { chunkCount: chunks.length, checksum };
        await this.backend.set(metaKey(_fileName), JSON.stringify(meta));
    }

    public async downloadFile(fileName: string, _parallel: number = 1): Promise<Buffer> {
        const metaRaw = await this.backend.get(metaKey(fileName));
        if (metaRaw === null) {
            throw new Error(`File ${fileName} not found`);
        }

        const meta: FileMeta = JSON.parse(metaRaw) as FileMeta;

        const chunkBuffers = new Array<Buffer>(meta.chunkCount);

        await this.runWithConcurrency(
            Array.from({ length: meta.chunkCount }, (_, index) => async () => {
                const chunk = await this.backend.getBuffer(chunkKey(fileName, index));
                if (chunk === null) {
                    throw new Error(`File ${fileName} is corrupted: chunk ${index} is missing`);
                }
                chunkBuffers[index] = chunk;
            }),
            _parallel
        );

        const fileBuffer = Buffer.concat(chunkBuffers);

        const actualChecksum = computeChecksum(fileBuffer);
        if (actualChecksum !== meta.checksum) {
            throw new Error(
                `File ${fileName} failed integrity check: expected ${meta.checksum}, got ${actualChecksum}`
            );
        }

        return fileBuffer;
    }

    public async listUploadedFiles(): Promise<string[]> {
        const allKeys = await this.backend.keys('*/meta');
        return allKeys.map((key) => key.slice(0, -'/meta'.length));
    }

    /**
     * Run an array of async tasks with a sliding-window concurrency limit.
     *
     * Spins up `concurrency` workers that each pull from a shared queue index
     * until it is drained at most `concurrency` backend calls in flight at
     * any one time.
     */
    private async runWithConcurrency(tasks: Array<() => Promise<void>>, concurrency: number): Promise<void> {
        const limit = Math.max(1, concurrency);
        let nextIndex = 0;

        async function runWorker(): Promise<void> {
            while (nextIndex < tasks.length) {
                const taskIndex = nextIndex++;
                await tasks[taskIndex]();
            }
        }

        await Promise.all(Array.from({ length: Math.min(limit, tasks.length) }, runWorker));
    }

    /**
     * Consume a web-standard or Node.js ReadStream and return all bytes as a
     * single Buffer. Both implement AsyncIterable so one loop handles both.
     */
    private async readStreamToBuffer(stream: ReadableStream<Uint8Array> | ReadStream): Promise<Buffer> {
        const chunks: Uint8Array[] = [];
        for await (const chunk of stream as AsyncIterable<Uint8Array>) {
            chunks.push(chunk);
        }
        return Buffer.concat(chunks);
    }

    /**
     * Partition buffer into sequential slices of at most chunkSize bytes.
     * An empty buffer yields one empty chunk so metadata is always written,
     * enabling round-trip of zero-byte files.
     */
    private splitIntoChunks(buffer: Buffer, chunkSize: number): Buffer[] {
        if (buffer.length === 0) {
            return [Buffer.alloc(0)];
        }

        const chunks: Buffer[] = [];
        for (let offset = 0; offset < buffer.length; offset += chunkSize) {
            chunks.push(buffer.subarray(offset, offset + chunkSize));
        }
        return chunks;
    }
}
