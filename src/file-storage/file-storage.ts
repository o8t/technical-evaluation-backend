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

    private chunkKey(fileName: string, chunkIndex: number): string {
        return `file:${fileName}:chunk:${chunkIndex}`;
    }

    private chunkCountKey(fileName: string): string {
        return `file:${fileName}:chunkCount`;
    }

    private checksumKey(fileName: string): string {
        return `file:${fileName}:checksum`;
    }

    private chunkCountPattern(): string {
        return 'file:*:chunkCount';
    }

    private parseFileNameFromChunkCountKey(key: string): string | null {
        const prefix = 'file:';
        const suffix = ':chunkCount';

        if (!key.startsWith(prefix) || !key.endsWith(suffix)) {
            return null;
        }

        return key.slice(prefix.length, key.length - suffix.length);
    }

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

    public async uploadFile(
        fileStream: ReadableStream<Uint8Array> | ReadStream,
        fileName: string,
        chunkSize: number,
        _parallel?: number
    ): Promise<void> {
        if (!Number.isInteger(chunkSize) || chunkSize <= 0) {
            throw new Error('chunkSize must be a positive integer');
        }

        const sha1 = crypto.createHash('sha1');
        let chunkIndex = 0;
        let accumulator = Buffer.alloc(0);

        for await (const chunk of this.toAsyncChunks(fileStream)) {
            const bufferChunk = Buffer.from(chunk);
            sha1.update(bufferChunk);

            accumulator =
                accumulator.length === 0
                    ? bufferChunk
                    : Buffer.concat([accumulator, bufferChunk], accumulator.length + bufferChunk.length);

            while (accumulator.length >= chunkSize) {
                const fullChunk = Buffer.from(accumulator.subarray(0, chunkSize));
                await this.backend.set(this.chunkKey(fileName, chunkIndex), fullChunk);

                chunkIndex += 1;
                accumulator = Buffer.from(accumulator.subarray(chunkSize));
            }
        }

        if (accumulator.length > 0) {
            await this.backend.set(this.chunkKey(fileName, chunkIndex), accumulator);
            chunkIndex += 1;
        }

        await this.backend.set(this.chunkCountKey(fileName), `${chunkIndex}`);
        await this.backend.set(this.checksumKey(fileName), sha1.digest('hex'));
    }

    public async downloadFile(fileName: string, _parallel?: number): Promise<Buffer> {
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

        const sha1 = crypto.createHash('sha1');
        const chunks: Buffer[] = [];

        for (let chunkIndex = 0; chunkIndex < chunkCount; chunkIndex += 1) {
            const chunk = await this.backend.getBuffer(this.chunkKey(fileName, chunkIndex));
            if (chunk === null) {
                throw new Error(`File ${fileName} not found`);
            }

            chunks.push(chunk);
            sha1.update(chunk);
        }

        const computedChecksum = sha1.digest('hex');
        if (computedChecksum !== checksum) {
            throw new Error(`Checksum mismatch for file ${fileName}`);
        }

        return Buffer.concat(chunks);
    }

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
