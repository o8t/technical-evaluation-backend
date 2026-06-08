import { ReadStream } from 'node:fs';
import type { ReadableStream } from 'node:stream/web';
import { inject, injectable } from 'tsyringe';

import { StorageBackend } from './storage-backend/storage-backend';
import { StorageBackendToken } from '../ioc-tokens';

import { computeChecksum } from './helpers';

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
        fileStream: ReadableStream<Uint8Array> | ReadStream,
        fileName: string,
        chunkSize: number,
        _parallel?: number
    ): Promise<void> {
        let chunkIndex = 0;
        let pending = Buffer.alloc(0);

        const uploadedChunks: Buffer[] = [];

        const storeChunk = async (chunk: Buffer): Promise<void> => {
            const chunkKey = `file:${fileName}:chunk:${chunkIndex}`;
            uploadedChunks.push(chunk);

            await this.backend.set(chunkKey, chunk);
            chunkIndex++;
        };

        for await (const streamChunk of fileStream) {
            pending = Buffer.concat([pending, Buffer.from(streamChunk)]);

            while (pending.length >= chunkSize) {
                const chunk = pending.subarray(0, chunkSize);
                pending = pending.subarray(chunkSize);

                await storeChunk(chunk);
            }
        }

        if (pending.length > 0) {
            await storeChunk(pending);
        }

        const checksum = computeChecksum(Buffer.concat(uploadedChunks));
        await this.backend.set(
            `file:${fileName}:manifest`,
            JSON.stringify({ fileName, chunkCount: chunkIndex, checksum })
        );
    }

    public async downloadFile(fileName: string, _parallel?: number): Promise<Buffer> {
        const manifestValue = await this.backend.get(`file:${fileName}:manifest`);

        if (!manifestValue) {
            throw new Error(`File ${fileName} not found`);
        }
        const manifest: { chunkCount: number; checksum: string } = JSON.parse(manifestValue);

        const chunks: Buffer[] = [];

        for (let chunkIndex = 0; chunkIndex < manifest.chunkCount; chunkIndex++) {
            const chunkKey = `file:${fileName}:chunk:${chunkIndex}`;
            const chunk = await this.backend.getBuffer(chunkKey);

            if (!chunk) {
                throw new Error(`File ${fileName} is missing chunk ${chunkIndex}`);
            }

            chunks.push(chunk);
        }

        const completeFile = Buffer.concat(chunks);
        const actualChecksum = computeChecksum(completeFile);
        if (actualChecksum !== manifest.checksum) {
            throw new Error(`Checksum mismatch for file ${fileName}`);
        }
        return completeFile;
    }

    public async listUploadedFiles(): Promise<string[]> {
        const manifestKeys = await this.backend.keys('file:*:manifest');

        return manifestKeys.map((key) => {
            return key.slice('file:'.length, -':manifest'.length);
        });
    }
}
