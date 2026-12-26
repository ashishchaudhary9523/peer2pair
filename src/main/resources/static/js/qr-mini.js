/**
 * QRCodeMini - Compact, self-contained client-side QR Code generator
 * Zero external dependencies. Works offline and complies with strict CSP (script-src 'self').
 */
(function(global) {
    'use strict';

    // Galois Field GF(256) tables for Reed-Solomon Error Correction
    const EXP_TABLE = new Uint8Array(256);
    const LOG_TABLE = new Uint8Array(256);
    for (let i = 0, x = 1; i < 256; i++) {
        EXP_TABLE[i] = x;
        LOG_TABLE[x] = i;
        x = (x << 1) ^ ((x >= 128) ? 0x11d : 0);
    }

    function gmul(a, b) {
        if (a === 0 || b === 0) return 0;
        return EXP_TABLE[(LOG_TABLE[a] + LOG_TABLE[b]) % 255];
    }

    // QR Code Version specs: [totalCodewords, ecCodewordsPerBlock, numBlocks] for EC Level M (and L)
    // Supports Versions 1 to 10
    const VERSION_SPECS = [
        null, // 0-index unused
        { version: 1, size: 21, totalCW: 26, ecCW: 10, blocks: 1, align: [] },
        { version: 2, size: 25, totalCW: 44, ecCW: 16, blocks: 1, align: [6, 18] },
        { version: 3, size: 29, totalCW: 70, ecCW: 26, blocks: 1, align: [6, 22] },
        { version: 4, size: 33, totalCW: 100, ecCW: 18, blocks: 2, align: [6, 26] },
        { version: 5, size: 37, totalCW: 134, ecCW: 24, blocks: 2, align: [6, 30] },
        { version: 6, size: 41, totalCW: 172, ecCW: 16, blocks: 4, align: [6, 34] },
        { version: 7, size: 45, totalCW: 196, ecCW: 18, blocks: 4, align: [6, 22, 38] },
        { version: 8, size: 49, totalCW: 242, ecCW: 22, blocks: 4, align: [6, 24, 42] },
        { version: 9, size: 53, totalCW: 292, ecCW: 22, blocks: 5, align: [6, 26, 46] },
        { version: 10, size: 57, totalCW: 346, ecCW: 26, blocks: 5, align: [6, 28, 50] }
    ];

    function calculateRS(data, ecCount) {
        const poly = [1];
        for (let i = 0; i < ecCount; i++) {
            const next = [0];
            const root = EXP_TABLE[i];
            for (let j = 0; j < poly.length; j++) {
                next[j] = next[j] ^ gmul(poly[j], root);
                next[j + 1] = (next[j + 1] || 0) ^ poly[j];
            }
            poly.length = next.length;
            for (let j = 0; j < next.length; j++) poly[j] = next[j];
        }

        const msg = new Uint8Array(data.length + ecCount);
        msg.set(data);
        for (let i = 0; i < data.length; i++) {
            const coef = msg[i];
            if (coef !== 0) {
                for (let j = 0; j < poly.length; j++) {
                    msg[i + j] ^= gmul(poly[j], coef);
                }
            }
        }
        return Array.from(msg.slice(data.length));
    }

    class BitBuffer {
        constructor() {
            this.buffer = [];
            this.length = 0;
        }
        put(num, length) {
            for (let i = 0; i < length; i++) {
                this.putBit(((num >>> (length - i - 1)) & 1) === 1);
            }
        }
        putBit(bit) {
            const bufIndex = Math.floor(this.length / 8);
            if (this.buffer.length <= bufIndex) {
                this.buffer.push(0);
            }
            if (bit) {
                this.buffer[bufIndex] |= (0x80 >>> (this.length % 8));
            }
            this.length++;
        }
    }

    function createQRCodeMatrix(text) {
        const utf8 = new TextEncoder().encode(text);
        const dataLength = utf8.length;

        // Choose version
        let spec = null;
        for (let v = 1; v <= 10; v++) {
            const s = VERSION_SPECS[v];
            const dataCap = s.totalCW - (s.ecCW * s.blocks);
            // Mode (4 bits) + Count (8 or 16 bits) + Data (8 * len)
            const countBits = v <= 9 ? 8 : 16;
            const requiredBits = 4 + countBits + (dataLength * 8);
            if (requiredBits <= dataCap * 8) {
                spec = s;
                break;
            }
        }
        if (!spec) {
            spec = VERSION_SPECS[10];
        }

        const dataCapacity = spec.totalCW - (spec.ecCW * spec.blocks);
        const bitBuffer = new BitBuffer();

        // 8-bit byte mode indicator: 0100
        bitBuffer.put(0x04, 4);
        const countBits = spec.version <= 9 ? 8 : 16;
        bitBuffer.put(dataLength, countBits);
        for (let i = 0; i < dataLength; i++) {
            bitBuffer.put(utf8[i], 8);
        }

        // Terminator
        const maxBits = dataCapacity * 8;
        if (bitBuffer.length + 4 <= maxBits) {
            bitBuffer.put(0, 4);
        } else if (bitBuffer.length < maxBits) {
            bitBuffer.put(0, maxBits - bitBuffer.length);
        }

        // Pad to byte boundary
        while (bitBuffer.length % 8 !== 0) {
            bitBuffer.putBit(false);
        }

        // Pad bytes
        const padBytes = [0xec, 0x11];
        let padIdx = 0;
        while (bitBuffer.buffer.length < dataCapacity) {
            bitBuffer.buffer.push(padBytes[padIdx % 2]);
            padIdx++;
        }

        const dataCodewords = bitBuffer.buffer.slice(0, dataCapacity);

        // Block division & RS Error Correction
        const numBlocks = spec.blocks;
        const blockLen = Math.floor(dataCapacity / numBlocks);
        const extraBlocks = dataCapacity % numBlocks;
        const ecLen = spec.ecCW;

        const dataBlocks = [];
        const ecBlocks = [];
        let offset = 0;

        for (let i = 0; i < numBlocks; i++) {
            const curLen = blockLen + (i >= numBlocks - extraBlocks ? 1 : 0);
            const blockData = dataCodewords.slice(offset, offset + curLen);
            offset += curLen;
            dataBlocks.push(blockData);
            ecBlocks.push(calculateRS(blockData, ecLen));
        }

        // Interleave codewords
        const finalCodewords = [];
        let maxDataLen = 0;
        for (const b of dataBlocks) if (b.length > maxDataLen) maxDataLen = b.length;

        for (let i = 0; i < maxDataLen; i++) {
            for (let j = 0; j < numBlocks; j++) {
                if (i < dataBlocks[j].length) {
                    finalCodewords.push(dataBlocks[j][i]);
                }
            }
        }
        for (let i = 0; i < ecLen; i++) {
            for (let j = 0; j < numBlocks; j++) {
                finalCodewords.push(ecBlocks[j][i]);
            }
        }

        // Matrix setup
        const size = spec.size;
        const matrix = Array.from({ length: size }, () => new Int8Array(size).fill(-1));

        // 1. Finder patterns
        function placeFinder(row, col) {
            for (let r = -1; r <= 7; r++) {
                for (let c = -1; c <= 7; c++) {
                    const nr = row + r;
                    const nc = col + c;
                    if (nr < 0 || nr >= size || nc < 0 || nc >= size) continue;
                    if ((r >= 0 && r <= 6 && (c === 0 || c === 6)) ||
                        (c >= 0 && c <= 6 && (r === 0 || r === 6)) ||
                        (r >= 2 && r <= 4 && c >= 2 && c <= 4)) {
                        matrix[nr][nc] = 1;
                    } else {
                        matrix[nr][nc] = 0;
                    }
                }
            }
        }
        placeFinder(0, 0);
        placeFinder(0, size - 7);
        placeFinder(size - 7, 0);

        // 2. Timing patterns
        for (let i = 8; i < size - 8; i++) {
            if (matrix[6][i] === -1) matrix[6][i] = i % 2 === 0 ? 1 : 0;
            if (matrix[i][6] === -1) matrix[i][6] = i % 2 === 0 ? 1 : 0;
        }

        // 3. Alignment patterns
        const aligns = spec.align;
        for (let i = 0; i < aligns.length; i++) {
            for (let j = 0; j < aligns.length; j++) {
                const r = aligns[i];
                const c = aligns[j];
                if ((r === 6 && c === 6) ||
                    (r === 6 && c === size - 7) ||
                    (r === size - 7 && c === 6)) continue;
                for (let dr = -2; dr <= 2; dr++) {
                    for (let dc = -2; dc <= 2; dc++) {
                        if (Math.abs(dr) === 2 || Math.abs(dc) === 2 || (dr === 0 && dc === 0)) {
                            matrix[r + dr][c + dc] = 1;
                        } else {
                            matrix[r + dr][c + dc] = 0;
                        }
                    }
                }
            }
        }

        // 4. Dark module & format info reservation
        matrix[4 * spec.version + 9][8] = 1;
        for (let i = 0; i < 9; i++) {
            if (matrix[8][i] === -1) matrix[8][i] = 0;
            if (matrix[i][8] === -1) matrix[i][8] = 0;
        }
        for (let i = size - 8; i < size; i++) {
            if (matrix[8][i] === -1) matrix[8][i] = 0;
            if (matrix[i][8] === -1) matrix[i][8] = 0;
        }

        // 5. Place data bits
        let bitIndex = 0;
        const totalBits = finalCodewords.length * 8;
        let right = size - 1;
        let upward = true;

        while (right > 0) {
            if (right === 6) right--; // skip vertical timing line
            const cols = [right, right - 1];
            for (let i = 0; i < size; i++) {
                const row = upward ? (size - 1 - i) : i;
                for (const col of cols) {
                    if (matrix[row][col] === -1) {
                        let bit = 0;
                        if (bitIndex < totalBits) {
                            const byteVal = finalCodewords[Math.floor(bitIndex / 8)];
                            bit = (byteVal >>> (7 - (bitIndex % 8))) & 1;
                            bitIndex++;
                        }
                        // Default Mask Pattern 0: (row + col) % 2 == 0
                        const mask = ((row + col) % 2 === 0) ? 1 : 0;
                        matrix[row][col] = (bit ^ mask);
                    }
                }
            }
            upward = !upward;
            right -= 2;
        }

        // 6. Format info for EC Level M (00), Mask 0 (000) -> 00 000 with BCH(15,5) = 0x5412 ^ 0x0000 = 0x5412 (101010000010010)
        // Format bits for EC=M, Mask=0: 101010000010010
        const formatBits = [1, 0, 1, 0, 1, 0, 0, 0, 0, 0, 1, 0, 0, 1, 0];
        for (let i = 0; i < 6; i++) matrix[8][i] = formatBits[i];
        matrix[8][7] = formatBits[6];
        matrix[8][8] = formatBits[7];
        matrix[7][8] = formatBits[8];
        for (let i = 0; i < 6; i++) matrix[5 - i][8] = formatBits[9 + i];

        for (let i = 0; i < 8; i++) matrix[size - 1 - i][8] = formatBits[i];
        for (let i = 0; i < 7; i++) matrix[8][size - 7 + i] = formatBits[8 + i];

        return matrix;
    }

    const QRCodeMini = {
        generateMatrix: createQRCodeMatrix,

        drawCanvas: function(text, canvas, options) {
            options = options || {};
            const scale = options.scale || 5;
            const margin = options.margin !== undefined ? options.margin : 4;
            const darkColor = options.darkColor || '#000000';
            const lightColor = options.lightColor || '#ffffff';

            const matrix = createQRCodeMatrix(text);
            const size = matrix.length;
            const fullSize = (size + margin * 2) * scale;

            canvas.width = fullSize;
            canvas.height = fullSize;
            const ctx = canvas.getContext('2d');

            ctx.fillStyle = lightColor;
            ctx.fillRect(0, 0, fullSize, fullSize);

            ctx.fillStyle = darkColor;
            for (let r = 0; r < size; r++) {
                for (let c = 0; c < size; c++) {
                    if (matrix[r][c] === 1) {
                        ctx.fillRect((c + margin) * scale, (r + margin) * scale, scale, scale);
                    }
                }
            }
        },

        toSVG: function(text, options) {
            options = options || {};
            const margin = options.margin !== undefined ? options.margin : 4;
            const darkColor = options.darkColor || '#000000';
            const lightColor = options.lightColor || '#ffffff';

            const matrix = createQRCodeMatrix(text);
            const size = matrix.length;
            const fullSize = size + margin * 2;

            let rects = '';
            for (let r = 0; r < size; r++) {
                for (let c = 0; c < size; c++) {
                    if (matrix[r][c] === 1) {
                        rects += `<rect x="${c + margin}" y="${r + margin}" width="1" height="1" fill="${darkColor}"/>`;
                    }
                }
            }

            return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${fullSize} ${fullSize}" width="100%" height="100%">` +
                   `<rect width="${fullSize}" height="${fullSize}" fill="${lightColor}"/>` +
                   rects + `</svg>`;
        },

        render: function(text, target, options) {
            if (!target) return;
            if (target instanceof HTMLCanvasElement) {
                this.drawCanvas(text, target, options);
            } else {
                target.innerHTML = this.toSVG(text, options);
            }
        }
    };

    global.QRCodeMini = QRCodeMini;
})(typeof window !== 'undefined' ? window : this);
