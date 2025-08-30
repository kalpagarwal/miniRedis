/**
 * Redis Serialization Protocol (RESP) Parser
 * Implements RESP2 protocol for communication with Redis clients
 */

class RESPParser {
    constructor() {
        this.buffer = '';
    }

    // Parse incoming RESP data
    parse(data) {
        this.buffer += data;
        const commands = [];
        
        while (this.buffer.length > 0) {
            const result = this.parseNext();
            if (result === null) break; // Need more data
            commands.push(result);
        }
        
        return commands;
    }

    parseNext() {
        if (this.buffer.length === 0) return null;
        
        const type = this.buffer[0];
        
        switch (type) {
            case '+': return this.parseSimpleString();
            case '-': return this.parseError();
            case ':': return this.parseInteger();
            case '$': return this.parseBulkString();
            case '*': return this.parseArray();
            default:
                throw new Error(`Unknown RESP type: ${type}`);
        }
    }

    parseSimpleString() {
        const endIndex = this.buffer.indexOf('\r\n');
        if (endIndex === -1) return null;
        
        const result = this.buffer.slice(1, endIndex);
        this.buffer = this.buffer.slice(endIndex + 2);
        return result;
    }

    parseError() {
        const endIndex = this.buffer.indexOf('\r\n');
        if (endIndex === -1) return null;
        
        const result = new Error(this.buffer.slice(1, endIndex));
        this.buffer = this.buffer.slice(endIndex + 2);
        return result;
    }

    parseInteger() {
        const endIndex = this.buffer.indexOf('\r\n');
        if (endIndex === -1) return null;
        
        const result = parseInt(this.buffer.slice(1, endIndex), 10);
        this.buffer = this.buffer.slice(endIndex + 2);
        return result;
    }

    parseBulkString() {
        const firstLine = this.buffer.indexOf('\r\n');
        if (firstLine === -1) return null;
        
        const length = parseInt(this.buffer.slice(1, firstLine), 10);
        
        if (length === -1) {
            this.buffer = this.buffer.slice(firstLine + 2);
            return null; // Null bulk string
        }
        
        const totalLength = firstLine + 2 + length + 2;
        if (this.buffer.length < totalLength) return null;
        
        const result = this.buffer.slice(firstLine + 2, firstLine + 2 + length);
        this.buffer = this.buffer.slice(totalLength);
        return result;
    }

    parseArray() {
        const firstLine = this.buffer.indexOf('\r\n');
        if (firstLine === -1) return null;
        
        const arrayLength = parseInt(this.buffer.slice(1, firstLine), 10);
        
        if (arrayLength === -1) {
            this.buffer = this.buffer.slice(firstLine + 2);
            return null; // Null array
        }
        
        this.buffer = this.buffer.slice(firstLine + 2);
        
        const result = [];
        for (let i = 0; i < arrayLength; i++) {
            const element = this.parseNext();
            if (element === null && this.buffer.length > 0) {
                // Reset buffer and return null to indicate incomplete array
                this.buffer = '*' + arrayLength + '\r\n' + this.buffer;
                return null;
            }
            result.push(element);
        }
        
        return result;
    }

    // Encode responses to RESP format
    static encode(data) {
        if (data === null || data === undefined) {
            return '$-1\r\n'; // Null bulk string
        }
        
        if (typeof data === 'string') {
            return `$${data.length}\r\n${data}\r\n`;
        }
        
        if (typeof data === 'number') {
            return `:${data}\r\n`;
        }
        
        if (data instanceof Error) {
            return `-ERR ${data.message}\r\n`;
        }
        
        if (Array.isArray(data)) {
            let result = `*${data.length}\r\n`;
            for (const item of data) {
                result += RESPParser.encode(item);
            }
            return result;
        }
        
        if (typeof data === 'object') {
            const pairs = [];
            for (const [key, value] of Object.entries(data)) {
                pairs.push(key, value);
            }
            return RESPParser.encode(pairs);
        }
        
        // Default to simple string
        return `+${data.toString()}\r\n`;
    }

    static encodeError(message) {
        return `-ERR ${message}\r\n`;
    }

    static encodeOK() {
        return '+OK\r\n';
    }

    static encodePong() {
        return '+PONG\r\n';
    }
}

module.exports = RESPParser;
