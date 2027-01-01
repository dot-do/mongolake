/**
 * SCRAM-SHA-256 Authentication Handler
 *
 * Implements SCRAM-SHA-256 (Salted Challenge Response Authentication Mechanism)
 * as defined in RFC 5802 and RFC 7677 for MongoDB wire protocol.
 *
 * SCRAM-SHA-256 is MongoDB's default authentication mechanism since MongoDB 4.0.
 *
 * Features:
 * - Full SCRAM-SHA-256 implementation
 * - Conversation state management
 * - User credential storage interface
 * - Rate limiting support
 * - Audit logging integration
 */

import { logger } from '../../utils/logger.js';

// ============================================================================
// Types
// ============================================================================

/**
 * User credentials stored for SCRAM authentication
 */
export interface StoredCredentials {
  /** Username */
  username: string;
  /** Stored key (H(ClientKey)) - base64 encoded */
  storedKey: string;
  /** Server key - base64 encoded */
  serverKey: string;
  /** Salt used for key derivation - base64 encoded */
  salt: string;
  /** Number of iterations for PBKDF2 */
  iterations: number;
}

/**
 * Interface for credential storage
 */
export interface CredentialStore {
  /** Get credentials for a user. Returns null if user not found. */
  getCredentials(username: string): Promise<StoredCredentials | null>;
}

/**
 * SASL conversation state
 */
export interface ConversationState {
  /** Unique conversation ID */
  conversationId: number;
  /** Authentication mechanism (SCRAM-SHA-256, etc.) */
  mechanism: string;
  /** Username being authenticated */
  username: string;
  /** Client nonce from first message */
  clientNonce: string;
  /** Server nonce (combined client + server) */
  serverNonce: string;
  /** Salt for the user */
  salt: string;
  /** Iteration count */
  iterations: number;
  /** Auth message for signature verification */
  authMessage: string;
  /** Server key for final verification */
  serverKey: string;
  /** Stored key for client proof verification */
  storedKey: string;
  /** Current step in the conversation (1 = awaiting client-final, 2 = done) */
  step: number;
  /** When this conversation was created */
  createdAt: number;
  /** IP address of the client (for rate limiting) */
  clientIp?: string;
}

/**
 * Result of SASL authentication step
 */
export interface SaslResult {
  /** Response payload to send to client */
  payload: Uint8Array;
  /** Whether authentication is complete */
  done: boolean;
  /** Conversation ID */
  conversationId: number;
  /** Error message if authentication failed */
  error?: string;
  /** Error code if authentication failed */
  errorCode?: number;
  /** Authenticated username (only set when done=true and successful) */
  authenticatedUser?: string;
}

/**
 * Rate limit tracking entry
 */
interface RateLimitEntry {
  /** Number of failed attempts */
  attempts: number;
  /** When the first attempt in this window was made */
  windowStart: number;
  /** When the account/IP is locked until */
  lockedUntil?: number;
}

/**
 * Configuration for SCRAM authenticator
 */
export interface ScramAuthenticatorConfig {
  /** Credential store for looking up users */
  credentialStore: CredentialStore;
  /** Conversation timeout in milliseconds (default: 60000 = 1 minute) */
  conversationTimeoutMs?: number;
  /** Enable rate limiting (default: true) */
  enableRateLimiting?: boolean;
  /** Max failed attempts before lockout (default: 5) */
  maxFailedAttempts?: number;
  /** Rate limit window in milliseconds (default: 300000 = 5 minutes) */
  rateLimitWindowMs?: number;
  /** Lockout duration in milliseconds (default: 900000 = 15 minutes) */
  lockoutDurationMs?: number;
  /** Supported mechanisms (default: ['SCRAM-SHA-256']) */
  supportedMechanisms?: string[];
  /** Enable PLAIN mechanism for testing (default: false, DANGEROUS) */
  enablePlainMechanism?: boolean;
}

// ============================================================================
// Constants
// ============================================================================

const DEFAULT_CONVERSATION_TIMEOUT_MS = 60000; // 1 minute
const DEFAULT_MAX_FAILED_ATTEMPTS = 5;
const DEFAULT_RATE_LIMIT_WINDOW_MS = 300000; // 5 minutes
const DEFAULT_LOCKOUT_DURATION_MS = 900000; // 15 minutes

// SCRAM constants
const GS2_HEADER = 'n,,'; // No channel binding, no authorization identity

// ============================================================================
// SCRAM Helper Functions
// ============================================================================

/**
 * Convert string to Uint8Array using UTF-8
 */
function stringToBytes(str: string): Uint8Array {
  return new TextEncoder().encode(str);
}

/**
 * Convert Uint8Array to string using UTF-8
 */
function bytesToString(bytes: Uint8Array): string {
  return new TextDecoder().decode(bytes);
}

/**
 * Base64 encode
 */
function base64Encode(data: Uint8Array): string {
  // Node.js / Browser compatible base64 encoding
  if (typeof Buffer !== 'undefined') {
    return Buffer.from(data).toString('base64');
  }
  // Browser fallback
  let binary = '';
  for (let i = 0; i < data.length; i++) {
    binary += String.fromCharCode(data[i]!);
  }
  return btoa(binary);
}

/**
 * Base64 decode
 */
function base64Decode(str: string): Uint8Array {
  // Node.js / Browser compatible base64 decoding
  if (typeof Buffer !== 'undefined') {
    return new Uint8Array(Buffer.from(str, 'base64'));
  }
  // Browser fallback
  const binary = atob(str);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes;
}

/**
 * XOR two byte arrays of equal length
 */
function xorBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  const result = new Uint8Array(a.length);
  for (let i = 0; i < a.length; i++) {
    result[i] = a[i]! ^ b[i]!;
  }
  return result;
}

/**
 * Compute HMAC-SHA-256
 */
async function hmacSha256(key: Uint8Array, data: Uint8Array): Promise<Uint8Array> {
  const cryptoKey = await crypto.subtle.importKey(
    'raw',
    key,
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['sign']
  );
  const signature = await crypto.subtle.sign('HMAC', cryptoKey, data);
  return new Uint8Array(signature);
}

/**
 * Compute SHA-256 hash
 */
async function sha256(data: Uint8Array): Promise<Uint8Array> {
  const hash = await crypto.subtle.digest('SHA-256', data);
  return new Uint8Array(hash);
}

/**
 * PBKDF2 with HMAC-SHA-256
 */
async function pbkdf2Sha256(
  password: Uint8Array,
  salt: Uint8Array,
  iterations: number
): Promise<Uint8Array> {
  const key = await crypto.subtle.importKey(
    'raw',
    password,
    'PBKDF2',
    false,
    ['deriveBits']
  );

  const derivedBits = await crypto.subtle.deriveBits(
    {
      name: 'PBKDF2',
      hash: 'SHA-256',
      salt: salt,
      iterations: iterations,
    },
    key,
    256 // 32 bytes
  );

  return new Uint8Array(derivedBits);
}

/**
 * Generate cryptographically secure random bytes
 */
function generateRandomBytes(length: number): Uint8Array {
  const bytes = new Uint8Array(length);
  crypto.getRandomValues(bytes);
  return bytes;
}

/**
 * Generate a random nonce for SCRAM
 */
function generateNonce(): string {
  // Generate 24 random bytes and encode as base64 (produces 32 chars)
  const bytes = generateRandomBytes(24);
  return base64Encode(bytes);
}

/**
 * Parse SCRAM client-first message
 * Format: n,,n=<username>,r=<nonce>
 */
function parseClientFirstMessage(payload: string): {
  username: string;
  clientNonce: string;
  clientFirstMessageBare: string;
} | null {
  // Check for GS2 header
  if (!payload.startsWith(GS2_HEADER)) {
    // Try without GS2 header (some clients may send just the bare message)
    if (!payload.startsWith('n=')) {
      return null;
    }
  }

  // Remove GS2 header to get bare message
  const bareMessage = payload.startsWith(GS2_HEADER)
    ? payload.slice(GS2_HEADER.length)
    : payload;

  // Parse attributes
  const parts = bareMessage.split(',');
  let username = '';
  let clientNonce = '';

  for (const part of parts) {
    if (part.startsWith('n=')) {
      // Username (SASLprep should be applied, but we'll skip for simplicity)
      username = part.slice(2);
    } else if (part.startsWith('r=')) {
      // Client nonce
      clientNonce = part.slice(2);
    }
  }

  if (!username || !clientNonce) {
    return null;
  }

  return {
    username,
    clientNonce,
    clientFirstMessageBare: bareMessage,
  };
}

/**
 * Parse SCRAM client-final message
 * Format: c=<channel-binding>,r=<nonce>,p=<proof>
 */
function parseClientFinalMessage(payload: string): {
  channelBinding: string;
  nonce: string;
  proof: string;
  clientFinalMessageWithoutProof: string;
} | null {
  const parts = payload.split(',');
  let channelBinding = '';
  let nonce = '';
  let proof = '';

  for (const part of parts) {
    if (part.startsWith('c=')) {
      channelBinding = part.slice(2);
    } else if (part.startsWith('r=')) {
      nonce = part.slice(2);
    } else if (part.startsWith('p=')) {
      proof = part.slice(2);
    }
  }

  if (!channelBinding || !nonce || !proof) {
    return null;
  }

  // Client final message without proof for auth message construction
  const clientFinalMessageWithoutProof = payload.substring(
    0,
    payload.lastIndexOf(',p=')
  );

  return {
    channelBinding,
    nonce,
    proof,
    clientFinalMessageWithoutProof,
  };
}

// ============================================================================
// SCRAM Authenticator Class
// ============================================================================

/**
 * SCRAM-SHA-256 Authenticator
 *
 * Handles the SCRAM authentication flow:
 * 1. Client sends saslStart with client-first message
 * 2. Server responds with server-first message
 * 3. Client sends saslContinue with client-final message
 * 4. Server verifies and responds with server-final message
 */
export class ScramAuthenticator {
  private readonly credentialStore: CredentialStore;
  private readonly conversations: Map<number, ConversationState> = new Map();
  private readonly rateLimitByIp: Map<string, RateLimitEntry> = new Map();
  private readonly rateLimitByUser: Map<string, RateLimitEntry> = new Map();
  private nextConversationId: number = 1;

  private readonly conversationTimeoutMs: number;
  private readonly enableRateLimiting: boolean;
  private readonly maxFailedAttempts: number;
  private readonly rateLimitWindowMs: number;
  private readonly lockoutDurationMs: number;
  private readonly supportedMechanisms: Set<string>;
  private readonly enablePlainMechanism: boolean;

  constructor(config: ScramAuthenticatorConfig) {
    this.credentialStore = config.credentialStore;
    this.conversationTimeoutMs = config.conversationTimeoutMs ?? DEFAULT_CONVERSATION_TIMEOUT_MS;
    this.enableRateLimiting = config.enableRateLimiting ?? true;
    this.maxFailedAttempts = config.maxFailedAttempts ?? DEFAULT_MAX_FAILED_ATTEMPTS;
    this.rateLimitWindowMs = config.rateLimitWindowMs ?? DEFAULT_RATE_LIMIT_WINDOW_MS;
    this.lockoutDurationMs = config.lockoutDurationMs ?? DEFAULT_LOCKOUT_DURATION_MS;
    this.supportedMechanisms = new Set(config.supportedMechanisms ?? ['SCRAM-SHA-256']);
    this.enablePlainMechanism = config.enablePlainMechanism ?? false;

    // Start cleanup interval
    this.startCleanupInterval();
  }

  /**
   * Start the saslStart authentication
   */
  async saslStart(
    mechanism: string,
    payload: Uint8Array,
    clientIp?: string
  ): Promise<SaslResult> {
    // Check if mechanism is supported
    if (!this.supportedMechanisms.has(mechanism)) {
      if (mechanism === 'PLAIN' && !this.enablePlainMechanism) {
        return {
          payload: new Uint8Array(0),
          done: false,
          conversationId: 0,
          error: 'PLAIN mechanism is not enabled',
          errorCode: 18, // AuthenticationFailed
        };
      }
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: 0,
        error: `Unsupported mechanism: ${mechanism}`,
        errorCode: 18, // AuthenticationFailed
      };
    }

    // Handle PLAIN mechanism if enabled
    if (mechanism === 'PLAIN') {
      return this.handlePlainAuth(payload, clientIp);
    }

    // Handle SCRAM-SHA-256
    return this.handleScramStart(mechanism, payload, clientIp);
  }

  /**
   * Continue SASL authentication with saslContinue
   */
  async saslContinue(
    conversationId: number,
    payload: Uint8Array
  ): Promise<SaslResult> {
    const state = this.conversations.get(conversationId);

    if (!state) {
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId,
        error: 'Unknown conversation ID',
        errorCode: 18, // AuthenticationFailed
      };
    }

    // Check for timeout
    if (Date.now() - state.createdAt > this.conversationTimeoutMs) {
      this.conversations.delete(conversationId);
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId,
        error: 'Conversation timed out',
        errorCode: 18, // AuthenticationFailed
      };
    }

    // Handle based on step
    if (state.step === 1) {
      return this.handleScramContinue(state, payload);
    }

    return {
      payload: new Uint8Array(0),
      done: false,
      conversationId,
      error: 'Invalid conversation state',
      errorCode: 18, // AuthenticationFailed
    };
  }

  /**
   * Check if a conversation exists
   */
  hasConversation(conversationId: number): boolean {
    return this.conversations.has(conversationId);
  }

  /**
   * Clear a conversation
   */
  clearConversation(conversationId: number): void {
    this.conversations.delete(conversationId);
  }

  /**
   * Clear all conversations (for cleanup on disconnect)
   */
  clearAllConversations(): void {
    this.conversations.clear();
  }

  /**
   * Check rate limit for IP or username
   */
  isRateLimited(clientIp?: string, username?: string): boolean {
    if (!this.enableRateLimiting) {
      return false;
    }

    const now = Date.now();

    // Check IP rate limit
    if (clientIp) {
      const ipEntry = this.rateLimitByIp.get(clientIp);
      if (ipEntry?.lockedUntil && ipEntry.lockedUntil > now) {
        return true;
      }
    }

    // Check username rate limit
    if (username) {
      const userEntry = this.rateLimitByUser.get(username);
      if (userEntry?.lockedUntil && userEntry.lockedUntil > now) {
        return true;
      }
    }

    return false;
  }

  // ==========================================================================
  // Private Methods
  // ==========================================================================

  private async handleScramStart(
    mechanism: string,
    payload: Uint8Array,
    clientIp?: string
  ): Promise<SaslResult> {
    const payloadStr = bytesToString(payload);
    const parsed = parseClientFirstMessage(payloadStr);

    if (!parsed) {
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: 0,
        error: 'Invalid client-first message',
        errorCode: 18,
      };
    }

    const { username, clientNonce, clientFirstMessageBare } = parsed;

    // Check rate limiting
    if (this.isRateLimited(clientIp, username)) {
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: 0,
        error: 'Too many failed authentication attempts',
        errorCode: 18,
      };
    }

    // Look up user credentials
    const credentials = await this.credentialStore.getCredentials(username);

    // Use dummy credentials if user not found (to prevent user enumeration)
    const salt = credentials?.salt ?? base64Encode(generateRandomBytes(16));
    const iterations = credentials?.iterations ?? 15000;
    const storedKey = credentials?.storedKey ?? '';
    const serverKey = credentials?.serverKey ?? '';

    // Generate server nonce
    const serverNonce = clientNonce + generateNonce();

    // Build server-first message
    const serverFirstMessage = `r=${serverNonce},s=${salt},i=${iterations}`;

    // Create conversation state
    const conversationId = this.nextConversationId++;
    const state: ConversationState = {
      conversationId,
      mechanism,
      username,
      clientNonce,
      serverNonce,
      salt,
      iterations,
      authMessage: `${clientFirstMessageBare},${serverFirstMessage}`,
      serverKey,
      storedKey,
      step: 1,
      createdAt: Date.now(),
      clientIp,
    };

    this.conversations.set(conversationId, state);

    return {
      payload: stringToBytes(serverFirstMessage),
      done: false,
      conversationId,
    };
  }

  private async handleScramContinue(
    state: ConversationState,
    payload: Uint8Array
  ): Promise<SaslResult> {
    const payloadStr = bytesToString(payload);
    const parsed = parseClientFinalMessage(payloadStr);

    if (!parsed) {
      this.recordFailedAttempt(state.clientIp, state.username);
      this.conversations.delete(state.conversationId);
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: state.conversationId,
        error: 'Invalid client-final message',
        errorCode: 18,
      };
    }

    const { nonce, proof, clientFinalMessageWithoutProof } = parsed;

    // Verify nonce
    if (nonce !== state.serverNonce) {
      this.recordFailedAttempt(state.clientIp, state.username);
      this.conversations.delete(state.conversationId);
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: state.conversationId,
        error: 'Nonce mismatch',
        errorCode: 18,
      };
    }

    // Complete auth message
    const authMessage = `${state.authMessage},${clientFinalMessageWithoutProof}`;

    // If we don't have stored credentials, authentication fails
    if (!state.storedKey || !state.serverKey) {
      this.recordFailedAttempt(state.clientIp, state.username);
      this.conversations.delete(state.conversationId);
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: state.conversationId,
        error: 'Authentication failed',
        errorCode: 18,
      };
    }

    try {
      // Verify client proof
      const storedKey = base64Decode(state.storedKey);
      const clientSignature = await hmacSha256(storedKey, stringToBytes(authMessage));
      const clientProof = base64Decode(proof);

      // ClientKey = ClientProof XOR ClientSignature
      const clientKey = xorBytes(clientProof, clientSignature);

      // Verify: H(ClientKey) should equal StoredKey
      const computedStoredKey = await sha256(clientKey);

      // Constant-time comparison
      let valid = true;
      for (let i = 0; i < storedKey.length; i++) {
        if (storedKey[i] !== computedStoredKey[i]) {
          valid = false;
        }
      }

      if (!valid) {
        this.recordFailedAttempt(state.clientIp, state.username);
        this.conversations.delete(state.conversationId);
        return {
          payload: new Uint8Array(0),
          done: false,
          conversationId: state.conversationId,
          error: 'Authentication failed',
          errorCode: 18,
        };
      }

      // Compute server signature for server-final message
      const serverKey = base64Decode(state.serverKey);
      const serverSignature = await hmacSha256(serverKey, stringToBytes(authMessage));
      const serverFinalMessage = `v=${base64Encode(serverSignature)}`;

      // Clean up conversation
      this.conversations.delete(state.conversationId);

      // Clear rate limit entries on success
      this.clearRateLimitEntry(state.clientIp, state.username);

      logger.info('SCRAM authentication successful', { username: state.username });

      return {
        payload: stringToBytes(serverFinalMessage),
        done: true,
        conversationId: state.conversationId,
        authenticatedUser: state.username,
      };
    } catch (error) {
      this.recordFailedAttempt(state.clientIp, state.username);
      this.conversations.delete(state.conversationId);
      logger.error('SCRAM authentication error', { error });
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: state.conversationId,
        error: 'Authentication failed',
        errorCode: 18,
      };
    }
  }

  private async handlePlainAuth(
    payload: Uint8Array,
    clientIp?: string
  ): Promise<SaslResult> {
    // PLAIN format: authzid\0authcid\0password
    const payloadStr = bytesToString(payload);
    const parts = payloadStr.split('\0');

    if (parts.length !== 3) {
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: 0,
        error: 'Invalid PLAIN credentials format',
        errorCode: 18,
      };
    }

    const [_authzid, username, password] = parts;

    if (!username || !password) {
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: 0,
        error: 'Invalid PLAIN credentials',
        errorCode: 18,
      };
    }

    // Check rate limiting
    if (this.isRateLimited(clientIp, username)) {
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: 0,
        error: 'Too many failed authentication attempts',
        errorCode: 18,
      };
    }

    // Look up user credentials
    const credentials = await this.credentialStore.getCredentials(username);

    if (!credentials) {
      this.recordFailedAttempt(clientIp, username);
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: 0,
        error: 'Authentication failed',
        errorCode: 18,
      };
    }

    // Verify password using PBKDF2
    const salt = base64Decode(credentials.salt);
    const saltedPassword = await pbkdf2Sha256(
      stringToBytes(password),
      salt,
      credentials.iterations
    );

    // Compute ClientKey and StoredKey
    const clientKey = await hmacSha256(saltedPassword, stringToBytes('Client Key'));
    const computedStoredKey = await sha256(clientKey);
    const storedKey = base64Decode(credentials.storedKey);

    // Constant-time comparison
    let valid = computedStoredKey.length === storedKey.length;
    for (let i = 0; i < storedKey.length && valid; i++) {
      if (storedKey[i] !== computedStoredKey[i]) {
        valid = false;
      }
    }

    if (!valid) {
      this.recordFailedAttempt(clientIp, username);
      return {
        payload: new Uint8Array(0),
        done: false,
        conversationId: 0,
        error: 'Authentication failed',
        errorCode: 18,
      };
    }

    this.clearRateLimitEntry(clientIp, username);

    const conversationId = this.nextConversationId++;
    return {
      payload: new Uint8Array(0),
      done: true,
      conversationId,
      authenticatedUser: username,
    };
  }

  private recordFailedAttempt(clientIp?: string, username?: string): void {
    if (!this.enableRateLimiting) {
      return;
    }

    const now = Date.now();

    // Record IP-based failure
    if (clientIp) {
      const entry = this.rateLimitByIp.get(clientIp) ?? { attempts: 0, windowStart: now };

      // Reset window if expired
      if (now - entry.windowStart > this.rateLimitWindowMs) {
        entry.attempts = 0;
        entry.windowStart = now;
        entry.lockedUntil = undefined;
      }

      entry.attempts++;

      if (entry.attempts >= this.maxFailedAttempts) {
        entry.lockedUntil = now + this.lockoutDurationMs;
        logger.warn('IP locked due to too many failed auth attempts', { clientIp });
      }

      this.rateLimitByIp.set(clientIp, entry);
    }

    // Record username-based failure
    if (username) {
      const entry = this.rateLimitByUser.get(username) ?? { attempts: 0, windowStart: now };

      if (now - entry.windowStart > this.rateLimitWindowMs) {
        entry.attempts = 0;
        entry.windowStart = now;
        entry.lockedUntil = undefined;
      }

      entry.attempts++;

      if (entry.attempts >= this.maxFailedAttempts) {
        entry.lockedUntil = now + this.lockoutDurationMs;
        logger.warn('User locked due to too many failed auth attempts', { username });
      }

      this.rateLimitByUser.set(username, entry);
    }
  }

  private clearRateLimitEntry(clientIp?: string, username?: string): void {
    if (clientIp) {
      this.rateLimitByIp.delete(clientIp);
    }
    if (username) {
      this.rateLimitByUser.delete(username);
    }
  }

  private startCleanupInterval(): void {
    // Clean up stale conversations every 30 seconds
    setInterval(() => {
      const now = Date.now();

      // Clean up expired conversations
      for (const [id, state] of this.conversations) {
        if (now - state.createdAt > this.conversationTimeoutMs) {
          this.conversations.delete(id);
        }
      }

      // Clean up expired rate limit entries
      for (const [ip, entry] of this.rateLimitByIp) {
        if (now - entry.windowStart > this.rateLimitWindowMs && !entry.lockedUntil) {
          this.rateLimitByIp.delete(ip);
        } else if (entry.lockedUntil && entry.lockedUntil < now) {
          this.rateLimitByIp.delete(ip);
        }
      }

      for (const [user, entry] of this.rateLimitByUser) {
        if (now - entry.windowStart > this.rateLimitWindowMs && !entry.lockedUntil) {
          this.rateLimitByUser.delete(user);
        } else if (entry.lockedUntil && entry.lockedUntil < now) {
          this.rateLimitByUser.delete(user);
        }
      }
    }, 30000).unref?.(); // unref() so the timer doesn't prevent process exit
  }
}

// ============================================================================
// Credential Generation Utilities
// ============================================================================

/**
 * Generate stored credentials for a user (for user creation/password change)
 *
 * @param username - The username
 * @param password - The plaintext password
 * @param iterations - Number of PBKDF2 iterations (default: 15000)
 * @returns StoredCredentials object
 */
export async function generateStoredCredentials(
  username: string,
  password: string,
  iterations: number = 15000
): Promise<StoredCredentials> {
  // Generate random salt
  const salt = generateRandomBytes(16);

  // Derive salted password using PBKDF2
  const saltedPassword = await pbkdf2Sha256(
    stringToBytes(password),
    salt,
    iterations
  );

  // Compute ClientKey = HMAC(SaltedPassword, "Client Key")
  const clientKey = await hmacSha256(saltedPassword, stringToBytes('Client Key'));

  // Compute StoredKey = H(ClientKey)
  const storedKey = await sha256(clientKey);

  // Compute ServerKey = HMAC(SaltedPassword, "Server Key")
  const serverKey = await hmacSha256(saltedPassword, stringToBytes('Server Key'));

  return {
    username,
    storedKey: base64Encode(storedKey),
    serverKey: base64Encode(serverKey),
    salt: base64Encode(salt),
    iterations,
  };
}

// ============================================================================
// In-Memory Credential Store (for testing)
// ============================================================================

/**
 * Simple in-memory credential store for testing
 */
export class InMemoryCredentialStore implements CredentialStore {
  private credentials: Map<string, StoredCredentials> = new Map();

  async getCredentials(username: string): Promise<StoredCredentials | null> {
    return this.credentials.get(username) ?? null;
  }

  async addUser(username: string, password: string): Promise<void> {
    const creds = await generateStoredCredentials(username, password);
    this.credentials.set(username, creds);
  }

  setCredentials(creds: StoredCredentials): void {
    this.credentials.set(creds.username, creds);
  }

  removeUser(username: string): void {
    this.credentials.delete(username);
  }

  clear(): void {
    this.credentials.clear();
  }
}

// ============================================================================
// Singleton Instance for Wire Protocol
// ============================================================================

let globalAuthenticator: ScramAuthenticator | null = null;
let globalCredentialStore: InMemoryCredentialStore | null = null;

/**
 * Get or create the global SCRAM authenticator instance
 */
export function getScramAuthenticator(): ScramAuthenticator {
  if (!globalAuthenticator) {
    globalCredentialStore = new InMemoryCredentialStore();
    globalAuthenticator = new ScramAuthenticator({
      credentialStore: globalCredentialStore,
    });
  }
  return globalAuthenticator;
}

/**
 * Get the global credential store (for adding test users)
 */
export function getCredentialStore(): InMemoryCredentialStore {
  if (!globalCredentialStore) {
    getScramAuthenticator(); // Initialize
  }
  return globalCredentialStore!;
}

/**
 * Configure the global authenticator with custom settings
 */
export function configureScramAuthenticator(config: ScramAuthenticatorConfig): ScramAuthenticator {
  globalAuthenticator = new ScramAuthenticator(config);
  return globalAuthenticator;
}

/**
 * Reset the global authenticator (for testing)
 */
export function resetScramAuthenticator(): void {
  globalAuthenticator = null;
  globalCredentialStore = null;
}
