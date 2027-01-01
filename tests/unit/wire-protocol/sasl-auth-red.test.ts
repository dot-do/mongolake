/**
 * SASL Authentication Tests
 *
 * Tests for SCRAM-SHA-256 and PLAIN authentication mechanisms
 * in the MongoDB wire protocol implementation.
 *
 * These tests verify:
 * - SCRAM-SHA-256 authentication flow
 * - Conversation state management
 * - User credential handling
 * - Rate limiting
 * - Error handling
 */

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import {
  ScramAuthenticator,
  InMemoryCredentialStore,
  generateStoredCredentials,
  getScramAuthenticator,
  getCredentialStore,
  resetScramAuthenticator,
  type StoredCredentials,
  type CredentialStore,
} from '../../../src/wire-protocol/handlers/scram-authenticator.js';

// ============================================================================
// Test Helpers
// ============================================================================

/**
 * Convert string to Uint8Array
 */
function stringToBytes(str: string): Uint8Array {
  return new TextEncoder().encode(str);
}

/**
 * Convert Uint8Array to string
 */
function bytesToString(bytes: Uint8Array): string {
  return new TextDecoder().decode(bytes);
}

/**
 * Base64 encode
 */
function base64Encode(data: Uint8Array): string {
  return Buffer.from(data).toString('base64');
}

/**
 * Base64 decode
 */
function base64Decode(str: string): Uint8Array {
  return new Uint8Array(Buffer.from(str, 'base64'));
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
    256
  );

  return new Uint8Array(derivedBits);
}

/**
 * XOR two byte arrays
 */
function xorBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  const result = new Uint8Array(a.length);
  for (let i = 0; i < a.length; i++) {
    result[i] = a[i]! ^ b[i]!;
  }
  return result;
}

/**
 * Create a SCRAM client-first message
 */
function createClientFirstMessage(username: string, nonce: string): string {
  return `n,,n=${username},r=${nonce}`;
}

/**
 * Parse server-first message
 */
function parseServerFirstMessage(message: string): {
  nonce: string;
  salt: string;
  iterations: number;
} {
  const parts = message.split(',');
  let nonce = '';
  let salt = '';
  let iterations = 0;

  for (const part of parts) {
    if (part.startsWith('r=')) {
      nonce = part.slice(2);
    } else if (part.startsWith('s=')) {
      salt = part.slice(2);
    } else if (part.startsWith('i=')) {
      iterations = parseInt(part.slice(2), 10);
    }
  }

  return { nonce, salt, iterations };
}

/**
 * Create a SCRAM client-final message
 */
async function createClientFinalMessage(
  password: string,
  clientNonce: string,
  serverNonce: string,
  salt: string,
  iterations: number,
  clientFirstMessageBare: string,
  serverFirstMessage: string
): Promise<{ message: string; authMessage: string }> {
  // Channel binding (no binding)
  const channelBinding = base64Encode(stringToBytes('n,,'));

  // Client final message without proof
  const clientFinalMessageWithoutProof = `c=${channelBinding},r=${serverNonce}`;

  // Auth message
  const authMessage = `${clientFirstMessageBare},${serverFirstMessage},${clientFinalMessageWithoutProof}`;

  // Derive keys
  const saltBytes = base64Decode(salt);
  const saltedPassword = await pbkdf2Sha256(
    stringToBytes(password),
    saltBytes,
    iterations
  );

  const clientKey = await hmacSha256(saltedPassword, stringToBytes('Client Key'));
  const storedKey = await sha256(clientKey);
  const clientSignature = await hmacSha256(storedKey, stringToBytes(authMessage));
  const clientProof = xorBytes(clientKey, clientSignature);

  const message = `${clientFinalMessageWithoutProof},p=${base64Encode(clientProof)}`;

  return { message, authMessage };
}

// ============================================================================
// Tests
// ============================================================================

describe('SASL Authentication', () => {
  let credentialStore: InMemoryCredentialStore;
  let authenticator: ScramAuthenticator;

  beforeEach(async () => {
    credentialStore = new InMemoryCredentialStore();
    await credentialStore.addUser('testuser', 'testpassword');
    authenticator = new ScramAuthenticator({
      credentialStore,
      enableRateLimiting: false, // Disable for most tests
    });
  });

  afterEach(() => {
    resetScramAuthenticator();
  });

  describe('SCRAM-SHA-256 Authentication', () => {
    it('should handle SCRAM-SHA-256 mechanism selection', async () => {
      const clientNonce = base64Encode(new Uint8Array(24).fill(1));
      const clientFirst = createClientFirstMessage('testuser', clientNonce);

      const result = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      expect(result.error).toBeUndefined();
      expect(result.done).toBe(false);
      expect(result.conversationId).toBeGreaterThan(0);
      expect(result.payload.length).toBeGreaterThan(0);
    });

    it('should handle SCRAM-SHA-256 client first message', async () => {
      const clientNonce = base64Encode(new Uint8Array(24).fill(2));
      const clientFirst = createClientFirstMessage('testuser', clientNonce);

      const result = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      expect(result.error).toBeUndefined();

      // Parse server response
      const serverFirst = bytesToString(result.payload);
      const parsed = parseServerFirstMessage(serverFirst);

      // Server nonce should start with client nonce
      expect(parsed.nonce.startsWith(clientNonce)).toBe(true);
      expect(parsed.nonce.length).toBeGreaterThan(clientNonce.length);
      expect(parsed.salt.length).toBeGreaterThan(0);
      expect(parsed.iterations).toBeGreaterThan(0);
    });

    it('should handle SCRAM-SHA-256 client final message', async () => {
      // Step 1: Client first
      const clientNonce = base64Encode(new Uint8Array(24).fill(3));
      const clientFirstBare = `n=testuser,r=${clientNonce}`;
      const clientFirst = `n,,${clientFirstBare}`;

      const startResult = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      expect(startResult.error).toBeUndefined();

      // Step 2: Parse server first and create client final
      const serverFirst = bytesToString(startResult.payload);
      const { nonce: serverNonce, salt, iterations } = parseServerFirstMessage(serverFirst);

      const { message: clientFinal } = await createClientFinalMessage(
        'testpassword',
        clientNonce,
        serverNonce,
        salt,
        iterations,
        clientFirstBare,
        serverFirst
      );

      // Step 3: Client final
      const continueResult = await authenticator.saslContinue(
        startResult.conversationId,
        stringToBytes(clientFinal)
      );

      expect(continueResult.error).toBeUndefined();
      expect(continueResult.done).toBe(true);
      expect(continueResult.authenticatedUser).toBe('testuser');

      // Verify server signature format
      const serverFinal = bytesToString(continueResult.payload);
      expect(serverFinal.startsWith('v=')).toBe(true);
    });

    it('should reject invalid SCRAM-SHA-256 credentials', async () => {
      // Step 1: Client first
      const clientNonce = base64Encode(new Uint8Array(24).fill(4));
      const clientFirstBare = `n=testuser,r=${clientNonce}`;
      const clientFirst = `n,,${clientFirstBare}`;

      const startResult = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      // Step 2: Create client final with WRONG password
      const serverFirst = bytesToString(startResult.payload);
      const { nonce: serverNonce, salt, iterations } = parseServerFirstMessage(serverFirst);

      const { message: clientFinal } = await createClientFinalMessage(
        'wrongpassword', // Wrong password
        clientNonce,
        serverNonce,
        salt,
        iterations,
        clientFirstBare,
        serverFirst
      );

      // Step 3: Client final should fail
      const continueResult = await authenticator.saslContinue(
        startResult.conversationId,
        stringToBytes(clientFinal)
      );

      expect(continueResult.done).toBe(false);
      expect(continueResult.error).toBe('Authentication failed');
      expect(continueResult.errorCode).toBe(18);
    });

    it('should use correct salt and iteration count per user', async () => {
      // Add two users with different iteration counts
      const creds1 = await generateStoredCredentials('user1', 'pass1', 10000);
      const creds2 = await generateStoredCredentials('user2', 'pass2', 20000);
      credentialStore.setCredentials(creds1);
      credentialStore.setCredentials(creds2);

      // Test user1
      const nonce1 = base64Encode(new Uint8Array(24).fill(5));
      const result1 = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(`n,,n=user1,r=${nonce1}`)
      );
      const parsed1 = parseServerFirstMessage(bytesToString(result1.payload));
      expect(parsed1.iterations).toBe(10000);
      expect(parsed1.salt).toBe(creds1.salt);

      // Test user2
      const nonce2 = base64Encode(new Uint8Array(24).fill(6));
      const result2 = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(`n,,n=user2,r=${nonce2}`)
      );
      const parsed2 = parseServerFirstMessage(bytesToString(result2.payload));
      expect(parsed2.iterations).toBe(20000);
      expect(parsed2.salt).toBe(creds2.salt);
    });
  });

  describe('Conversation State Management', () => {
    it('should track conversation across saslStart and saslContinue', async () => {
      const clientNonce = base64Encode(new Uint8Array(24).fill(7));
      const clientFirst = `n,,n=testuser,r=${clientNonce}`;

      const startResult = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      expect(startResult.conversationId).toBeGreaterThan(0);
      expect(authenticator.hasConversation(startResult.conversationId)).toBe(true);
    });

    it('should reject saslContinue with unknown conversation ID', async () => {
      const result = await authenticator.saslContinue(
        99999, // Non-existent conversation ID
        stringToBytes('c=biws,r=nonce,p=proof')
      );

      expect(result.error).toBe('Unknown conversation ID');
      expect(result.errorCode).toBe(18);
    });

    it('should handle conversation timeout', async () => {
      // Create authenticator with very short timeout
      const shortTimeoutAuth = new ScramAuthenticator({
        credentialStore,
        conversationTimeoutMs: 1, // 1ms timeout
        enableRateLimiting: false,
      });

      const clientNonce = base64Encode(new Uint8Array(24).fill(8));
      const clientFirst = `n,,n=testuser,r=${clientNonce}`;

      const startResult = await shortTimeoutAuth.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      // Wait for timeout
      await new Promise(resolve => setTimeout(resolve, 10));

      // Try to continue - should fail due to timeout
      const continueResult = await shortTimeoutAuth.saslContinue(
        startResult.conversationId,
        stringToBytes('c=biws,r=nonce,p=proof')
      );

      expect(continueResult.error).toBe('Conversation timed out');
      expect(continueResult.errorCode).toBe(18);
    });
  });

  describe('Channel Binding', () => {
    it('should support channel binding for TLS connections', async () => {
      // SCRAM-SHA-256 supports channel binding via the GS2 header
      // The 'n' prefix means no channel binding
      const clientNonce = base64Encode(new Uint8Array(24).fill(9));
      const clientFirst = `n,,n=testuser,r=${clientNonce}`;

      const result = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      // Should succeed without channel binding
      expect(result.error).toBeUndefined();
    });

    it('should reject mismatched channel binding', async () => {
      // Complete auth flow
      const clientNonce = base64Encode(new Uint8Array(24).fill(10));
      const clientFirstBare = `n=testuser,r=${clientNonce}`;
      const clientFirst = `n,,${clientFirstBare}`;

      const startResult = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      const serverFirst = bytesToString(startResult.payload);
      const { nonce: serverNonce, salt, iterations } = parseServerFirstMessage(serverFirst);

      // Create client final with mismatched channel binding
      // 'y' means client supports channel binding but server doesn't
      const wrongChannelBinding = base64Encode(stringToBytes('y,,'));
      const clientFinalWithoutProof = `c=${wrongChannelBinding},r=${serverNonce}`;
      const authMessage = `${clientFirstBare},${serverFirst},${clientFinalWithoutProof}`;

      // Generate proof with wrong channel binding
      const saltBytes = base64Decode(salt);
      const saltedPassword = await pbkdf2Sha256(
        stringToBytes('testpassword'),
        saltBytes,
        iterations
      );
      const clientKey = await hmacSha256(saltedPassword, stringToBytes('Client Key'));
      const storedKey = await sha256(clientKey);
      const clientSignature = await hmacSha256(storedKey, stringToBytes(authMessage));
      const clientProof = xorBytes(clientKey, clientSignature);

      const clientFinal = `${clientFinalWithoutProof},p=${base64Encode(clientProof)}`;

      const continueResult = await authenticator.saslContinue(
        startResult.conversationId,
        stringToBytes(clientFinal)
      );

      // Should fail because the auth message includes wrong channel binding
      expect(continueResult.error).toBe('Authentication failed');
    });
  });

  describe('User Credential Storage', () => {
    it('should retrieve stored credentials for username', async () => {
      const creds = await credentialStore.getCredentials('testuser');
      expect(creds).not.toBeNull();
      expect(creds!.username).toBe('testuser');
      expect(creds!.salt).toBeDefined();
      expect(creds!.iterations).toBeGreaterThan(0);
    });

    it('should return error for unknown username', async () => {
      const clientNonce = base64Encode(new Uint8Array(24).fill(11));
      const clientFirstBare = `n=unknownuser,r=${clientNonce}`;
      const clientFirst = `n,,${clientFirstBare}`;

      const startResult = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      // Server should NOT reveal whether user exists - should still return server-first
      expect(startResult.error).toBeUndefined();
      expect(startResult.done).toBe(false);

      // But authentication should fail in the continue step with any proof
      const serverFirst = bytesToString(startResult.payload);
      const { nonce: serverNonce, salt, iterations } = parseServerFirstMessage(serverFirst);

      const { message: clientFinal } = await createClientFinalMessage(
        'anypassword',
        clientNonce,
        serverNonce,
        salt,
        iterations,
        clientFirstBare,
        serverFirst
      );

      const continueResult = await authenticator.saslContinue(
        startResult.conversationId,
        stringToBytes(clientFinal)
      );

      expect(continueResult.error).toBe('Authentication failed');
      expect(continueResult.authenticatedUser).toBeUndefined();
    });
  });

  describe('Rate Limiting', () => {
    it('should rate limit authentication attempts per IP', async () => {
      const rateLimitedAuth = new ScramAuthenticator({
        credentialStore,
        enableRateLimiting: true,
        maxFailedAttempts: 3,
        rateLimitWindowMs: 60000,
        lockoutDurationMs: 60000,
      });

      const clientIp = '192.168.1.100';

      // Perform failing authentications
      for (let i = 0; i < 3; i++) {
        const clientNonce = base64Encode(new Uint8Array(24).fill(20 + i));
        const clientFirstBare = `n=testuser,r=${clientNonce}`;
        const clientFirst = `n,,${clientFirstBare}`;

        const startResult = await rateLimitedAuth.saslStart(
          'SCRAM-SHA-256',
          stringToBytes(clientFirst),
          clientIp
        );

        const serverFirst = bytesToString(startResult.payload);
        const { nonce: serverNonce, salt, iterations } = parseServerFirstMessage(serverFirst);

        const { message: clientFinal } = await createClientFinalMessage(
          'wrongpassword',
          clientNonce,
          serverNonce,
          salt,
          iterations,
          clientFirstBare,
          serverFirst
        );

        await rateLimitedAuth.saslContinue(
          startResult.conversationId,
          stringToBytes(clientFinal)
        );
      }

      // Next attempt should be rate limited
      const clientNonce = base64Encode(new Uint8Array(24).fill(30));
      const result = await rateLimitedAuth.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(`n,,n=testuser,r=${clientNonce}`),
        clientIp
      );

      expect(result.error).toBe('Too many failed authentication attempts');
    });

    it('should rate limit authentication attempts per username', async () => {
      const rateLimitedAuth = new ScramAuthenticator({
        credentialStore,
        enableRateLimiting: true,
        maxFailedAttempts: 3,
        rateLimitWindowMs: 60000,
        lockoutDurationMs: 60000,
      });

      // Perform failing authentications from different IPs
      for (let i = 0; i < 3; i++) {
        const clientIp = `192.168.1.${100 + i}`;
        const clientNonce = base64Encode(new Uint8Array(24).fill(40 + i));
        const clientFirstBare = `n=testuser,r=${clientNonce}`;
        const clientFirst = `n,,${clientFirstBare}`;

        const startResult = await rateLimitedAuth.saslStart(
          'SCRAM-SHA-256',
          stringToBytes(clientFirst),
          clientIp
        );

        const serverFirst = bytesToString(startResult.payload);
        const { nonce: serverNonce, salt, iterations } = parseServerFirstMessage(serverFirst);

        const { message: clientFinal } = await createClientFinalMessage(
          'wrongpassword',
          clientNonce,
          serverNonce,
          salt,
          iterations,
          clientFirstBare,
          serverFirst
        );

        await rateLimitedAuth.saslContinue(
          startResult.conversationId,
          stringToBytes(clientFinal)
        );
      }

      // Next attempt for same user should be rate limited even from new IP
      const newClientIp = '10.0.0.1';
      const clientNonce = base64Encode(new Uint8Array(24).fill(50));
      const result = await rateLimitedAuth.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(`n,,n=testuser,r=${clientNonce}`),
        newClientIp
      );

      expect(result.error).toBe('Too many failed authentication attempts');
    });
  });

  describe('PLAIN Authentication (for testing)', () => {
    it('should support PLAIN mechanism when enabled', async () => {
      const plainAuth = new ScramAuthenticator({
        credentialStore,
        enablePlainMechanism: true,
        enableRateLimiting: false,
      });

      // PLAIN format: authzid\0authcid\0password
      const plainPayload = stringToBytes(`\0testuser\0testpassword`);

      const result = await plainAuth.saslStart('PLAIN', plainPayload);

      expect(result.error).toBeUndefined();
      expect(result.done).toBe(true);
      expect(result.authenticatedUser).toBe('testuser');
    });

    it('should reject PLAIN mechanism when disabled', async () => {
      // Default authenticator has PLAIN disabled
      const plainPayload = stringToBytes(`\0testuser\0testpassword`);

      const result = await authenticator.saslStart('PLAIN', plainPayload);

      expect(result.error).toBe('PLAIN mechanism is not enabled');
      expect(result.errorCode).toBe(18);
    });
  });

  describe('Authentication Result', () => {
    it('should set authenticated user context on success', async () => {
      const clientNonce = base64Encode(new Uint8Array(24).fill(60));
      const clientFirstBare = `n=testuser,r=${clientNonce}`;
      const clientFirst = `n,,${clientFirstBare}`;

      const startResult = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      const serverFirst = bytesToString(startResult.payload);
      const { nonce: serverNonce, salt, iterations } = parseServerFirstMessage(serverFirst);

      const { message: clientFinal } = await createClientFinalMessage(
        'testpassword',
        clientNonce,
        serverNonce,
        salt,
        iterations,
        clientFirstBare,
        serverFirst
      );

      const continueResult = await authenticator.saslContinue(
        startResult.conversationId,
        stringToBytes(clientFinal)
      );

      expect(continueResult.done).toBe(true);
      expect(continueResult.authenticatedUser).toBe('testuser');
    });

    it('should clear authentication state on disconnect', async () => {
      const clientNonce = base64Encode(new Uint8Array(24).fill(70));
      const clientFirst = `n,,n=testuser,r=${clientNonce}`;

      const startResult = await authenticator.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      expect(authenticator.hasConversation(startResult.conversationId)).toBe(true);

      // Simulate disconnect cleanup
      authenticator.clearAllConversations();

      expect(authenticator.hasConversation(startResult.conversationId)).toBe(false);
    });
  });

  describe('Global Authenticator', () => {
    it('should provide singleton authenticator instance', () => {
      resetScramAuthenticator();

      const auth1 = getScramAuthenticator();
      const auth2 = getScramAuthenticator();

      expect(auth1).toBe(auth2);
    });

    it('should provide global credential store for adding users', async () => {
      resetScramAuthenticator();

      const store = getCredentialStore();
      await store.addUser('globaluser', 'globalpass');

      const creds = await store.getCredentials('globaluser');
      expect(creds).not.toBeNull();
      expect(creds!.username).toBe('globaluser');
    });
  });

  describe('Credential Generation', () => {
    it('should generate valid stored credentials', async () => {
      const creds = await generateStoredCredentials('newuser', 'newpass', 15000);

      expect(creds.username).toBe('newuser');
      expect(creds.storedKey.length).toBeGreaterThan(0);
      expect(creds.serverKey.length).toBeGreaterThan(0);
      expect(creds.salt.length).toBeGreaterThan(0);
      expect(creds.iterations).toBe(15000);

      // Verify the credentials work for authentication
      const testStore = new InMemoryCredentialStore();
      testStore.setCredentials(creds);

      const testAuth = new ScramAuthenticator({
        credentialStore: testStore,
        enableRateLimiting: false,
      });

      const clientNonce = base64Encode(new Uint8Array(24).fill(80));
      const clientFirstBare = `n=newuser,r=${clientNonce}`;
      const clientFirst = `n,,${clientFirstBare}`;

      const startResult = await testAuth.saslStart(
        'SCRAM-SHA-256',
        stringToBytes(clientFirst)
      );

      const serverFirst = bytesToString(startResult.payload);
      const { nonce: serverNonce, salt, iterations } = parseServerFirstMessage(serverFirst);

      const { message: clientFinal } = await createClientFinalMessage(
        'newpass',
        clientNonce,
        serverNonce,
        salt,
        iterations,
        clientFirstBare,
        serverFirst
      );

      const continueResult = await testAuth.saslContinue(
        startResult.conversationId,
        stringToBytes(clientFinal)
      );

      expect(continueResult.done).toBe(true);
      expect(continueResult.authenticatedUser).toBe('newuser');
    });
  });
});
