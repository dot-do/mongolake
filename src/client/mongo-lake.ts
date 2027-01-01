/**
 * MongoLake Client
 *
 * MongoDB-compatible client API
 */

import type {
  Document,
  Filter,
  Update,
  DeleteOptions,
  UpdateOptions,
  MongoLakeConfig,
} from '@types';
import {
  ClientSession,
  SessionStore,
  type SessionOptions,
  type BufferedOperation,
} from '@mongolake/session/index.js';
import { createStorage, type StorageBackend } from '@storage/index.js';
import { validateDatabaseName } from '@utils/validation.js';
import {
  parseConnectionString,
  isConnectionString,
  type ParsedConnectionString,
} from '@utils/connection-string.js';
import { logger } from '@utils/logger.js';
import { validate as validateConfig, mergeWithDefaults } from '@config/validator.js';
import { extractDocumentId } from './helpers.js';
import { Database } from './database.js';

// ============================================================================
// Transaction Rollback Types
// ============================================================================

/**
 * Represents the original state of a document before modification.
 * Used for rolling back partial transaction failures.
 */
interface DocumentSnapshot {
  /** Database name */
  database: string;
  /** Collection name */
  collection: string;
  /** Document ID */
  documentId: string;
  /** Original document state (null if document didn't exist before insert) */
  originalDocument: Document | null;
  /** Type of operation that was applied */
  operationType: 'insert' | 'update' | 'replace' | 'delete';
}

/**
 * Result of a single rollback operation.
 */
interface RollbackOperationResult {
  /** The snapshot that was rolled back */
  snapshot: DocumentSnapshot;
  /** Whether the rollback succeeded */
  success: boolean;
  /** Error if rollback failed */
  error?: Error;
  /** Number of retry attempts made */
  retryAttempts: number;
}

/**
 * Overall status of a rollback operation.
 */
export type RollbackStatus = 'complete' | 'partial' | 'failed';

/**
 * Result of a transaction rollback.
 */
export interface RollbackResult {
  /** Overall rollback status */
  status: RollbackStatus;
  /** Total number of snapshots to rollback */
  totalSnapshots: number;
  /** Number of successful rollbacks */
  successfulRollbacks: number;
  /** Number of failed rollbacks */
  failedRollbacks: number;
  /** Details of each rollback operation */
  operations: RollbackOperationResult[];
  /** Whether the database state is consistent */
  isConsistent: boolean;
  /** Recovery log ID if any rollbacks failed */
  recoveryLogId?: string;
}

/**
 * Recovery log entry for failed rollbacks.
 * Can be used by administrators to manually recover.
 */
export interface RollbackRecoveryLogEntry {
  /** Unique identifier for this recovery log */
  id: string;
  /** Timestamp when the rollback was attempted */
  timestamp: number;
  /** Session ID if available */
  sessionId?: string;
  /** Transaction number if available */
  transactionNumber?: number;
  /** Snapshots that failed to rollback */
  failedSnapshots: Array<{
    snapshot: DocumentSnapshot;
    error: string;
    lastAttempt: number;
  }>;
  /** Snapshots that were successfully rolled back */
  successfulSnapshots: DocumentSnapshot[];
  /** Overall status */
  status: RollbackStatus;
}

/**
 * Configuration for rollback retry behavior.
 */
interface RollbackRetryConfig {
  /** Maximum number of retry attempts per operation */
  maxRetries: number;
  /** Base delay between retries in milliseconds */
  baseDelayMs: number;
  /** Maximum delay between retries in milliseconds */
  maxDelayMs: number;
  /** Whether to use exponential backoff */
  exponentialBackoff: boolean;
}

/**
 * Error thrown when a transaction rollback is incomplete.
 * This indicates that the database may be in an inconsistent state.
 */
export class PartialRollbackError extends Error {
  /** The rollback result with details */
  public readonly rollbackResult: RollbackResult;
  /** The original error that triggered the rollback */
  public readonly originalError: Error;
  /** Recovery log ID for manual recovery */
  public readonly recoveryLogId?: string;

  constructor(message: string, rollbackResult: RollbackResult, originalError: Error) {
    super(message);
    this.name = 'PartialRollbackError';
    this.rollbackResult = rollbackResult;
    this.originalError = originalError;
    this.recoveryLogId = rollbackResult.recoveryLogId;

    // Ensure proper prototype chain for instanceof checks
    Object.setPrototypeOf(this, new.target.prototype);
  }

  /**
   * Get a detailed description of the rollback failure.
   */
  getDetails(): string {
    const { status, totalSnapshots, successfulRollbacks, failedRollbacks, recoveryLogId } = this.rollbackResult;
    return [
      `Rollback Status: ${status}`,
      `Total Snapshots: ${totalSnapshots}`,
      `Successful Rollbacks: ${successfulRollbacks}`,
      `Failed Rollbacks: ${failedRollbacks}`,
      `Recovery Log ID: ${recoveryLogId ?? 'none'}`,
      `Original Error: ${this.originalError.message}`,
    ].join('\n');
  }

  /**
   * Check if this error indicates an inconsistent database state.
   */
  isInconsistent(): boolean {
    return !this.rollbackResult.isConsistent;
  }
}

// ============================================================================
// Factory Functions
// ============================================================================

/**
 * Create a new MongoLake client
 *
 * Factory function for creating MongoLake clients without using singletons.
 * This is the recommended approach for:
 * - Testing (each test gets its own isolated client)
 * - Multi-tenant scenarios (each tenant gets its own client)
 * - Explicit dependency injection
 *
 * @example
 * ```typescript
 * import { createClient } from 'mongolake';
 *
 * // With config object
 * const client = createClient({ local: '.mongolake' });
 *
 * // With MongoDB connection string
 * const client = createClient('mongodb://user:pass@localhost:27017/mydb?authSource=admin');
 *
 * const users = client.db('myapp').collection('users');
 * await users.insertOne({ name: 'Alice' });
 * ```
 */
export function createClient(configOrUri: MongoLakeConfig | string = {}): MongoLake {
  return new MongoLake(configOrUri);
}

/**
 * Create a database instance directly
 *
 * Convenience factory function that creates a new client and returns
 * the database instance. Each call creates a new client, avoiding
 * global singleton state.
 *
 * For production use where you need to share a client across multiple
 * database accesses, use `createClient()` instead and call `.db()` on it.
 *
 * @example
 * ```typescript
 * import { createDatabase } from 'mongolake';
 *
 * // Each call creates a fresh client - good for isolated operations
 * const users = createDatabase('myapp').collection('users');
 * await users.insertOne({ name: 'Alice' });
 *
 * // For shared client scenarios, prefer createClient():
 * const client = createClient();
 * const db1 = client.db('app1');
 * const db2 = client.db('app2');
 * ```
 */
export function createDatabase(name?: string, config: MongoLakeConfig = {}): Database {
  const client = createClient(config);
  return client.db(name);
}

// ============================================================================
// MongoLake Client
// ============================================================================

/**
 * MongoLake client - MongoDB-compatible interface
 *
 * @example
 * ```typescript
 * // Local development
 * const lake = new MongoLake({ local: '.mongolake' });
 *
 * // Cloudflare Workers
 * const lake = new MongoLake({ bucket: env.R2_BUCKET });
 *
 * // S3-compatible
 * const lake = new MongoLake({
 *   endpoint: 'https://s3.amazonaws.com',
 *   accessKeyId: '...',
 *   secretAccessKey: '...',
 *   bucketName: 'my-bucket',
 * });
 *
 * // MongoDB connection string
 * const lake = new MongoLake('mongodb://user:pass@localhost:27017/mydb?authSource=admin');
 * ```
 */
export class MongoLake {
  private config: MongoLakeConfig;
  private storage: StorageBackend;
  private databases: Map<string, Database> = new Map();
  private sessionStore: SessionStore;
  private parsedConnectionString?: ParsedConnectionString;

  /**
   * Create a new MongoLake client
   *
   * @param configOrUri - Configuration object or MongoDB connection string
   *
   * When a connection string is provided, the following mappings are applied:
   * - Database name from the URI path
   * - Credentials (username/password) are stored for potential future use
   * - Connection options are parsed and stored
   *
   * Note: MongoLake is a lakehouse, not a direct MongoDB replacement.
   * Connection strings are supported for compatibility, but storage
   * is configured separately via the config object or defaults to local.
   */
  constructor(configOrUri: MongoLakeConfig | string = {}) {
    // Parse connection string if provided
    if (typeof configOrUri === 'string') {
      if (!isConnectionString(configOrUri)) {
        throw new Error(
          'Invalid connection string. Must start with mongodb:// or mongodb+srv://'
        );
      }
      this.parsedConnectionString = parseConnectionString(configOrUri);
      const parsedConfig: MongoLakeConfig = {
        database: this.parsedConnectionString.database || 'default',
        // Store connection info for potential use by storage backends
        connectionString: {
          hosts: this.parsedConnectionString.hosts,
          username: this.parsedConnectionString.username,
          password: this.parsedConnectionString.password,
          options: this.parsedConnectionString.options,
        },
      };
      // Validate the parsed configuration
      validateConfig(parsedConfig);
      this.config = mergeWithDefaults(parsedConfig);
    } else {
      // Validate the configuration object
      validateConfig(configOrUri);
      this.config = mergeWithDefaults(configOrUri);
    }

    this.storage = createStorage(this.config);
    this.sessionStore = new SessionStore({
      timeoutMs: 30 * 60 * 1000, // 30 minutes
      cleanupIntervalMs: 60000,  // 1 minute
    });
  }

  /**
   * Get the parsed connection string if the client was created with one
   *
   * @returns Parsed connection string or undefined
   */
  getConnectionInfo(): ParsedConnectionString | undefined {
    return this.parsedConnectionString;
  }

  /**
   * Start a new client session for transaction support.
   *
   * @param options - Session options
   * @returns A new ClientSession instance
   *
   * @example
   * ```typescript
   * const session = client.startSession();
   * session.startTransaction();
   *
   * try {
   *   await collection.insertOne(doc, { session });
   *   await session.commitTransaction();
   * } catch (error) {
   *   await session.abortTransaction();
   * } finally {
   *   await session.endSession();
   * }
   * ```
   */
  startSession(options?: SessionOptions): ClientSession {
    const session = new ClientSession(options);

    // Set up the commit handler to process buffered operations
    session.setCommitHandler(async (_session, operations) => {
      await this.executeTransactionOperations(operations);
    });

    this.sessionStore.add(session);
    return session;
  }

  /**
   * Execute buffered transaction operations atomically with rollback support.
   *
   * This method tracks the original state of documents before modification.
   * If any operation fails, all previously applied changes are rolled back
   * to ensure atomicity.
   *
   * @internal
   */
  private async executeTransactionOperations(
    operations: BufferedOperation[]
  ): Promise<void> {
    // Track original document states for potential rollback
    const snapshots: DocumentSnapshot[] = [];

    try {
      for (const op of operations) {
        const db = this.db(op.database);
        const collection = db.collection(op.collection);

        switch (op.type) {
          case 'insert':
            if (op.document) {
              // Create a copy of the document to insert
              const docToInsert = { ...op.document } as Document;

              // Generate _id if not provided (matching insertMany behavior)
              if (!docToInsert._id) {
                docToInsert._id = crypto.randomUUID();
              }

              const docId = extractDocumentId(docToInsert);
              // Record that this document didn't exist before
              snapshots.push({
                database: op.database,
                collection: op.collection,
                documentId: docId,
                originalDocument: null,
                operationType: 'insert',
              });
              await collection.insertOne(docToInsert);
            }
            break;

          case 'update':
            if (op.filter && op.update) {
              // Capture original document state before update
              const originalDoc = await collection.findOne(
                op.filter as Filter<Document>
              );
              if (originalDoc) {
                const docId = extractDocumentId(originalDoc);
                snapshots.push({
                  database: op.database,
                  collection: op.collection,
                  documentId: docId,
                  originalDocument: { ...originalDoc },
                  operationType: 'update',
                });
              }
              await collection.updateOne(
                op.filter as Filter<Document>,
                op.update as Update<Document>,
                op.options as UpdateOptions
              );
            }
            break;

          case 'replace':
            if (op.filter && op.replacement) {
              // Capture original document state before replace
              const originalDoc = await collection.findOne(
                op.filter as Filter<Document>
              );
              if (originalDoc) {
                const docId = extractDocumentId(originalDoc);
                snapshots.push({
                  database: op.database,
                  collection: op.collection,
                  documentId: docId,
                  originalDocument: { ...originalDoc },
                  operationType: 'replace',
                });
              }
              await collection.replaceOne(
                op.filter as Filter<Document>,
                op.replacement as Document,
                op.options as UpdateOptions
              );
            }
            break;

          case 'delete':
            if (op.filter) {
              // Capture original document state before delete
              const originalDoc = await collection.findOne(
                op.filter as Filter<Document>
              );
              if (originalDoc) {
                const docId = extractDocumentId(originalDoc);
                snapshots.push({
                  database: op.database,
                  collection: op.collection,
                  documentId: docId,
                  originalDocument: { ...originalDoc },
                  operationType: 'delete',
                });
              }
              await collection.deleteOne(
                op.filter as Filter<Document>,
                op.options as DeleteOptions
              );
            }
            break;
        }
      }
    } catch (error) {
      // Rollback all applied changes in reverse order
      const rollbackResult = await this.rollbackSnapshots(snapshots);

      // If rollback was incomplete, wrap the error with rollback status
      if (!rollbackResult.isConsistent) {
        const originalError = error instanceof Error ? error : new Error(String(error));
        throw new PartialRollbackError(
          `Transaction failed and rollback was incomplete: ${originalError.message}`,
          rollbackResult,
          originalError
        );
      }

      throw error;
    }
  }

  /** Recovery logs for failed rollbacks */
  private recoveryLogs: Map<string, RollbackRecoveryLogEntry> = new Map();

  /** Default retry configuration for rollbacks */
  private readonly rollbackRetryConfig: RollbackRetryConfig = {
    maxRetries: 3,
    baseDelayMs: 100,
    maxDelayMs: 2000,
    exponentialBackoff: true,
  };

  /**
   * Rollback document changes using captured snapshots.
   * Processes snapshots in reverse order to properly undo changes.
   *
   * This method implements hardened rollback with:
   * - Retry logic for transient failures
   * - Tracking of successful and failed rollbacks
   * - Recovery log creation for failed rollbacks
   * - Status reporting to callers
   *
   * @param snapshots - Array of document snapshots to restore
   * @param sessionId - Optional session ID for logging
   * @param transactionNumber - Optional transaction number for logging
   * @returns RollbackResult with detailed status information
   * @internal
   */
  private async rollbackSnapshots(
    snapshots: DocumentSnapshot[],
    sessionId?: string,
    transactionNumber?: number
  ): Promise<RollbackResult> {
    const operations: RollbackOperationResult[] = [];
    const successfulSnapshots: DocumentSnapshot[] = [];
    const failedSnapshots: Array<{
      snapshot: DocumentSnapshot;
      error: string;
      lastAttempt: number;
    }> = [];

    // Process in reverse order to undo changes correctly
    for (let i = snapshots.length - 1; i >= 0; i--) {
      const snapshot = snapshots[i]!;
      const result = await this.rollbackSingleSnapshot(snapshot);
      operations.push(result);

      if (result.success) {
        successfulSnapshots.push(snapshot);
      } else {
        failedSnapshots.push({
          snapshot,
          error: result.error?.message ?? 'Unknown error',
          lastAttempt: Date.now(),
        });
      }
    }

    const successfulRollbacks = operations.filter(op => op.success).length;
    const failedRollbacks = operations.filter(op => !op.success).length;
    const totalSnapshots = snapshots.length;

    // Determine overall status
    let status: RollbackStatus;
    if (failedRollbacks === 0) {
      status = 'complete';
    } else if (successfulRollbacks === 0) {
      status = 'failed';
    } else {
      status = 'partial';
    }

    const isConsistent = status === 'complete';
    let recoveryLogId: string | undefined;

    // Create recovery log if any rollbacks failed
    if (failedRollbacks > 0) {
      recoveryLogId = this.createRecoveryLog({
        sessionId,
        transactionNumber,
        failedSnapshots,
        successfulSnapshots,
        status,
      });

      logger.error('Transaction rollback incomplete - recovery log created', {
        recoveryLogId,
        status,
        totalSnapshots,
        successfulRollbacks,
        failedRollbacks,
        sessionId,
        transactionNumber,
      });
    } else {
      logger.info('Transaction rollback completed successfully', {
        totalSnapshots,
        successfulRollbacks,
        sessionId,
        transactionNumber,
      });
    }

    return {
      status,
      totalSnapshots,
      successfulRollbacks,
      failedRollbacks,
      operations,
      isConsistent,
      recoveryLogId,
    };
  }

  /**
   * Rollback a single snapshot with retry logic.
   *
   * @param snapshot - The snapshot to rollback
   * @returns RollbackOperationResult with success/failure details
   * @internal
   */
  private async rollbackSingleSnapshot(
    snapshot: DocumentSnapshot
  ): Promise<RollbackOperationResult> {
    const { maxRetries, baseDelayMs, maxDelayMs, exponentialBackoff } = this.rollbackRetryConfig;
    let lastError: Error | undefined;
    let retryAttempts = 0;

    for (let attempt = 0; attempt <= maxRetries; attempt++) {
      try {
        const db = this.db(snapshot.database);
        const collection = db.collection(snapshot.collection);

        switch (snapshot.operationType) {
          case 'insert':
            // Remove the inserted document
            await collection.deleteOne({ _id: snapshot.documentId });
            break;

          case 'update':
          case 'replace':
            // Restore original document state
            if (snapshot.originalDocument) {
              await collection.replaceOne(
                { _id: snapshot.documentId },
                snapshot.originalDocument
              );
            }
            break;

          case 'delete':
            // Re-insert the deleted document
            if (snapshot.originalDocument) {
              await collection.insertOne(snapshot.originalDocument);
            }
            break;
        }

        // Success
        return {
          snapshot,
          success: true,
          retryAttempts,
        };
      } catch (error) {
        lastError = error instanceof Error ? error : new Error(String(error));
        retryAttempts = attempt;

        // Check if this is a transient error worth retrying
        if (attempt < maxRetries && this.isTransientError(lastError)) {
          const delay = exponentialBackoff
            ? Math.min(baseDelayMs * Math.pow(2, attempt), maxDelayMs)
            : baseDelayMs;

          logger.warn('Rollback failed, retrying', {
            database: snapshot.database,
            collection: snapshot.collection,
            documentId: snapshot.documentId,
            operationType: snapshot.operationType,
            attempt: attempt + 1,
            maxRetries,
            delayMs: delay,
            error: lastError.message,
          });

          await this.delay(delay);
        } else {
          // Non-transient error or max retries reached
          logger.error('Rollback failed permanently', {
            database: snapshot.database,
            collection: snapshot.collection,
            documentId: snapshot.documentId,
            operationType: snapshot.operationType,
            attempts: attempt + 1,
            error: lastError.message,
          });
          break;
        }
      }
    }

    return {
      snapshot,
      success: false,
      error: lastError,
      retryAttempts,
    };
  }

  /**
   * Check if an error is transient and worth retrying.
   *
   * @param error - The error to check
   * @returns true if the error is transient
   * @internal
   */
  private isTransientError(error: Error): boolean {
    const message = error.message.toLowerCase();

    // Check for common transient error patterns
    const transientPatterns = [
      'network',
      'timeout',
      'econnreset',
      'econnrefused',
      'etimedout',
      'socket hang up',
      'connection refused',
      'connection reset',
      'temporarily unavailable',
      'service unavailable',
      'rate limit',
      'too many requests',
      'retry',
      'transient',
    ];

    return transientPatterns.some(pattern => message.includes(pattern));
  }

  /**
   * Create a recovery log entry for failed rollbacks.
   *
   * @param params - Parameters for the recovery log
   * @returns The recovery log ID
   * @internal
   */
  private createRecoveryLog(params: {
    sessionId?: string;
    transactionNumber?: number;
    failedSnapshots: Array<{
      snapshot: DocumentSnapshot;
      error: string;
      lastAttempt: number;
    }>;
    successfulSnapshots: DocumentSnapshot[];
    status: RollbackStatus;
  }): string {
    const id = `recovery-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;

    const entry: RollbackRecoveryLogEntry = {
      id,
      timestamp: Date.now(),
      sessionId: params.sessionId,
      transactionNumber: params.transactionNumber,
      failedSnapshots: params.failedSnapshots,
      successfulSnapshots: params.successfulSnapshots,
      status: params.status,
    };

    this.recoveryLogs.set(id, entry);

    return id;
  }

  /**
   * Get a recovery log entry by ID.
   *
   * @param id - The recovery log ID
   * @returns The recovery log entry or undefined
   */
  getRecoveryLog(id: string): RollbackRecoveryLogEntry | undefined {
    return this.recoveryLogs.get(id);
  }

  /**
   * Get all recovery log entries.
   *
   * @returns Array of all recovery log entries
   */
  getAllRecoveryLogs(): RollbackRecoveryLogEntry[] {
    return Array.from(this.recoveryLogs.values());
  }

  /**
   * Attempt to retry failed rollbacks from a recovery log.
   *
   * @param recoveryLogId - The recovery log ID
   * @returns RollbackResult with updated status
   */
  async retryFailedRollbacks(recoveryLogId: string): Promise<RollbackResult | null> {
    const log = this.recoveryLogs.get(recoveryLogId);
    if (!log) {
      return null;
    }

    const snapshotsToRetry = log.failedSnapshots.map(f => f.snapshot);
    const result = await this.rollbackSnapshots(
      snapshotsToRetry,
      log.sessionId,
      log.transactionNumber
    );

    // Update the recovery log based on new results
    if (result.status === 'complete') {
      // All retries succeeded, we can remove the log
      this.recoveryLogs.delete(recoveryLogId);
    } else {
      // Update the log with new failure information
      const updatedLog: RollbackRecoveryLogEntry = {
        ...log,
        timestamp: Date.now(),
        failedSnapshots: result.operations
          .filter(op => !op.success)
          .map(op => ({
            snapshot: op.snapshot,
            error: op.error?.message ?? 'Unknown error',
            lastAttempt: Date.now(),
          })),
        successfulSnapshots: [
          ...log.successfulSnapshots,
          ...result.operations.filter(op => op.success).map(op => op.snapshot),
        ],
        status: result.status,
      };
      this.recoveryLogs.set(recoveryLogId, updatedLog);
    }

    return result;
  }

  /**
   * Clear a recovery log entry (e.g., after manual resolution).
   *
   * @param id - The recovery log ID
   * @returns true if the log was cleared
   */
  clearRecoveryLog(id: string): boolean {
    return this.recoveryLogs.delete(id);
  }

  /**
   * Helper to delay execution.
   *
   * @param ms - Milliseconds to delay
   * @internal
   */
  private delay(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  /**
   * Get a session by ID.
   * @internal
   */
  getSession(sessionId: string): ClientSession | undefined {
    return this.sessionStore.get(sessionId);
  }

  /**
   * Get a database
   */
  db(name?: string): Database {
    const dbName = name || this.config.database || 'default';

    // Validate database name to prevent path traversal attacks
    validateDatabaseName(dbName);

    if (!this.databases.has(dbName)) {
      this.databases.set(dbName, new Database(dbName, this.storage, this.config));
    }

    return this.databases.get(dbName)!;
  }

  /**
   * List all databases
   */
  async listDatabases(): Promise<string[]> {
    const files = await this.storage.list('');
    const databases = new Set<string>();

    for (const file of files) {
      const parts = file.split('/');
      if (parts.length > 0 && parts[0]) {
        const dbName = parts[0];
        try {
          validateDatabaseName(dbName);
          databases.add(dbName);
        } catch {
          // Skip invalid database names (system files, etc.)
        }
      }
    }

    return Array.from(databases);
  }

  /**
   * Drop a database
   */
  async dropDatabase(name: string): Promise<void> {
    // Validate database name to prevent path traversal attacks
    validateDatabaseName(name);

    const files = await this.storage.list(`${name}/`);
    for (const file of files) {
      await this.storage.delete(file);
    }
    this.databases.delete(name);
  }

  /**
   * Close client (cleanup)
   */
  async close(): Promise<void> {
    this.databases.clear();
  }
}
