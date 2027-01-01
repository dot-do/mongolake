/**
 * Rollback Failure Scenario Tests for MongoLake Client
 *
 * Issue: mongolake-nmd7
 *
 * Tests for hardened transaction rollback including:
 * - Rollback success and failure tracking
 * - Partial rollback detection
 * - Recovery log creation
 * - Retry logic for transient failures
 * - Rollback status reporting
 */

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import {
  MongoLake,
  Collection,
  PartialRollbackError,
  type RollbackResult,
  type RollbackRecoveryLogEntry,
} from '../../../src/client/index.js';
import { MemoryStorage } from '../../../src/storage/index.js';

// ============================================================================
// Test Helpers
// ============================================================================

function createTestClient(): MongoLake {
  const storage = new MemoryStorage();
  const client = new MongoLake({ local: '.test-mongolake' });
  // @ts-expect-error - accessing private field for testing
  client.storage = storage;
  return client;
}

interface TestAccount {
  _id?: string;
  name: string;
  balance: number;
  [key: string]: unknown;
}

// ============================================================================
// 1. Rollback Success Scenarios
// ============================================================================

describe('Rollback - Successful rollback tracking', () => {
  let client: MongoLake;
  let collection: Collection<TestAccount>;

  beforeEach(async () => {
    client = createTestClient();
    collection = client.db('testdb').collection<TestAccount>('accounts');
    await collection.insertMany([
      { _id: 'acc1', name: 'Account 1', balance: 1000 },
      { _id: 'acc2', name: 'Account 2', balance: 500 },
    ]);
  });

  afterEach(async () => {
    await client.close();
  });

  it('should have no recovery logs when rollback is complete', async () => {
    const session = client.startSession();

    try {
      session.startTransaction();

      session.bufferOperation({
        type: 'insert',
        collection: 'accounts',
        database: 'testdb',
        document: { _id: 'acc3', name: 'New Account', balance: 100 },
      });

      // Abort before commit - this discards buffered operations
      await session.abortTransaction();

      // No recovery logs should exist
      const logs = client.getAllRecoveryLogs();
      expect(logs.length).toBe(0);
    } finally {
      await session.endSession();
    }
  });

  it('should report complete rollback via internal method', async () => {
    // Directly test the rollbackSnapshots method
    const snapshots = [
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'test-insert-id',
        originalDocument: null,
        operationType: 'insert' as const,
      },
    ];

    // First insert the document so rollback has something to delete
    await collection.insertOne({ _id: 'test-insert-id', name: 'Test', balance: 0 });

    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots(snapshots);

    expect(result.status).toBe('complete');
    expect(result.totalSnapshots).toBe(1);
    expect(result.successfulRollbacks).toBe(1);
    expect(result.failedRollbacks).toBe(0);
    expect(result.isConsistent).toBe(true);
    expect(result.recoveryLogId).toBeUndefined();

    // Document should be deleted
    const doc = await collection.findOne({ _id: 'test-insert-id' });
    expect(doc).toBeNull();
  });
});

// ============================================================================
// 2. Partial Rollback Scenarios
// ============================================================================

describe('Rollback - Partial rollback detection', () => {
  let client: MongoLake;
  let collection: Collection<TestAccount>;

  beforeEach(async () => {
    client = createTestClient();
    collection = client.db('testdb').collection<TestAccount>('accounts');
    await collection.insertMany([
      { _id: 'acc1', name: 'Account 1', balance: 1000 },
      { _id: 'acc2', name: 'Account 2', balance: 500 },
    ]);
  });

  afterEach(async () => {
    await client.close();
  });

  it('should track failed rollback when rollbackSingleSnapshot fails', async () => {
    // First insert documents that we'll try to rollback
    await collection.insertOne({ _id: 'acc3', name: 'Account 3', balance: 100 });
    await collection.insertOne({ _id: 'acc4', name: 'Account 4', balance: 200 });

    // Mock rollbackSingleSnapshot to fail
    let rollbackCount = 0;
    // @ts-expect-error - accessing private method for testing
    const originalRollback = client.rollbackSingleSnapshot.bind(client);
    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => {
      rollbackCount++;
      // Fail the first rollback (which is the last snapshot in reverse order)
      if (rollbackCount === 1) {
        return {
          snapshot,
          success: false,
          error: new Error('Network timeout'),
          retryAttempts: 3,
        };
      }
      return originalRollback(snapshot);
    };

    const snapshots = [
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'acc3',
        originalDocument: null,
        operationType: 'insert' as const,
      },
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'acc4',
        originalDocument: null,
        operationType: 'insert' as const,
      },
    ];

    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots(snapshots);

    expect(result.status).toBe('partial');
    expect(result.totalSnapshots).toBe(2);
    expect(result.successfulRollbacks).toBe(1);
    expect(result.failedRollbacks).toBe(1);
    expect(result.isConsistent).toBe(false);
    expect(result.recoveryLogId).toBeDefined();
  });

  it('should throw PartialRollbackError when executeTransactionOperations has partial rollback failure', async () => {
    const session = client.startSession();

    try {
      session.startTransaction();

      session.bufferOperation({
        type: 'insert',
        collection: 'accounts',
        database: 'testdb',
        document: { _id: 'acc3', name: 'New Account', balance: 100 },
      });

      // Mock rollbackSingleSnapshot to fail
      // @ts-expect-error - accessing private method for testing
      client.rollbackSingleSnapshot = async (snapshot: unknown) => ({
        snapshot,
        success: false,
        error: new Error('Storage unavailable'),
        retryAttempts: 3,
      });

      // Mock collection.insertOne to first succeed then throw on a subsequent operation
      // We need to trigger the error path in executeTransactionOperations
      const db = client.db('testdb');
      const testCollection = db.collection('accounts');
      const originalInsertOne = testCollection.insertOne.bind(testCollection);
      let insertCount = 0;
      // @ts-expect-error - mocking method
      testCollection.insertOne = async (doc: unknown) => {
        insertCount++;
        // Let the first insert succeed, then fail
        const result = await originalInsertOne(doc);
        // Throw after insert completes to trigger rollback
        throw new Error('Storage failure after insert');
      };

      try {
        await session.commitTransaction();
        expect.fail('Should have thrown');
      } catch (error) {
        expect(error).toBeInstanceOf(PartialRollbackError);

        const partialError = error as PartialRollbackError;
        expect(partialError.rollbackResult.status).toMatch(/partial|failed/);
        expect(partialError.rollbackResult.failedRollbacks).toBeGreaterThan(0);
        expect(partialError.rollbackResult.isConsistent).toBe(false);
        expect(partialError.recoveryLogId).toBeDefined();
      }
    } finally {
      await session.endSession();
    }
  });

  it('should provide detailed error information in PartialRollbackError', async () => {
    const session = client.startSession();

    try {
      session.startTransaction();

      session.bufferOperation({
        type: 'insert',
        collection: 'accounts',
        database: 'testdb',
        document: { _id: 'acc3', name: 'New Account', balance: 100 },
      });

      // Mock rollbackSingleSnapshot to fail
      // @ts-expect-error - accessing private method for testing
      client.rollbackSingleSnapshot = async (snapshot: unknown) => ({
        snapshot,
        success: false,
        error: new Error('Storage unavailable'),
        retryAttempts: 3,
      });

      // Override executeTransactionOperations to trigger rollback path
      // @ts-expect-error - accessing private method for testing
      const originalExecute = client.executeTransactionOperations.bind(client);
      // @ts-expect-error - accessing private method for testing
      client.executeTransactionOperations = async (operations: unknown[]) => {
        // Create a fake snapshot
        const snapshots = [{
          database: 'testdb',
          collection: 'accounts',
          documentId: 'acc3',
          originalDocument: null,
          operationType: 'insert' as const,
        }];

        // Simulate that operations were applied and now we're in error path
        // @ts-expect-error - accessing private method for testing
        const rollbackResult = await client.rollbackSnapshots(snapshots);

        if (!rollbackResult.isConsistent) {
          throw new PartialRollbackError(
            'Transaction failed and rollback was incomplete: Original error',
            rollbackResult,
            new Error('Original error')
          );
        }
      };

      try {
        await session.commitTransaction();
        expect.fail('Should have thrown');
      } catch (error) {
        expect(error).toBeInstanceOf(PartialRollbackError);

        const partialError = error as PartialRollbackError;

        // Check getDetails() method
        const details = partialError.getDetails();
        expect(details).toContain('Rollback Status:');
        expect(details).toContain('Original Error: Original error');

        // Check isInconsistent() method
        expect(partialError.isInconsistent()).toBe(true);

        // Check originalError
        expect(partialError.originalError.message).toBe('Original error');
      }
    } finally {
      await session.endSession();
    }
  });
});

// ============================================================================
// 3. Recovery Log Tests
// ============================================================================

describe('Rollback - Recovery log management', () => {
  let client: MongoLake;
  let collection: Collection<TestAccount>;

  beforeEach(async () => {
    client = createTestClient();
    collection = client.db('testdb').collection<TestAccount>('accounts');
    await collection.insertOne({ _id: 'acc1', name: 'Account 1', balance: 1000 });
  });

  afterEach(async () => {
    await client.close();
  });

  it('should create recovery log when rollback fails', async () => {
    // Insert document for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });

    // Mock rollbackSingleSnapshot to fail
    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => ({
      snapshot,
      success: false,
      error: new Error('Storage failure'),
      retryAttempts: 3,
    });

    const snapshots = [{
      database: 'testdb',
      collection: 'accounts',
      documentId: 'acc2',
      originalDocument: null,
      operationType: 'insert' as const,
    }];

    // @ts-expect-error - accessing private method for testing
    await client.rollbackSnapshots(snapshots);

    // Verify recovery log was created
    const logs = client.getAllRecoveryLogs();
    expect(logs.length).toBe(1);

    const log = logs[0];
    expect(log.id).toMatch(/^recovery-/);
    expect(log.timestamp).toBeGreaterThan(0);
    expect(log.failedSnapshots.length).toBeGreaterThan(0);
    expect(log.status).toMatch(/partial|failed/);
  });

  it('should retrieve recovery log by ID', async () => {
    // Insert document for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });

    // Mock rollbackSingleSnapshot to fail
    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => ({
      snapshot,
      success: false,
      error: new Error('Storage failure'),
      retryAttempts: 3,
    });

    const snapshots = [{
      database: 'testdb',
      collection: 'accounts',
      documentId: 'acc2',
      originalDocument: null,
      operationType: 'insert' as const,
    }];

    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots(snapshots);

    expect(result.recoveryLogId).toBeDefined();

    const log = client.getRecoveryLog(result.recoveryLogId!);
    expect(log).toBeDefined();
    expect(log?.id).toBe(result.recoveryLogId);
  });

  it('should allow clearing recovery logs', async () => {
    // Insert document for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });

    // Mock rollbackSingleSnapshot to fail
    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => ({
      snapshot,
      success: false,
      error: new Error('Storage failure'),
      retryAttempts: 3,
    });

    const snapshots = [{
      database: 'testdb',
      collection: 'accounts',
      documentId: 'acc2',
      originalDocument: null,
      operationType: 'insert' as const,
    }];

    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots(snapshots);

    expect(result.recoveryLogId).toBeDefined();
    expect(client.getAllRecoveryLogs().length).toBe(1);

    // Clear the log
    const cleared = client.clearRecoveryLog(result.recoveryLogId!);
    expect(cleared).toBe(true);
    expect(client.getAllRecoveryLogs().length).toBe(0);

    // Clearing again should return false
    const clearedAgain = client.clearRecoveryLog(result.recoveryLogId!);
    expect(clearedAgain).toBe(false);
  });

  it('should include failed snapshot details in recovery log', async () => {
    // Insert document for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });

    // Mock rollbackSingleSnapshot to fail with specific error
    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => ({
      snapshot,
      success: false,
      error: new Error('Disk full'),
      retryAttempts: 3,
    });

    const snapshots = [{
      database: 'testdb',
      collection: 'accounts',
      documentId: 'acc2',
      originalDocument: null,
      operationType: 'insert' as const,
    }];

    // @ts-expect-error - accessing private method for testing
    await client.rollbackSnapshots(snapshots);

    const logs = client.getAllRecoveryLogs();
    expect(logs.length).toBe(1);

    const log = logs[0];
    expect(log.failedSnapshots.length).toBe(1);

    const failedSnapshot = log.failedSnapshots[0];
    expect(failedSnapshot.error).toBe('Disk full');
    expect(failedSnapshot.lastAttempt).toBeGreaterThan(0);
    expect(failedSnapshot.snapshot.database).toBe('testdb');
    expect(failedSnapshot.snapshot.collection).toBe('accounts');
    expect(failedSnapshot.snapshot.documentId).toBe('acc2');
  });
});

// ============================================================================
// 4. Retry Logic Tests
// ============================================================================

describe('Rollback - Retry logic for transient failures', () => {
  let client: MongoLake;
  let collection: Collection<TestAccount>;

  beforeEach(async () => {
    client = createTestClient();
    collection = client.db('testdb').collection<TestAccount>('accounts');
    await collection.insertOne({ _id: 'acc1', name: 'Account 1', balance: 1000 });
  });

  afterEach(async () => {
    await client.close();
  });

  it('should retry rollback on transient network errors', async () => {
    // Insert document for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });

    let attemptCount = 0;
    // @ts-expect-error - accessing private method for testing
    const originalRollback = client.rollbackSingleSnapshot.bind(client);
    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => {
      attemptCount++;
      // First two attempts fail with transient error, third succeeds
      if (attemptCount < 3) {
        throw new Error('Network timeout - connection reset');
      }
      return originalRollback(snapshot);
    };

    const snapshots = [{
      database: 'testdb',
      collection: 'accounts',
      documentId: 'acc2',
      originalDocument: null,
      operationType: 'insert' as const,
    }];

    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots(snapshots);

    // Should have retried and succeeded
    expect(result.status).toBe('complete');
    expect(result.isConsistent).toBe(true);
    expect(attemptCount).toBe(3);

    // Document should be deleted
    const acc2 = await collection.findOne({ _id: 'acc2' });
    expect(acc2).toBeNull();
  });

  it('should track retry attempts in rollback result', async () => {
    // Insert document for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });

    // Force failure after max retries
    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => ({
      snapshot,
      success: false,
      error: new Error('Network timeout'),
      retryAttempts: 3, // Max retries reached
    });

    const snapshots = [{
      database: 'testdb',
      collection: 'accounts',
      documentId: 'acc2',
      originalDocument: null,
      operationType: 'insert' as const,
    }];

    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots(snapshots);

    expect(result.operations.length).toBe(1);
    expect(result.operations[0].retryAttempts).toBe(3);
    expect(result.operations[0].success).toBe(false);
  });

  it('should detect transient errors correctly', () => {
    const transientErrors = [
      new Error('Network timeout'),
      new Error('ECONNRESET'),
      new Error('ECONNREFUSED'),
      new Error('ETIMEDOUT'),
      new Error('Socket hang up'),
      new Error('Connection refused'),
      new Error('Connection reset'),
      new Error('Service temporarily unavailable'),
      new Error('Rate limit exceeded'),
      new Error('Too many requests'),
    ];

    const nonTransientErrors = [
      new Error('Permission denied'),
      new Error('Invalid document'),
      new Error('Schema validation failed'),
      new Error('Disk full'),
    ];

    for (const error of transientErrors) {
      // @ts-expect-error - accessing private method for testing
      expect(client.isTransientError(error)).toBe(true);
    }

    for (const error of nonTransientErrors) {
      // @ts-expect-error - accessing private method for testing
      expect(client.isTransientError(error)).toBe(false);
    }
  });
});

// ============================================================================
// 5. Retry Failed Rollbacks API Tests
// ============================================================================

describe('Rollback - Retry failed rollbacks API', () => {
  let client: MongoLake;
  let collection: Collection<TestAccount>;

  beforeEach(async () => {
    client = createTestClient();
    collection = client.db('testdb').collection<TestAccount>('accounts');
    await collection.insertOne({ _id: 'acc1', name: 'Account 1', balance: 1000 });
  });

  afterEach(async () => {
    await client.close();
  });

  it('should allow retrying failed rollbacks', async () => {
    // Insert document for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });

    let failureEnabled = true;

    // @ts-expect-error - accessing private method for testing
    const originalRollback = client.rollbackSingleSnapshot.bind(client);
    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => {
      if (failureEnabled) {
        return {
          snapshot,
          success: false,
          error: new Error('Temporary failure'),
          retryAttempts: 3,
        };
      }
      return originalRollback(snapshot);
    };

    const snapshots = [{
      database: 'testdb',
      collection: 'accounts',
      documentId: 'acc2',
      originalDocument: null,
      operationType: 'insert' as const,
    }];

    // First rollback fails
    // @ts-expect-error - accessing private method for testing
    const initialResult: RollbackResult = await client.rollbackSnapshots(snapshots);
    const recoveryLogId = initialResult.recoveryLogId;

    expect(recoveryLogId).toBeDefined();
    expect(client.getAllRecoveryLogs().length).toBe(1);

    // Now disable the failure and retry
    failureEnabled = false;

    const retryResult = await client.retryFailedRollbacks(recoveryLogId!);

    expect(retryResult).toBeDefined();
    expect(retryResult?.status).toBe('complete');
    expect(retryResult?.isConsistent).toBe(true);

    // Recovery log should be cleared after successful retry
    expect(client.getAllRecoveryLogs().length).toBe(0);
  });

  it('should return null for non-existent recovery log', async () => {
    const result = await client.retryFailedRollbacks('non-existent-id');
    expect(result).toBeNull();
  });

  it('should update recovery log if retry still fails', async () => {
    // Insert document for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });

    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => ({
      snapshot,
      success: false,
      error: new Error('Persistent failure'),
      retryAttempts: 3,
    });

    const snapshots = [{
      database: 'testdb',
      collection: 'accounts',
      documentId: 'acc2',
      originalDocument: null,
      operationType: 'insert' as const,
    }];

    // First rollback fails
    // @ts-expect-error - accessing private method for testing
    const initialResult: RollbackResult = await client.rollbackSnapshots(snapshots);
    const recoveryLogId = initialResult.recoveryLogId;

    expect(recoveryLogId).toBeDefined();

    // Get initial timestamp
    const initialLog = client.getRecoveryLog(recoveryLogId!);
    const initialTimestamp = initialLog?.timestamp;

    // Wait a bit to ensure timestamp changes
    await new Promise(resolve => setTimeout(resolve, 10));

    // Retry should still fail
    const retryResult = await client.retryFailedRollbacks(recoveryLogId!);

    expect(retryResult?.status).toMatch(/partial|failed/);
    expect(retryResult?.isConsistent).toBe(false);

    // Recovery log should still exist with updated timestamp
    const updatedLog = client.getRecoveryLog(recoveryLogId!);
    expect(updatedLog).toBeDefined();
    expect(updatedLog?.timestamp).toBeGreaterThan(initialTimestamp!);
  });
});

// ============================================================================
// 6. Rollback Status Reporting Tests
// ============================================================================

describe('Rollback - Status reporting', () => {
  let client: MongoLake;
  let collection: Collection<TestAccount>;

  beforeEach(async () => {
    client = createTestClient();
    collection = client.db('testdb').collection<TestAccount>('accounts');
    await collection.insertOne({ _id: 'acc1', name: 'Account 1', balance: 1000 });
  });

  afterEach(async () => {
    await client.close();
  });

  it('should report complete status when all rollbacks succeed', async () => {
    // Insert document for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });

    const snapshots = [{
      database: 'testdb',
      collection: 'accounts',
      documentId: 'acc2',
      originalDocument: null,
      operationType: 'insert' as const,
    }];

    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots(snapshots);

    expect(result.status).toBe('complete');
    expect(result.successfulRollbacks).toBe(1);
    expect(result.failedRollbacks).toBe(0);
    expect(result.isConsistent).toBe(true);
  });

  it('should report partial status when some rollbacks fail', async () => {
    // Insert documents for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });
    await collection.insertOne({ _id: 'acc3', name: 'Account 3', balance: 200 });

    let rollbackIndex = 0;
    // @ts-expect-error - accessing private method for testing
    const originalRollback = client.rollbackSingleSnapshot.bind(client);
    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => {
      rollbackIndex++;
      if (rollbackIndex === 1) {
        return {
          snapshot,
          success: false,
          error: new Error('Failed'),
          retryAttempts: 3,
        };
      }
      return originalRollback(snapshot);
    };

    const snapshots = [
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'acc2',
        originalDocument: null,
        operationType: 'insert' as const,
      },
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'acc3',
        originalDocument: null,
        operationType: 'insert' as const,
      },
    ];

    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots(snapshots);

    expect(result.status).toBe('partial');
    expect(result.successfulRollbacks).toBe(1);
    expect(result.failedRollbacks).toBe(1);
    expect(result.totalSnapshots).toBe(2);
    expect(result.isConsistent).toBe(false);
  });

  it('should report failed status when all rollbacks fail', async () => {
    // Insert documents for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });
    await collection.insertOne({ _id: 'acc3', name: 'Account 3', balance: 200 });

    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => ({
      snapshot,
      success: false,
      error: new Error('Failed'),
      retryAttempts: 3,
    });

    const snapshots = [
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'acc2',
        originalDocument: null,
        operationType: 'insert' as const,
      },
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'acc3',
        originalDocument: null,
        operationType: 'insert' as const,
      },
    ];

    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots(snapshots);

    expect(result.status).toBe('failed');
    expect(result.successfulRollbacks).toBe(0);
    expect(result.failedRollbacks).toBe(2);
    expect(result.isConsistent).toBe(false);
  });
});

// ============================================================================
// 7. Edge Cases
// ============================================================================

describe('Rollback - Edge cases', () => {
  let client: MongoLake;
  let collection: Collection<TestAccount>;

  beforeEach(async () => {
    client = createTestClient();
    collection = client.db('testdb').collection<TestAccount>('accounts');
    await collection.insertOne({ _id: 'acc1', name: 'Account 1', balance: 1000 });
  });

  afterEach(async () => {
    await client.close();
  });

  it('should handle empty snapshot list gracefully', async () => {
    // Directly test rollbackSnapshots with empty array
    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots([]);

    expect(result.status).toBe('complete');
    expect(result.totalSnapshots).toBe(0);
    expect(result.successfulRollbacks).toBe(0);
    expect(result.failedRollbacks).toBe(0);
    expect(result.isConsistent).toBe(true);
    expect(result.recoveryLogId).toBeUndefined();
  });

  it('should handle rollback of all operation types', async () => {
    // Set up documents for different operations
    await collection.insertOne({ _id: 'for-insert', name: 'Inserted', balance: 100 });
    await collection.insertOne({ _id: 'for-update', name: 'Updated', balance: 2000 });
    await collection.insertOne({ _id: 'for-replace', name: 'Replaced', balance: 9999 });
    // For delete rollback, we need the original document

    const snapshots = [
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'for-insert',
        originalDocument: null, // Was an insert, rollback = delete
        operationType: 'insert' as const,
      },
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'for-update',
        originalDocument: { _id: 'for-update', name: 'Original', balance: 500 },
        operationType: 'update' as const,
      },
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'for-replace',
        originalDocument: { _id: 'for-replace', name: 'Original', balance: 300 },
        operationType: 'replace' as const,
      },
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'acc1', // This was deleted, rollback = insert
        originalDocument: { _id: 'acc1', name: 'Account 1', balance: 1000 },
        operationType: 'delete' as const,
      },
    ];

    // First delete acc1 to simulate the delete operation
    await collection.deleteOne({ _id: 'acc1' });

    // @ts-expect-error - accessing private method for testing
    const result: RollbackResult = await client.rollbackSnapshots(snapshots);

    expect(result.status).toBe('complete');
    expect(result.successfulRollbacks).toBe(4);

    // Verify rollbacks
    // Insert rollback: document should be deleted
    const forInsert = await collection.findOne({ _id: 'for-insert' });
    expect(forInsert).toBeNull();

    // Update rollback: should be restored to original
    const forUpdate = await collection.findOne({ _id: 'for-update' });
    expect(forUpdate?.name).toBe('Original');
    expect(forUpdate?.balance).toBe(500);

    // Replace rollback: should be restored to original
    const forReplace = await collection.findOne({ _id: 'for-replace' });
    expect(forReplace?.name).toBe('Original');
    expect(forReplace?.balance).toBe(300);

    // Delete rollback: should be re-inserted
    const acc1 = await collection.findOne({ _id: 'acc1' });
    expect(acc1).toBeDefined();
    expect(acc1?.name).toBe('Account 1');
    expect(acc1?.balance).toBe(1000);
  });

  it('should handle client close with pending recovery logs', async () => {
    // Insert document for rollback
    await collection.insertOne({ _id: 'acc2', name: 'Account 2', balance: 100 });

    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: unknown) => ({
      snapshot,
      success: false,
      error: new Error('Storage failure'),
      retryAttempts: 3,
    });

    const snapshots = [{
      database: 'testdb',
      collection: 'accounts',
      documentId: 'acc2',
      originalDocument: null,
      operationType: 'insert' as const,
    }];

    // @ts-expect-error - accessing private method for testing
    await client.rollbackSnapshots(snapshots);

    expect(client.getAllRecoveryLogs().length).toBe(1);

    // Close should succeed even with pending recovery logs
    await expect(client.close()).resolves.not.toThrow();
  });

  it('should process snapshots in reverse order for correct rollback', async () => {
    const rollbackOrder: string[] = [];

    // Insert documents
    await collection.insertOne({ _id: 'first', name: 'First', balance: 100 });
    await collection.insertOne({ _id: 'second', name: 'Second', balance: 200 });
    await collection.insertOne({ _id: 'third', name: 'Third', balance: 300 });

    // @ts-expect-error - accessing private method for testing
    const originalRollback = client.rollbackSingleSnapshot.bind(client);
    // @ts-expect-error - accessing private method for testing
    client.rollbackSingleSnapshot = async (snapshot: { documentId: string }) => {
      rollbackOrder.push(snapshot.documentId);
      return originalRollback(snapshot);
    };

    const snapshots = [
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'first',
        originalDocument: null,
        operationType: 'insert' as const,
      },
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'second',
        originalDocument: null,
        operationType: 'insert' as const,
      },
      {
        database: 'testdb',
        collection: 'accounts',
        documentId: 'third',
        originalDocument: null,
        operationType: 'insert' as const,
      },
    ];

    // @ts-expect-error - accessing private method for testing
    await client.rollbackSnapshots(snapshots);

    // Should be processed in reverse order
    expect(rollbackOrder).toEqual(['third', 'second', 'first']);
  });
});

// ============================================================================
// 8. PartialRollbackError Class Tests
// ============================================================================

describe('PartialRollbackError', () => {
  it('should have correct name property', () => {
    const rollbackResult: RollbackResult = {
      status: 'partial',
      totalSnapshots: 2,
      successfulRollbacks: 1,
      failedRollbacks: 1,
      operations: [],
      isConsistent: false,
      recoveryLogId: 'test-log-123',
    };

    const error = new PartialRollbackError(
      'Test message',
      rollbackResult,
      new Error('Original')
    );

    expect(error.name).toBe('PartialRollbackError');
    expect(error instanceof Error).toBe(true);
    expect(error instanceof PartialRollbackError).toBe(true);
  });

  it('should expose rollbackResult and originalError', () => {
    const rollbackResult: RollbackResult = {
      status: 'failed',
      totalSnapshots: 1,
      successfulRollbacks: 0,
      failedRollbacks: 1,
      operations: [],
      isConsistent: false,
      recoveryLogId: 'test-log-456',
    };

    const originalError = new Error('Something went wrong');
    const error = new PartialRollbackError(
      'Transaction failed',
      rollbackResult,
      originalError
    );

    expect(error.rollbackResult).toBe(rollbackResult);
    expect(error.originalError).toBe(originalError);
    expect(error.recoveryLogId).toBe('test-log-456');
  });

  it('should provide detailed description via getDetails()', () => {
    const rollbackResult: RollbackResult = {
      status: 'partial',
      totalSnapshots: 5,
      successfulRollbacks: 3,
      failedRollbacks: 2,
      operations: [],
      isConsistent: false,
      recoveryLogId: 'recovery-123',
    };

    const error = new PartialRollbackError(
      'Commit failed',
      rollbackResult,
      new Error('Database connection lost')
    );

    const details = error.getDetails();

    expect(details).toContain('Rollback Status: partial');
    expect(details).toContain('Total Snapshots: 5');
    expect(details).toContain('Successful Rollbacks: 3');
    expect(details).toContain('Failed Rollbacks: 2');
    expect(details).toContain('Recovery Log ID: recovery-123');
    expect(details).toContain('Original Error: Database connection lost');
  });

  it('should handle missing recovery log ID in getDetails()', () => {
    const rollbackResult: RollbackResult = {
      status: 'complete',
      totalSnapshots: 1,
      successfulRollbacks: 1,
      failedRollbacks: 0,
      operations: [],
      isConsistent: true,
      // No recoveryLogId
    };

    const error = new PartialRollbackError(
      'Test',
      rollbackResult,
      new Error('Test error')
    );

    const details = error.getDetails();
    expect(details).toContain('Recovery Log ID: none');
  });

  it('should report inconsistency via isInconsistent()', () => {
    const inconsistentResult: RollbackResult = {
      status: 'partial',
      totalSnapshots: 2,
      successfulRollbacks: 1,
      failedRollbacks: 1,
      operations: [],
      isConsistent: false,
    };

    const consistentResult: RollbackResult = {
      status: 'complete',
      totalSnapshots: 2,
      successfulRollbacks: 2,
      failedRollbacks: 0,
      operations: [],
      isConsistent: true,
    };

    const inconsistentError = new PartialRollbackError(
      'Test',
      inconsistentResult,
      new Error('Original')
    );

    const consistentError = new PartialRollbackError(
      'Test',
      consistentResult,
      new Error('Original')
    );

    expect(inconsistentError.isInconsistent()).toBe(true);
    expect(consistentError.isInconsistent()).toBe(false);
  });
});
