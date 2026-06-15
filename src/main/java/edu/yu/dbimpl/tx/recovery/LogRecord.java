package edu.yu.dbimpl.tx.recovery;

/** Interface supported by all Log Record types.
 *
 * NOTE: implementing this interface is optional because LogRecords are an
 * implementation detail of the recovery manager.  The interface specification
 * is only a design suggestion.  See lecture for more explanation.
 *
 * @author Avraham Leff
 */

import edu.yu.dbimpl.buffer.BufferMgrBase;

interface LogRecord {
  /** Returns the log record's type.
   *
   * @return the log record's type
   */
  int op();

  /** Returns the transaction id stored with the log record.
   *
   * @return the log record's transaction id
   */
  int txNumber();

  /** Undoes the operation encoded by this log record.  The "undo" semantics
   * may not apply to all LogRecord types, and they are free to provide a no-op
   * implementation.
   *
   * @param bufferMgr the buffer manager to use for pinning blocks and modifying data.
   * @param txnum the transaction number performing the undo (for logging purposes).
   */
  void undo(BufferMgrBase bufferMgr, int txnum);
}

