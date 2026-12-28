package lab.storage;

// Both coordinates are zero-based and valid only for this in-memory table.
record RowPointer(int batchId, int rowIndex) {}
