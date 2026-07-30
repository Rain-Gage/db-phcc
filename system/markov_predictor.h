#ifndef _MARKOV_PREDICTOR_H_
#define _MARKOV_PREDICTOR_H_

#include "global.h"
#include "helper.h"
#include <unordered_set>
#include <vector>
#include <cstring>

#if CC_ALG == PHCC

#define MARKOV_TABLE_SIZE    65536    // max Markov states (power of 2)
#define MARKOV_PREDICT_TOP   8        // max shards to predict per query
#define MARKOV_BATCH_SIZE    2048     // batch buffer capacity (power of 2)
#define MARKOV_BATCH_FLUSH   1024     // flush when buffer reaches this threshold
#define MARKOV_FLUSH_RETRIES 100      // spin attempts to acquire flush lock

struct MarkovEntry {
  uint64_t state_hash;
  uint64_t next_shard_freq[MARKOV_PREDICT_TOP];
  uint64_t next_shard_id[MARKOV_PREDICT_TOP];
  uint64_t total_obs;
  uint64_t last_access;
};

/**
 * A single record in the batch buffer.
 * Packed to 24 bytes for cache efficiency.
 */
struct MarkovBatchRecord {
  uint64_t state_hash;     // hash of first-K shards
  uint64_t shard;          // one successor shard ID
};

class MarkovPredictor {
 public:
  void init();
  ~MarkovPredictor();

  /**
   * Enqueue a batch record.  Lightweight — no hash-table update here.
   * If the batch buffer reaches MARKOV_BATCH_FLUSH, triggers flush.
   */
  void record(const uint64_t* first_k_shards, uint64_t k,
              const uint64_t* all_shards, uint64_t n);

  void predict(const uint64_t* first_k_shards, uint64_t k,
               std::unordered_set<uint64_t>& predicted, uint64_t max_count);

  /** Force flush all pending batch records to the hash table. */
  void flush();

  bool save(const char* filepath);
  bool load(const char* filepath);
  uint64_t get_observation_count() const { return total_observations; }

 private:
  // ---- hash table ----
  MarkovEntry* table;
  uint64_t table_mask;
  uint64_t total_observations;
  uint64_t eviction_counter;
  uint64_t entry_count;

  // ---- batch buffer (producer-consumer) ----
  MarkovBatchRecord* batch_buffer;
  uint64_t batch_capacity;     // = MARKOV_BATCH_SIZE
  uint64_t batch_mask;         // = MARKOV_BATCH_SIZE - 1
  volatile uint64_t batch_head; // write cursor (producers advance)
  volatile uint64_t batch_tail; // flush cursor (flusher advances)
  volatile uint32_t flush_lock; // spin-lock for the flush path

  uint64_t hash_state(const uint64_t* shards, uint64_t k) const;
  MarkovEntry* find_or_create(uint64_t state_hash);
  void evict_lru();

  /** Apply a single batch record to the hash table (called from flush). */
  void apply_record(const MarkovBatchRecord& rec);

  /** Try to acquire the flush spin-lock. Returns true on success. */
  bool try_acquire_flush();
  void release_flush();
};

extern MarkovPredictor markov_predictor;

#endif  // CC_ALG == PHCC
#endif  // _MARKOV_PREDICTOR_H_
